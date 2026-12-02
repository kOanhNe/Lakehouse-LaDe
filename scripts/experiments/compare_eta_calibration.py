"""Compare fixed and daily calibration on identical out-of-time order predictions."""
from __future__ import annotations

import argparse
import hashlib
from datetime import timedelta
from pathlib import Path

import numpy as np
import pandas as pd
import yaml
from sklearn.metrics import roc_auc_score

from eta.dataset import TARGET, build_protocol_b_samples, load_accept_prereg, parse_lade_frame, read_lade_csv, rolling_origin_rows
from eta.intervals import EtaIntervalCalibration
from lakehouse import PROJECT_ROOT as ROOT
from scripts.experiments.diagnose_interval_drift import (
    compare_outcomes, daily_interval_outcomes, fit_window_quantiles, interval_outcomes,
)
from scripts.experiments.run_eta_accept_benchmark import region_hour_quantiles, write_report


def load_comparison_samples(source, data_config, study):
    dataset = study["data"] if study else data_config
    with source.open("rb") as binary:
        checksum = hashlib.file_digest(binary, "sha256").hexdigest()
    if checksum != dataset["sha256"]:
        raise ValueError(f"Dataset SHA-256 mismatch for {source}")

    if study:
        # Match the CSV reader's order keys and reuse the same LaDe timestamp parser.
        raw = pd.read_parquet(source)
        raw["order_id"] = raw.order_id.astype("string")
        events = parse_lade_frame(raw)
        if not events.city.eq(dataset["city"]).fillna(False).all():
            raise ValueError("External source must contain the city specified in the preregistration")
        del raw
    else:
        events = read_lade_csv(source)
    orders = events[["order_id", "delivery_ts"]].set_index("order_id", verify_integrity=True)
    samples = build_protocol_b_samples(events, data_config, observed=True)
    print(f"Verified source SHA-256 | orders={len(orders)} | sampled={len(samples)}", flush=True)
    return orders, samples


def score_paired_window(samples, orders, train, validation, scored, *, seed, lookback_days, priority):
    calibration, evaluation, quantiles = fit_window_quantiles(samples, orders, train, validation, scored, seed=seed)
    score_start = scored.query_ts.min().normalize()
    order_columns = ["order_id", "query_ts", TARGET]
    if (scored.duplicated(["order_id", "query_ts"]).any()
            or not evaluation.loc[evaluation.query_ts.ge(score_start), order_columns].equals(scored[order_columns])):
        raise ValueError("Fixed and daily calibration must score identical orders, queries and labels")
    score_quantiles = quantiles[evaluation.index.get_indexer(scored.index)]
    if score_quantiles.tobytes() != quantiles[-len(scored):].tobytes():
        raise ValueError("Fixed and daily calibration must use identical quantile predictions")
    calibration_quantiles = quantiles[evaluation.index.get_indexer(calibration.index)]
    adjustment = EtaIntervalCalibration.fit(calibration[TARGET], calibration_quantiles)
    fixed = interval_outcomes(scored[TARGET].to_numpy(), score_quantiles, adjustment).set_axis(scored.index)
    daily = daily_interval_outcomes(evaluation, quantiles, orders, score_start, lookback_days=lookback_days)
    if not daily.index.unique().sort_values().equals(fixed.index.unique().sort_values()):
        raise ValueError("Daily predictions do not cover the fixed scoring rows")
    daily = daily.reindex(scored.index)
    paired = scored[order_columns].join(fixed.add_prefix("fixed_")).join(daily.add_prefix("daily_"))
    paired["cluster"] = scored.courier_id.astype(str) + "|" + scored.courier_day
    if priority:
        paired["queue_history_p50"] = adjustment.predict(score_quantiles).p50_minutes.to_numpy()
        paired["region_hour_p50"] = region_hour_quantiles(train, scored)[:, 1]
    return fixed, daily, paired


def paired_calibration_statistics(windows, *, n_boot, seed):
    """Use shared courier-day draws per window, with the observed statistics in draw zero."""
    flags = ["fixed_covered", "daily_covered", "fixed_on_time", "daily_on_time"]
    draws = np.empty((n_boot + 1, len(windows), len(flags) + 1))
    rng = np.random.default_rng(seed)
    clusters = 0
    for position, window in enumerate(windows):
        by_cluster = window.groupby("cluster", sort=True)
        counts = by_cluster[flags].sum().assign(n=by_cluster.size()).to_numpy(dtype=float)
        clusters += len(counts)
        draws[0, position] = counts.sum(axis=0)
        for draw in range(1, n_boot + 1):
            resampled = rng.integers(0, len(counts), size=len(counts))
            draws[draw, position] = counts[resampled].sum(axis=0)

    pooled = draws.sum(axis=1)
    pooled_rates = 100 * pooled[:, :4] / pooled[:, 4:]
    window_rates = 100 * draws[:, :, :4] / draws[:, :, 4:]
    deviations = np.abs(window_rates - [80., 80., 90., 90.]).mean(axis=1)
    statistics = {
        "interval_coverage_delta_pp": pooled_rates[:, 1] - pooled_rates[:, 0],
        "promise_coverage_delta_pp": pooled_rates[:, 3] - pooled_rates[:, 2],
        "interval_deviation_delta_pp": deviations[:, 1] - deviations[:, 0],
        "promise_deviation_delta_pp": deviations[:, 3] - deviations[:, 2],
    }
    result = {"clusters": clusters, "n_boot": n_boot, "bootstrap_seed": seed}
    for name, values in statistics.items():
        result[name] = values[0]
        result[f"{name}_ci95_low"], result[f"{name}_ci95_high"] = np.quantile(values[1:], [.025, .975])
    return result


def priority_results(paired):
    """Score retrospective P50 ranking at equal review capacity."""
    late = paired[TARGET].gt(360)
    capacity = len(paired) // 5
    result = {"priority_deadline_min": 360, "priority_review_n": capacity, "priority_base_pct": 100 * late.mean()}
    for name in ("queue_history_p50", "region_hour_p50"):
        ranked = paired.sort_values([name, "query_ts", "order_id"], ascending=[False, True, True])
        selected = ranked.iloc[:capacity].index
        hits = late.loc[selected].sum()
        result.update({
            f"{name}_auc": roc_auc_score(late, paired[name]),
            f"{name}_precision_pct": 100 * hits / capacity,
            f"{name}_recall_pct": 100 * hits / late.sum(),
        })
    return result


def selection_result(summary, windows, thresholds):
    checks = {
        "p90_deviation_pass": (summary["promise_deviation_delta_pp"] <= thresholds["max_p90_deviation_difference_pp"]
                               and summary["promise_deviation_delta_pp_ci95_high"]
                               < thresholds["max_p90_deviation_ci95_upper_pp"]),
        "p90_pooled_pass": summary["alternative_promise_coverage_pct"] >= thresholds["min_p90_coverage_pct"],
        "p90_weakest_pass": (min(row["alternative_promise_coverage_pct"] for row in windows)
                             - min(row["baseline_promise_coverage_pct"] for row in windows)
                             >= thresholds["min_weakest_window_difference_pp"]),
        "duration_pass": all(summary[f"alternative_median_{metric}_min"]
                             <= thresholds["max_median_duration_ratio"] * summary[f"baseline_median_{metric}_min"]
                             for metric in ("width", "promise")),
    }
    return {**checks, "selected": "daily" if all(checks.values()) else "fixed"}


def run(source: Path, output: Path, study: dict | None = None):
    if source.resolve() == output.resolve():
        raise ValueError("Output path must differ from the source file")
    if study and output.exists():
        raise ValueError("Keep the recorded external comparison and choose a fresh output path for replication")
    config = load_accept_prereg()
    calibration = study["calibration"] if study else {"fixed": "per_score_window", "daily_lookback_days": 7, "model_seed": 42}
    if calibration["fixed"] != "per_score_window":
        raise ValueError("Expected one fixed calibration per score window")
    orders, samples = load_comparison_samples(source, config["data"], study)
    folds = list(rolling_origin_rows(samples, orders))
    minimum = study["minimum_per_window"] if study else {"orders": 1, "courier_days": 2}
    for number, (_, _, scored) in enumerate(folds, 1):
        clusters = len(scored[["courier_id", "courier_day"]].drop_duplicates())
        print(f"Window {number} | {scored.query_ts.min().date()} to {scored.query_ts.max().date()} | n={len(scored)} clusters={clusters}", flush=True)
        if len(scored) < minimum["orders"] or clusters < minimum["courier_days"]:
            raise ValueError(f"Scoring window {number} lacks the preregistered sample size")
    if len(folds) != 3:
        raise ValueError("The comparison requires the three rolling development windows")

    city = study["data"]["city"] if study else "Yantai"
    rows, pairs, fixed_windows, daily_windows = [], [], [], []
    for number, (train, validation, scored) in enumerate(folds, 1):
        print(f"Fitting three shared quantiles for {city} window {number} | fit={len(train)}", flush=True)
        fixed, daily, paired = score_paired_window(
            samples, orders, train, validation, scored, seed=calibration["model_seed"],
            lookback_days=calibration["daily_lookback_days"], priority=study is None,
        )
        pairs.append(paired)
        fixed_windows.append(fixed)
        daily_windows.append(daily)
        row = {"city": city, "scope": "window", "group": number, "seed": calibration["model_seed"],
               "score_start": scored.query_ts.min().date(),
               "score_end_exclusive": scored.query_ts.max().date() + timedelta(days=1),
               "clusters": paired.cluster.nunique(), **compare_outcomes(fixed, daily)}
        rows.append(row)
        print(f"Coverage {row['baseline_interval_coverage_pct']:.2f}% -> {row['alternative_interval_coverage_pct']:.2f}% | "
              f"P90 {row['baseline_promise_coverage_pct']:.2f}% -> {row['alternative_promise_coverage_pct']:.2f}%", flush=True)

    paired = pd.concat(pairs, verify_integrity=True)
    stats = paired_calibration_statistics(pairs, n_boot=config["bootstrap"]["n_resamples"], seed=config["bootstrap"]["seed"])
    summary = {"city": city, "scope": "pooled", "group": "all", "seed": calibration["model_seed"],
               **compare_outcomes(pd.concat(fixed_windows), pd.concat(daily_windows)), **stats,
               "p90_fixed_only_n": int((paired.fixed_on_time & ~paired.daily_on_time).sum()),
               "p90_daily_only_n": int((paired.daily_on_time & ~paired.fixed_on_time).sum())}
    summary.update(selection_result(summary, rows, study["selection"]) if study else priority_results(paired))
    write_report([*rows, summary], output)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, default=ROOT / "data" / "delivery_yt.csv")
    parser.add_argument("--study", type=Path, help="Preregistration for an external Parquet source")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    study = yaml.safe_load(args.study.read_text(encoding="utf-8")) if args.study else None
    run(args.source, args.output, study)


if __name__ == "__main__":
    main()
