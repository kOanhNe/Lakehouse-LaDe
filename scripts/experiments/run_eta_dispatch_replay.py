"""Replay a fixed review budget on orders visible at each Chongqing decision time."""
from __future__ import annotations

import argparse
import hashlib
from fractions import Fraction
from pathlib import Path

import numpy as np
import pandas as pd
import yaml

from eta.dataset import (
    OBSERVED_ACCEPT_VARIANTS, QUEUE_HISTORY_VARIANT, TARGET, attach_observed_context,
    build_eta_samples, load_accept_prereg, parse_lade_frame, rolling_origin_rows, split_interval_calibration,
)
from eta.intervals import EtaIntervalCalibration, fit_interval_quantiles
from lakehouse import PROJECT_ROOT as ROOT
from scripts.experiments.run_eta_accept_benchmark import write_report


FEATURES = OBSERVED_ACCEPT_VARIANTS[QUEUE_HISTORY_VARIANT]
RANKINGS = ("p50", "p90", "aoi")
FOLDS = (1, 2, 3)
SCORE_COLUMNS = ["order_id", "query_ts", "decision_ts", TARGET]


def eligible_orders(rows: pd.DataFrame, hours: list[int], deadline: float) -> pd.DataFrame:
    """Assign each acceptance to its first decision while it is open and below the age limit."""
    if rows.empty:
        return rows.assign(decision_ts=pd.Series(dtype="datetime64[ns]"))
    days = pd.date_range(rows.query_ts.min().normalize(), rows.query_ts.max().normalize() + pd.Timedelta(days=1))
    offsets = np.asarray(sorted(hours), dtype="timedelta64[h]")
    schedule = (days.to_numpy(dtype="datetime64[ns]")[:, None] + offsets).ravel()
    decision = schedule[np.searchsorted(schedule, rows.query_ts.to_numpy(), side="left")]
    age = (decision - rows.query_ts.to_numpy()) / np.timedelta64(1, "m")
    return rows.assign(decision_ts=decision).loc[rows.delivery_ts.gt(decision) & (age < deadline)]


def snapshot(path: Path, frame: pd.DataFrame) -> None:
    temporary = path.with_suffix(".partial")
    frame.to_parquet(temporary, index=False)
    temporary.replace(path)


def prepare(source: Path, directory: Path, study: dict, calibration: dict, signature: str) -> None:
    directory.mkdir(parents=True, exist_ok=True)
    if any(directory.iterdir()):
        raise ValueError("Prepare requires an empty checkpoint directory")
    with source.open("rb") as binary:
        checksum = hashlib.file_digest(binary, "sha256").hexdigest()
    if checksum != calibration["data"]["sha256"]:
        raise ValueError("Chongqing source checksum differs from the registered file")
    raw = pd.read_parquet(source)
    raw["order_id"] = raw.order_id.astype("string")
    events = parse_lade_frame(raw)
    del raw
    if not events.city.eq(calibration["data"]["city"]).fillna(False).all():
        raise ValueError("Expected the preregistered city")

    source_config = load_accept_prereg()["data"]
    samples = build_eta_samples(events, "B", source_config["max_queries_per_courier_day"], source_config["query_seed"])
    active_dates = samples.loc[samples.split.eq("validation"), "query_ts"].dt.normalize().unique()
    candidate = events.loc[events.accept_ts.dt.normalize().isin(active_dates) & events.delivery_minutes.gt(0),
                           ["order_id", "accept_ts", "delivery_ts", "delivery_minutes"]].rename(columns={
                               "accept_ts": "query_ts", "delivery_minutes": TARGET,
                           })
    candidate["order_id"] = candidate.order_id.astype(str)
    eligible = eligible_orders(candidate, study["decision_hours"], study["deadline_minutes"])
    extras = eligible.loc[~eligible.order_id.isin(samples.order_id), ["order_id", "query_ts", TARGET]]
    combined = pd.concat([samples, extras], ignore_index=True)
    observed = attach_observed_context(combined, events).loc[:, ["order_id", "query_ts", "split", TARGET, *FEATURES]]
    orders = events[["order_id", "delivery_ts"]].set_index("order_id", verify_integrity=True)
    del events, combined
    sampled = observed.iloc[:len(samples)]
    score = eligible.join(observed.set_index("order_id")[FEATURES], on="order_id", validate="one_to_one")
    for number, (train, validation, scored) in enumerate(rolling_origin_rows(sampled, orders), 1):
        early, conformal = split_interval_calibration(validation, orders)
        days = scored.query_ts.dt.normalize().unique()
        replay = score.loc[score.query_ts.dt.normalize().isin(days), SCORE_COLUMNS + FEATURES]
        if replay.empty:
            raise ValueError(f"No eligible orders in window {number}")
        fit_columns = [TARGET, *FEATURES]
        pieces = [train[fit_columns].assign(role="fit"), early[fit_columns].assign(role="early"),
                  conformal[fit_columns].assign(role="conformal"), replay.assign(role="score")]
        snapshot(directory / f"input-{number}.parquet", pd.concat(pieces, ignore_index=True))
        print(f"Window {number} | fit={len(train)} | replay={len(replay)}", flush=True)
    if any(not (directory / f"input-{number}.parquet").is_file() for number in FOLDS):
        raise ValueError("Expected three registered windows")
    (directory / "study.sha256").write_text(signature, encoding="ascii")


def fit_window(directory: Path, window: int, seed: int, deadline: float) -> None:
    output = directory / f"predictions-{window}.parquet"
    if output.exists():
        raise FileExistsError(output)
    rows = pd.read_parquet(directory / f"input-{window}.parquet")
    train, early, conformal, scored = (rows.loc[rows.role.eq(role)] for role in ("fit", "early", "conformal", "score"))
    models = fit_interval_quantiles(train, early, FEATURES, seed)
    evaluation = pd.concat([conformal, scored], ignore_index=True)
    quantiles = np.column_stack([model.predict(evaluation) for model in models])
    calibration = EtaIntervalCalibration.fit(conformal[TARGET].to_numpy(), quantiles[:len(conformal)])
    estimated = calibration.predict(quantiles[len(conformal):])
    output_rows = scored[SCORE_COLUMNS].assign(
        window=window, late=scored[TARGET].gt(deadline),
        p50=estimated.p50_minutes.to_numpy(), p90=estimated.promise_p90_minutes.to_numpy(),
        aoi=scored.aoi_recent_avg_min.fillna(train.aoi_recent_avg_min.median()),
    )
    if not np.isfinite(output_rows[list(RANKINGS)].to_numpy()).all():
        raise ValueError(f"Non-finite ranking score in window {window}")
    snapshot(output, output_rows)
    print(f"Saved window {window} predictions for {len(output_rows)} eligible orders", flush=True)


def decision_counts(rows: pd.DataFrame, review_fraction: float) -> pd.DataFrame:
    if rows.order_id.isna().any() or rows.order_id.duplicated().any():
        raise ValueError("Each order must appear at exactly one decision")
    keys = ["window", "decision_ts"]
    count = rows.groupby(keys).late.agg(n="size", late_n="sum")
    fraction = Fraction(str(review_fraction))
    count["reviewed_n"] = (count.n * fraction.numerator + fraction.denominator - 1) // fraction.denominator
    candidates = rows.join(count.reviewed_n, on=keys)
    for name in RANKINGS:
        ordered = candidates.sort_values([*keys, name, "query_ts", "order_id"], ascending=[True, True, False, True, True])
        selected = ordered.loc[ordered.groupby(keys).cumcount().lt(ordered.reviewed_n)]
        count[f"{name}_hits"] = selected.groupby(keys).late.sum().reindex(count.index, fill_value=0)
    return count.reset_index()


def summarize_counts(count: pd.DataFrame) -> dict:
    totals = count.sum(numeric_only=True)
    metrics = {"decisions": len(count), **{key: int(totals[key]) for key in ("n", "late_n", "reviewed_n")}}
    for name in RANKINGS:
        hits = int(totals[f"{name}_hits"])
        metrics.update({f"{name}_hits": hits, f"{name}_precision_pct": 100 * hits / metrics["reviewed_n"],
                        f"{name}_recall_pct": 100 * hits / metrics["late_n"] if metrics["late_n"] else np.nan})
    return metrics


def paired_intervals(count: pd.DataFrame, *, n_boot: int, seed: int) -> dict:
    """Resample whole local decision days within each window with common draws for all policies."""
    cols = ["reviewed_n", *(f"{name}_hits" for name in RANKINGS)]
    days = count.groupby(["window", count.decision_ts.dt.normalize()])[cols].sum()
    rng = np.random.default_rng(seed)
    draws = np.zeros((n_boot, len(cols)), dtype=np.int64)
    for _, window in days.groupby(level="window", sort=True):
        values = window.to_numpy(dtype=np.int64)
        sampled = rng.integers(len(values), size=(n_boot, len(values)))
        draws += values[sampled].sum(axis=1)
    result = {"days": len(days), "n_boot": n_boot, "bootstrap_seed": seed}
    observed = days.sum()
    for left, right in (("p50", "aoi"), ("p90", "aoi"), ("p50", "p90")):
        key = f"{left}_minus_{right}_pp"
        delta = 100 * (draws[:, RANKINGS.index(left) + 1] - draws[:, RANKINGS.index(right) + 1]) / draws[:, 0]
        result[key] = 100 * (observed[f"{left}_hits"] - observed[f"{right}_hits"]) / observed.reviewed_n
        result[f"{key}_ci95_low"], result[f"{key}_ci95_high"] = np.quantile(delta, [.025, .975])
    return result


def selection(summary: dict, windows: list[dict], minimum_gain: float) -> str:
    eligible = {name: summary[f"{name}_minus_aoi_pp_ci95_low"] >= minimum_gain
                and all(row[f"{name}_hits"] >= row["aoi_hits"] for row in windows) for name in ("p50", "p90")}
    if eligible["p90"] and (not eligible["p50"] or summary["p50_minus_p90_pp_ci95_high"] < 0):
        return "p90"
    return "p50" if eligible["p50"] else "aoi"


def summarize(directory: Path, output: Path, study: dict, seed: int) -> None:
    if output.exists():
        raise FileExistsError(output)
    rows = pd.concat([pd.read_parquet(directory / f"predictions-{window}.parquet") for window in FOLDS], ignore_index=True)
    count = decision_counts(rows, study["review_fraction"])
    windows = [{"scope": "window", "group": str(window), "seed": seed, **summarize_counts(data)}
               for window, data in count.groupby("window", sort=True)]
    hours = [{"scope": "decision_hour", "group": f"{hour:02d}:00", "seed": seed, **summarize_counts(data)}
             for hour, data in count.groupby(count.decision_ts.dt.hour, sort=True)]
    bootstrap = load_accept_prereg()["bootstrap"]
    pooled = {"scope": "pooled", "group": "all", "seed": seed, **summarize_counts(count),
              **paired_intervals(count, n_boot=bootstrap["n_resamples"], seed=bootstrap["seed"])}
    pooled["selected"] = selection(pooled, windows, study["minimum_precision_gain_pp"])
    write_report([*windows, *hours, pooled], output)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--study", type=Path, default=ROOT / "config" / "prereg-addendum-dispatch-cq.yaml")
    parser.add_argument("--work-dir", type=Path, required=True)
    stages = parser.add_subparsers(dest="stage", required=True)
    stages.add_parser("prepare").add_argument("--source", type=Path, required=True)
    stages.add_parser("fit").add_argument("--window", type=int, choices=FOLDS, required=True)
    stages.add_parser("summarize").add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    procedure = args.study.read_bytes()
    study = yaml.safe_load(procedure)
    rules = (ROOT / study["calibration_study"]).read_bytes()
    calibration = yaml.safe_load(rules)
    signature = hashlib.sha256(procedure + rules + (ROOT / "config" / "prereg.yaml").read_bytes()).hexdigest()

    if args.stage == "prepare":
        prepare(args.source, args.work_dir, study, calibration, signature)
        return
    if (args.work_dir / "study.sha256").read_text(encoding="ascii") != signature:
        raise ValueError("Checkpoint files were prepared under a different protocol")
    seed = calibration["calibration"]["model_seed"]
    if args.stage == "fit":
        fit_window(args.work_dir, args.window, seed, study["deadline_minutes"])
    else:
        summarize(args.work_dir, args.output, study, seed)


if __name__ == "__main__":
    main()
