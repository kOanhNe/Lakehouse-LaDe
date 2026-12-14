"""Regression helpers for Protocol B window, calibration and seed tests."""
from __future__ import annotations

import hashlib
from datetime import timedelta
from pathlib import Path

import numpy as np
import pandas as pd

from scripts.experiments.run_eta_v3 import region_hour_median

from eta.dataset import (
    OBSERVED_ACCEPT_VARIANTS, QUEUE_HISTORY_VARIANT, REGISTERED_ACCEPT_VARIANTS as VARIANTS, TARGET,
    accept_slice_indices, attach_observed_context, build_protocol_b_samples,
    load_accept_prereg, read_lade_csv, rolling_origin_rows, split_interval_calibration,
)
from eta.intervals import (
    EtaIntervalCalibration, QUANTILE_COLUMNS, QUANTILE_LEVELS, fit_interval_quantiles, interval_metrics,
)
from eta.metrics import accept_eta_metrics, paired_cluster_bootstrap
from eta.model import fit_accept_eta

REFERENCE_VARIANT = "protocol_b_aoi_gps"


def load_benchmark_samples(source: Path) -> tuple[dict, pd.DataFrame, pd.DataFrame]:
    prereg = load_accept_prereg()
    config = prereg["data"]
    with source.open("rb") as csv_file:
        source_hash = hashlib.file_digest(csv_file, "sha256").hexdigest()
    if source_hash != config["sha256"]:
        raise ValueError(f"Dataset SHA-256 mismatch for {source}. Expected {config['sha256']}, got {source_hash}")

    events = read_lade_csv(source)
    orders = events.set_index("order_id", verify_integrity=True)
    samples = build_protocol_b_samples(events, config)
    return prereg, orders, samples


def write_report(rows: list[dict], output: Path) -> None:
    report = pd.DataFrame(rows)
    report["seed"] = report["seed"].astype("Int64")
    output.parent.mkdir(parents=True, exist_ok=True)
    report.to_csv(output, index=False, float_format="%.8f")
    summary = report.loc[report.scope.eq("pooled")] if "scope" in report else report
    print(summary.dropna(axis="columns", how="all").round(2).to_string(index=False))


def region_hour_quantiles(train: pd.DataFrame, scored: pd.DataFrame) -> np.ndarray:
    """Use training quantiles for the median baseline's region and time buckets."""
    group = ["candidate_region_id", "hour_bucket"]
    history = train.assign(hour_bucket=train.accept_hour.floordiv(4)).groupby(group)[TARGET]
    quantiles = history.quantile(QUANTILE_LEVELS).unstack().reindex(columns=QUANTILE_LEVELS)
    quantiles = quantiles.loc[history.size().ge(30)]
    fallback = train[TARGET].quantile(QUANTILE_LEVELS)
    scored_groups = scored.assign(hour_bucket=scored.accept_hour.floordiv(4))
    return scored_groups.join(quantiles, on=group)[list(QUANTILE_LEVELS)].fillna(fallback).to_numpy()


def rolling_metrics(actual, predicted) -> dict:
    metrics = accept_eta_metrics(actual, predicted)
    metrics.pop("rmse")
    metrics["mean_error_min"] = float(np.mean(predicted - actual))
    return metrics


def run_rolling_origin(source: Path, output: Path, seeds: list[int] | None = None) -> None:
    """Score only development query dates, on the same orders for every variant."""
    if source.resolve() == output.resolve():
        raise ValueError("Output path must differ from the source CSV")
    prereg, orders, registered = load_benchmark_samples(source)
    seeds = seeds or prereg["model"]["seeds"]
    observed = attach_observed_context(registered, orders.reset_index())
    reference = REFERENCE_VARIANT
    variants = {reference: VARIANTS[reference], QUEUE_HISTORY_VARIANT: OBSERVED_ACCEPT_VARIANTS[QUEUE_HISTORY_VARIANT]}
    predictions = {
        ("median_region_hour", None): [],
        **{(variant, seed): [] for variant in variants for seed in seeds},
    }
    score_windows = []
    results = []
    for fold, (train, calibration, scored) in enumerate(rolling_origin_rows(registered, orders), 1):
        actual = scored[TARGET].to_numpy()
        start = scored.query_ts.min().date()
        end = scored.query_ts.max().date() + timedelta(days=1)
        scope = {
            "scope": "window", "group": str(fold), "score_start": start,
            "score_end_exclusive": end, "train_rows": len(train), "calibration_rows": len(calibration),
        }
        score_windows.append(observed.loc[scored.index])
        print(f"Window {fold} [{start}, {end}) | fit={len(train)} "
              f"calibration={len(calibration)} score={len(scored)}", flush=True)
        for (variant, seed), previous in predictions.items():
            if seed is None:
                predicted = region_hour_median(train, scored)
            else:
                frame = registered if variant == REFERENCE_VARIANT else observed
                model = fit_accept_eta(frame.loc[train.index], frame.loc[calibration.index], variants[variant], seed)
                predicted = model.predict(frame.loc[scored.index])
            previous.append(predicted)
            metrics = rolling_metrics(actual, predicted)
            results.append({"variant": variant, "seed": seed, **scope, **metrics})

    scored = pd.concat(score_windows, verify_integrity=True)
    actual = scored[TARGET].to_numpy()
    cluster = scored.courier_id.astype(str) + "|" + scored.courier_day
    slice_indices = accept_slice_indices(scored)
    for (variant, seed), windows in predictions.items():
        predicted = np.concatenate(windows)
        row = {"variant": variant, "seed": seed, "scope": "pooled", "group": "all",
               **rolling_metrics(actual, predicted)}
        if seed is not None and variant != reference and cluster.nunique() >= 2:
            paired = pd.DataFrame({
                TARGET: actual, "candidate": predicted,
                "reference": np.concatenate(predictions[(reference, seed)]),
                "courier_day": cluster.to_numpy(),
            })
            cfg = prereg["bootstrap"]
            bootstrap = paired_cluster_bootstrap(
                paired, TARGET, "candidate", "reference", "courier_day", cfg["n_resamples"], cfg["seed"],
            )
            bootstrap["bootstrap_seed"] = bootstrap.pop("seed")
            row.update(bootstrap)
            row["reference_variant"] = reference
        results.append(row)
        for scope, groups in slice_indices.items():
            for label, positions in groups.items():
                results.append({
                    "variant": variant, "seed": seed, "scope": scope, "group": str(label),
                    **rolling_metrics(actual[positions], predicted[positions]),
                })

    write_report(results, output)


def run_interval_benchmark(source: Path, output: Path, seeds: list[int] | None = None, *,
                           predictions_output: Path | None = None, deadline_minutes: float | None = None) -> None:
    """Evaluate quantiles on the registered rolling windows with a dedicated conformal split."""
    paths = [path.resolve() for path in (source, output, predictions_output) if path is not None]
    if len(paths) != len(set(paths)):
        raise ValueError("Source, report and per-order output paths must differ")
    if deadline_minutes is not None and (not np.isfinite(deadline_minutes) or deadline_minutes <= 0):
        raise ValueError("The deadline must be a positive finite number of minutes after acceptance")

    prereg, orders, registered = load_benchmark_samples(source)
    seeds = seeds or [42]
    if len(seeds) != len(set(seeds)):
        raise ValueError("Each seed should appear only once")
    observed = attach_observed_context(registered, orders.reset_index())
    features = OBSERVED_ACCEPT_VARIANTS[QUEUE_HISTORY_VARIANT]
    baseline = ("region_hour_quantiles", None)
    variants = [baseline] + [(QUEUE_HISTORY_VARIANT, seed) for seed in seeds]
    windows = {key: [] for key in variants}
    results = []

    for fold, (train, validation, scored) in enumerate(rolling_origin_rows(observed, orders), 1):
        early_stopping, calibration = split_interval_calibration(validation, orders)
        evaluation = pd.concat([calibration, scored], verify_integrity=True)
        start = scored.query_ts.min().date()
        scope = {
            "scope": "window", "group": str(fold), "score_start": start,
            "score_end_exclusive": scored.query_ts.max().date() + timedelta(days=1), "train_rows": len(train),
            "early_stopping_start": early_stopping.query_ts.min().date(), "early_stopping_rows": len(early_stopping),
            "conformal_start": calibration.query_ts.min().date(), "conformal_rows": len(calibration),
        }
        print(f"Window {fold} from {start} | fit={len(train)} early_stop={len(early_stopping)} "
              f"conformal={len(calibration)} score={len(scored)}", flush=True)
        scored_keys = scored.loc[:, ["order_id", "query_ts", "courier_id", "courier_day", "batch_size",
                                     "candidate_region_id", "accept_hour", TARGET]].reset_index(drop=True)
        window_predictions = {}
        for variant, seed in windows:
            diagnostics = {}
            if seed is None:
                quantiles = region_hour_quantiles(train, evaluation)
            else:
                models = fit_interval_quantiles(train, early_stopping, features, seed)
                quantiles = np.column_stack([model.predict(evaluation) for model in models])
                diagnostics.update({f"{name}_best_iteration": model.estimator.best_iteration_
                                    for name, model in zip(("p10", "p50", "p90"), models)})
            adjustment = EtaIntervalCalibration.fit(calibration[TARGET].to_numpy(), quantiles[:len(calibration)])
            predictions = adjustment.predict(quantiles[len(calibration):], deadline_minutes=deadline_minutes)
            if deadline_minutes is not None:
                predictions["deadline_minutes"] = deadline_minutes
            window_predictions[(variant, seed)] = (
                scored_keys.join(predictions).assign(variant=variant, seed=seed, window=fold),
                {**diagnostics, "interval_offset_min": adjustment.interval_offset_min,
                 "promise_offset_min": adjustment.promise_offset_min},
            )

        reference_promise = window_predictions[baseline][0].promise_p90_minutes
        for key, (predictions, diagnostics) in window_predictions.items():
            variant, seed = key
            predictions["promise_delta_vs_region_hour_min"] = predictions.promise_p90_minutes - reference_promise
            windows[key].append(predictions)
            metrics = interval_metrics(predictions)
            results.append({"variant": variant, "seed": seed, **scope, **metrics, **diagnostics})
            print(f"  {variant} seed={seed} coverage={metrics['interval_coverage_pct']:.2f}% "
                  f"median width={metrics['median_width_min']:.2f} min", flush=True)

    per_order = []
    for (variant, seed), prediction_windows in windows.items():
        predictions = pd.concat(prediction_windows, ignore_index=True)
        identity = {"variant": variant, "seed": seed}
        results.append({**identity, "scope": "pooled", "group": "all",
                        **interval_metrics(predictions, prereg["bootstrap"])})
        for scope, groups in accept_slice_indices(predictions).items():
            for group, indices in groups.items():
                results.append({**identity, "scope": scope, "group": str(group),
                                **interval_metrics(predictions.iloc[indices])})
        if predictions_output is not None:
            columns = ["variant", "seed", "window", "order_id", "query_ts", *QUANTILE_COLUMNS,
                       "lower_80_minutes", "upper_80_minutes", "promise_p90_minutes", TARGET]
            if deadline_minutes is not None:
                columns.extend(["deadline_minutes", "late_risk"])
            per_order.append(predictions.loc[:, columns])

    write_report(results, output)
    if predictions_output is not None:
        predictions_output.parent.mkdir(parents=True, exist_ok=True)
        pd.concat(per_order, ignore_index=True).to_csv(predictions_output, index=False, float_format="%.8f")
