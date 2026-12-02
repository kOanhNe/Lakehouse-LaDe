"""Reproduce interval calibration probes on the registered development windows."""
from __future__ import annotations

import argparse
from collections import defaultdict
from pathlib import Path

import numpy as np
import pandas as pd

from lakehouse import PROJECT_ROOT as ROOT
from eta.dataset import (
    OBSERVED_ACCEPT_VARIANTS, QUEUE_HISTORY_VARIANT, TARGET, attach_observed_context,
    labels_available_before, rolling_origin_rows, split_interval_calibration,
)
from eta.intervals import EtaIntervalCalibration
from scripts.experiments.run_eta_accept_benchmark import (
    accept_slice_indices, fit_interval_quantiles, load_benchmark_samples, write_report,
)

SEED = 42


def interval_outcomes(actual: np.ndarray, quantiles: np.ndarray, adjustment: EtaIntervalCalibration) -> pd.DataFrame:
    estimates = adjustment.predict(quantiles)
    truth = pd.Series(actual)
    return pd.DataFrame({
        "covered": truth.between(estimates.lower_80_minutes, estimates.upper_80_minutes),
        "on_time": truth.le(estimates.promise_p90_minutes),
        "width_min": estimates.upper_80_minutes - estimates.lower_80_minutes,
        "promise_min": estimates.promise_p90_minutes,
    })


def compare_outcomes(baseline: pd.DataFrame, alternative: pd.DataFrame) -> dict:
    result = {"n": len(baseline)}
    for name, rows in (("baseline", baseline), ("alternative", alternative)):
        result.update({
            f"{name}_interval_coverage_pct": 100 * rows.covered.mean(),
            f"{name}_promise_coverage_pct": 100 * rows.on_time.mean(),
            f"{name}_median_width_min": rows.width_min.median(),
            f"{name}_median_promise_min": rows.promise_min.median(),
        })
    return result


def daily_interval_outcomes(
    evaluation: pd.DataFrame,
    quantiles: np.ndarray,
    orders: pd.DataFrame,
    score_start: pd.Timestamp,
    *,
    lookback_days: int = 7,
) -> pd.DataFrame:
    """Recalibrate at each scoring midnight using the preceding seven days of observed labels."""
    query_days = evaluation.query_ts.dt.normalize()
    score_days = query_days[query_days.ge(score_start)].drop_duplicates().sort_values()
    lookback = pd.Timedelta(days=lookback_days)
    outcomes = []
    for day in score_days:
        recent = query_days.ge(day - lookback) & query_days.lt(day)
        available = labels_available_before(evaluation.loc[recent], orders, day)
        calibration_positions = evaluation.index.get_indexer(available.index)
        adjustment = EtaIntervalCalibration.fit(available[TARGET], quantiles[calibration_positions])
        scored = query_days.eq(day)
        rows = interval_outcomes(
            evaluation.loc[scored, TARGET].to_numpy(), quantiles[scored.to_numpy()], adjustment,
        )
        outcomes.append(rows.set_axis(evaluation.index[scored]))
    return pd.concat(outcomes, verify_integrity=True)


def fit_window_quantiles(observed, orders, train, validation, scored, *, seed=SEED):
    """Fit one shared quantile model set and predict the calibration pool and score rows."""
    early_stopping, calibration = split_interval_calibration(validation, orders)
    conformal_start = calibration.query_ts.min().normalize()
    score_start = scored.query_ts.min().normalize()
    all_calibration = observed.loc[observed.query_ts.ge(conformal_start) & observed.query_ts.lt(score_start)]
    if not labels_available_before(all_calibration, orders, score_start).index.equals(calibration.index):
        raise ValueError(f"Calibration dates do not reproduce the labels available at {score_start.date()}")
    evaluation = pd.concat([all_calibration, scored], verify_integrity=True)
    features = OBSERVED_ACCEPT_VARIANTS[QUEUE_HISTORY_VARIANT]
    models = fit_interval_quantiles(train, early_stopping, features, seed)
    predictions = np.column_stack([model.predict(evaluation) for model in models])
    return calibration, evaluation, predictions


def run(source: Path, output: Path) -> None:
    if source.resolve() == output.resolve():
        raise ValueError("Output path must differ from the source CSV")
    _, orders, samples = load_benchmark_samples(source)
    observed = attach_observed_context(samples, orders.reset_index())
    results, daily_pairs, batch_pairs = [], [], defaultdict(list)

    for fold, (train, validation, scored) in enumerate(rolling_origin_rows(observed, orders), 1):
        score_start = scored.query_ts.min().normalize()
        print(f"Window {fold} from {score_start.date()} | fit={len(train)} score={len(scored)}", flush=True)
        calibration, evaluation, predictions = fit_window_quantiles(observed, orders, train, validation, scored)
        conformal_start = calibration.query_ts.min().normalize()
        all_calibration = evaluation.iloc[:-len(scored)]
        all_q, score_q = predictions[:len(all_calibration)], predictions[len(all_calibration):]
        available_q = all_q[all_calibration.index.isin(calibration.index)]
        actual = scored[TARGET].to_numpy()

        baseline = EtaIntervalCalibration.fit(calibration[TARGET], available_q)
        restored = EtaIntervalCalibration.fit(all_calibration[TARGET], all_q)
        # The score-window quantile describes drift. It is never applied as a prediction adjustment.
        score_q80 = EtaIntervalCalibration.fit(actual, score_q).interval_offset_min
        baseline_rows = interval_outcomes(actual, score_q, baseline)
        restored_rows = interval_outcomes(actual, score_q, restored)
        late_labels = len(all_calibration) - len(calibration)
        results.append({
            "experiment": "late_calibration_labels", "group": str(fold), "seed": SEED,
            "conformal_start": conformal_start.date(), "score_start": score_start.date(),
            "conformal_eligible_n": len(all_calibration), "conformal_available_n": len(calibration),
            "conformal_late_n": late_labels, "conformal_late_pct": 100 * late_labels / len(all_calibration),
            "baseline_interval_offset_min": baseline.interval_offset_min,
            "alternative_interval_offset_min": restored.interval_offset_min,
            "score_interval_q80_min": score_q80,
            **compare_outcomes(baseline_rows, restored_rows),
        })

        daily_rows = daily_interval_outcomes(evaluation, predictions, orders, score_start)
        daily_pairs.append((baseline_rows, daily_rows))
        results.append({
            "experiment": "daily_calibration", "group": str(fold), "seed": SEED,
            "conformal_start": conformal_start.date(), "score_start": score_start.date(),
            **compare_outcomes(baseline_rows, daily_rows),
        })

        calibration_groups = accept_slice_indices(calibration)["batch_size"]
        for group, positions in accept_slice_indices(scored)["batch_size"].items():
            if group not in calibration_groups:
                raise ValueError(f"No calibration labels for batch group {group} in window {fold}")
            cal_positions = calibration_groups[group]
            by_batch = EtaIntervalCalibration.fit(calibration.iloc[cal_positions][TARGET], available_q[cal_positions])
            batch_rows = interval_outcomes(actual[positions], score_q[positions], by_batch)
            batch_pairs[group].append((baseline_rows.iloc[positions], batch_rows))

    for group, pairs in batch_pairs.items():
        baseline, alternative = zip(*pairs)
        results.append({
            "experiment": "mondrian_batch", "group": group, "seed": SEED,
            **compare_outcomes(pd.concat(baseline), pd.concat(alternative)),
        })
    fixed_by_window, daily_by_window = zip(*daily_pairs)
    results.append({
        "experiment": "daily_calibration", "group": "all", "seed": SEED,
        **compare_outcomes(pd.concat(fixed_by_window), pd.concat(daily_by_window)),
    })
    write_report(results, output)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, default=ROOT / "data" / "delivery_yt.csv")
    parser.add_argument("--output", type=Path, default=ROOT / "reports" / "eta" / "eta_accept_interval_diagnostics.csv")
    args = parser.parse_args()
    run(args.source, args.output)


if __name__ == "__main__":
    main()
