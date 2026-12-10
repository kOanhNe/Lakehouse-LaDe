"""Split conformal intervals and one-sided promises in minutes from acceptance."""
from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
import json
from math import ceil
from pathlib import Path
from tempfile import NamedTemporaryFile
from typing import TYPE_CHECKING

import numpy as np
import pandas as pd

from .dataset import (
    ACCEPT_VARIANTS, QUEUE_HISTORY_VARIANT, TARGET, observed_order_features,
    rolling_origin_rows, split_interval_calibration,
)
from .metrics import cluster_mean_bootstrap
from .model import fit_accept_eta

if TYPE_CHECKING:
    from lightgbm import Booster

QUANTILE_LEVELS = (0.10, 0.50, 0.90)
QUANTILE_COLUMNS = ("p10_minutes", "p50_minutes", "p90_minutes")


def _ordered_quantiles(quantiles: np.ndarray) -> np.ndarray:
    values = np.asarray(quantiles, dtype=float)
    if values.ndim != 2 or values.shape[1] != len(QUANTILE_LEVELS) or not np.isfinite(values).all():
        raise ValueError("Expected finite predictions in three quantile columns")
    return np.sort(np.maximum(values, 0.0), axis=1)


def _conformal_offset(scores: np.ndarray, coverage: float) -> float:
    rank = ceil((len(scores) + 1) * coverage)
    if rank > len(scores):
        raise ValueError(f"Too few calibration labels for finite {coverage:.0%} coverage")
    return float(np.partition(scores, rank - 1)[rank - 1])


@dataclass(frozen=True)
class EtaIntervalCalibration:
    interval_offset_min: float
    promise_offset_min: float

    @classmethod
    def fit(cls, actual: np.ndarray, quantiles: np.ndarray) -> EtaIntervalCalibration:
        lower, _, upper = _ordered_quantiles(quantiles).T
        actual = np.asarray(actual, dtype=float)
        if actual.shape != lower.shape or not np.isfinite(actual).all() or (actual < 0).any():
            raise ValueError("Expected one finite nonnegative duration per calibration row")
        interval_scores = np.maximum(lower - actual, actual - upper)
        return cls(_conformal_offset(interval_scores, 0.80), _conformal_offset(actual - upper, 0.90))

    def predict(self, quantiles: np.ndarray, *, deadline_minutes: float | None = None) -> pd.DataFrame:
        ordered = _ordered_quantiles(quantiles)
        lower, median, upper = ordered.T
        # Retain the median if a negative offset would shrink a tight interval past it.
        result = pd.DataFrame(ordered, columns=QUANTILE_COLUMNS).assign(
            lower_80_minutes=np.minimum(median, np.maximum(0.0, lower - self.interval_offset_min)),
            upper_80_minutes=np.maximum(median, upper + self.interval_offset_min),
            promise_p90_minutes=np.maximum(median, upper + self.promise_offset_min),
        )
        if deadline_minutes is not None:
            if not np.isfinite(deadline_minutes) or deadline_minutes <= 0:
                raise ValueError("The deadline must be a positive finite number of minutes after acceptance")
            result["late_risk"] = result.promise_p90_minutes.gt(deadline_minutes)
        return result


def fit_interval_quantiles(
    train: pd.DataFrame, early_stopping: pd.DataFrame, features: list[str], seed: int, *,
    params: dict | None = None, **fit_options,
):
    params = params or {}
    return [fit_accept_eta(train, early_stopping, features, seed, objective="quantile",
                           params={**params, "alpha": alpha, "metric": "quantile"},
                           **fit_options) for alpha in QUANTILE_LEVELS]


@dataclass(frozen=True)
class AcceptEtaIntervalModel:
    boosters: tuple[Booster, ...]
    medians: pd.Series
    calibration: EtaIntervalCalibration
    available_from: pd.Timestamp
    seed: int
    close_zero_duration: bool = False

    def predict(self, frame: pd.DataFrame, *, deadline_minutes: float | None = None) -> pd.DataFrame:
        inputs = frame.loc[:, self.medians.index].fillna(self.medians)
        quantiles = np.column_stack([booster.predict(inputs, num_threads=1) for booster in self.boosters])
        return self.calibration.predict(quantiles, deadline_minutes=deadline_minutes)

    def save(self, path: Path) -> None:
        """Atomically write the native LightGBM models and their inference settings."""
        path = Path(path)
        payload = {
            "version": 2 if self.close_zero_duration else 1,
            "variant": QUEUE_HISTORY_VARIANT,
            "features": self.medians.index.tolist(),
            "medians": [None if pd.isna(value) else float(value) for value in self.medians],
            "lightgbm_models": [booster.model_to_string() for booster in self.boosters],
            "interval_offset_min": self.calibration.interval_offset_min,
            "promise_offset_min": self.calibration.promise_offset_min,
            "available_from": self.available_from.isoformat(),
            "seed": self.seed,
        }
        path.parent.mkdir(parents=True, exist_ok=True)
        temporary = NamedTemporaryFile(mode="w", encoding="utf-8", dir=path.parent, delete=False)
        temporary_path = Path(temporary.name)
        try:
            with temporary:
                json.dump(payload, temporary, allow_nan=False)
            temporary_path.replace(path)
        finally:
            temporary_path.unlink(missing_ok=True)

    @classmethod
    def load(cls, path: Path) -> AcceptEtaIntervalModel:
        from lightgbm import Booster

        payload = json.loads(Path(path).read_text(encoding="utf-8"))
        features = ACCEPT_VARIANTS[QUEUE_HISTORY_VARIANT]
        if (payload["version"] not in (1, 2) or payload["variant"] != QUEUE_HISTORY_VARIANT
                or payload["features"] != features or len(payload["lightgbm_models"]) != len(QUANTILE_LEVELS)):
            raise ValueError("Unsupported acceptance ETA model artifact")
        boosters = tuple(Booster(model_str=model) for model in payload["lightgbm_models"])
        if any(booster.feature_name() != features for booster in boosters):
            raise ValueError("LightGBM feature order does not match the acceptance ETA contract")
        medians = pd.Series(payload["medians"], index=features, dtype=float)
        calibration = EtaIntervalCalibration(payload["interval_offset_min"], payload["promise_offset_min"])
        return cls(boosters, medians, calibration, pd.Timestamp(payload["available_from"]), payload["seed"],
                   close_zero_duration=payload["version"] == 2)


def fit_accept_intervals(samples: pd.DataFrame, orders: pd.DataFrame, *,
                         seed: int = 42, close_zero_duration: bool = False) -> tuple[AcceptEtaIntervalModel, pd.DataFrame]:
    """Fit before the last development window and return that window for offline scoring."""
    train, validation, scored = next(rolling_origin_rows(samples, orders, last_only=True))
    early_stopping, conformal = split_interval_calibration(validation, orders)
    model = fit_interval_partitions(train, early_stopping, conformal, seed=seed, close_zero_duration=close_zero_duration,
                                    available_from=scored.query_ts.min().normalize())
    return model, scored


def fit_interval_partitions(
    train: pd.DataFrame, early_stopping: pd.DataFrame, conformal: pd.DataFrame, *,
    available_from: pd.Timestamp, seed: int, close_zero_duration: bool, **fit_options,
) -> AcceptEtaIntervalModel:
    """Fit on a caller's dated fit, tuning and conformal partitions."""
    features = ACCEPT_VARIANTS[QUEUE_HISTORY_VARIANT]
    models = fit_interval_quantiles(train, early_stopping, features, seed, **fit_options)
    quantiles = np.column_stack([model.predict(conformal) for model in models])
    calibration = EtaIntervalCalibration.fit(conformal[TARGET].to_numpy(), quantiles)
    medians = pd.to_numeric(models[0].medians).astype(float)
    return AcceptEtaIntervalModel(
        tuple(model.estimator.booster_ for model in models), medians,
        calibration, available_from, seed, close_zero_duration=close_zero_duration,
    )


def predict_order(model: AcceptEtaIntervalModel, order: Mapping, history: pd.DataFrame,
                  *, deadline_minutes: float = 360.0) -> dict:
    """Predict one unlabelled order at acceptance using parsed order events as history."""
    accept_ts = pd.Timestamp(order.get("accept_ts"))
    if pd.notna(accept_ts) and accept_ts.tzinfo is None and accept_ts < model.available_from:
        raise ValueError(f"Model requires an acceptance time on or after {model.available_from}")
    inputs = observed_order_features(order, history, close_zero_duration=model.close_zero_duration)
    prediction = model.predict(inputs, deadline_minutes=deadline_minutes).iloc[0].to_dict()
    return {"order_id": str(order["order_id"]), "deadline_minutes": deadline_minutes, **prediction}


def deadline_risk_metrics(scored: pd.DataFrame) -> dict:
    late_at_deadline = scored[TARGET].gt(scored.deadline_minutes)
    flagged = int(scored.late_risk.sum())
    late = int(late_at_deadline.sum())
    flagged_and_late = int((scored.late_risk & late_at_deadline).sum())
    base_rate = 100 * late / len(scored)
    precision = 100 * flagged_and_late / flagged if flagged else None
    return {
        "deadline_minutes": scored.deadline_minutes.iloc[0], "flagged_n": flagged,
        "observed_late_n": late, "flagged_and_late_n": flagged_and_late,
        "deadline_late_base_pct": base_rate, "late_risk_flag_rate_pct": 100 * flagged / len(scored),
        "late_risk_precision_pct": precision,
        "late_risk_recall_pct": 100 * flagged_and_late / late if late else None,
        "late_risk_lift": precision / base_rate if precision is not None and base_rate else None,
    }


def interval_metrics(scored: pd.DataFrame, bootstrap: dict | None = None) -> dict:
    actual = scored[TARGET]
    width = scored.upper_80_minutes - scored.lower_80_minutes
    covered = actual.between(scored.lower_80_minutes, scored.upper_80_minutes)
    on_time = actual.le(scored.promise_p90_minutes)
    result = {
        "n": len(scored), "nominal_interval_pct": 80, "nominal_promise_pct": 90,
        "raw_interval_coverage_pct": 100 * actual.between(scored.p10_minutes, scored.p90_minutes).mean(),
        "interval_coverage_pct": 100 * covered.mean(),
        "mean_width_min": width.mean(), "median_width_min": width.median(),
        "median_upper_80_min": scored.upper_80_minutes.median(),
        "promise_coverage_pct": 100 * on_time.mean(), "late_after_promise_pct": 100 * (~on_time).mean(),
        "mean_promise_min": scored.promise_p90_minutes.mean(),
        "median_promise_min": scored.promise_p90_minutes.median(),
        "p50_mean_error_min": (scored.p50_minutes - actual).mean(),
    }
    errors = actual.to_numpy()[:, None] - scored.loc[:, list(QUANTILE_COLUMNS)].to_numpy()
    pinball = np.maximum(errors * QUANTILE_LEVELS, errors * (np.asarray(QUANTILE_LEVELS) - 1)).mean(axis=0)
    result.update({f"pinball_{name}": value for name, value in zip(QUANTILE_COLUMNS, pinball)})
    if "promise_delta_vs_region_hour_min" in scored:
        result["mean_promise_delta_vs_region_hour_min"] = scored.promise_delta_vs_region_hour_min.mean()
    if "late_risk" in scored:
        result.update(deadline_risk_metrics(scored))
    if bootstrap is not None:
        groups = scored.courier_id.astype(str) + "|" + scored.courier_day
        if groups.nunique() >= 2:
            for name, success in (("interval", covered), ("promise", on_time)):
                ci = cluster_mean_bootstrap(100 * success, groups, n_boot=bootstrap["n_resamples"],
                                            seed=bootstrap["seed"])
                result.update({f"{name}_ci95_low_pct": ci["ci95_low"], f"{name}_ci95_high_pct": ci["ci95_high"]})
            result.update(clusters=groups.nunique(), n_boot=bootstrap["n_resamples"], bootstrap_seed=bootstrap["seed"])
    return result
