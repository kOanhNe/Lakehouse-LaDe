"""Event-time ETA features with an explicit column contract.

The feature builder never uses delivery fields from a candidate or a pending
order. Historical delivery GPS is allowed only after the delivery event.
"""
from __future__ import annotations

from pathlib import Path

import numpy as np
import pandas as pd
import yaml

from lakehouse import PROJECT_ROOT

SCHEMA_PATH = PROJECT_ROOT / "config" / "schema.yaml"


class FeatureContractError(ValueError):
    """Raised when an input violates the declared data contract."""


def load_schema(path: Path = SCHEMA_PATH) -> dict:
    with path.open(encoding="utf-8") as fh:
        return yaml.safe_load(fh)


def role_columns(role: str, schema: dict | None = None) -> list[str]:
    schema = schema or load_schema()
    try:
        return list(schema["feature_roles"][role])
    except KeyError as exc:
        raise FeatureContractError(f"Unknown feature role: {role}") from exc


def haversine_km(lat1, lon1, lat2, lon2):
    lat1, lon1, lat2, lon2 = map(np.radians, [lat1, lon1, lat2, lon2])
    a = np.sin((lat2 - lat1) / 2) ** 2 + np.cos(lat1) * np.cos(lat2) * np.sin((lon2 - lon1) / 2) ** 2
    return 2 * 6371.0088 * np.arcsin(np.sqrt(np.clip(a, 0, 1)))


def _valid_coordinates(lat: pd.Series, lng: pd.Series) -> pd.Series:
    return lat.between(-90, 90) & lng.between(-180, 180) & ~(lat.eq(0) & lng.eq(0))


def acceptance_distance(candidates: pd.DataFrame) -> pd.Series:
    valid = (
        candidates.accept_gps_ts.le(candidates.accept_ts)
        & _valid_coordinates(candidates.accept_gps_lat, candidates.accept_gps_lng)
        & _valid_coordinates(candidates.lat, candidates.lng)
    )
    return haversine_km(candidates.accept_gps_lat, candidates.accept_gps_lng,
                        candidates.lat, candidates.lng).where(valid)


def _completion_history(
    candidates: pd.DataFrame, completed: pd.DataFrame, keys: str | list[str],
    value: str, days: int | None = None,
) -> tuple[np.ndarray, np.ndarray]:
    """Count and average observed completions in [query - days, query)."""
    positions = candidates.groupby(keys, sort=False).indices
    query = candidates.accept_ts.to_numpy(dtype="datetime64[ns]")
    counts = np.zeros(len(candidates), dtype=int)
    averages = np.full(len(candidates), np.nan)
    for key, history in completed.loc[completed[value].notna()].groupby(keys, sort=False):
        idx = positions.get(key)
        if idx is None:
            continue
        times = history.delivery_ts.to_numpy(dtype="datetime64[ns]")
        end = np.searchsorted(times, query[idx], side="left")
        start = 0 if days is None else np.searchsorted(
            times, query[idx] - np.timedelta64(days, "D"), side="left",
        )
        totals = np.r_[0., history[value].to_numpy(dtype=float).cumsum()]
        n = end - start
        counts[idx] = n
        averages[idx] = np.divide(totals[end] - totals[start], n,
                                  out=np.full(len(idx), np.nan), where=n > 0)
    return counts, averages


def _observed_courier_state(candidates: pd.DataFrame, completed: pd.DataFrame, closed: pd.DataFrame) -> pd.DataFrame:
    delivery_groups = {courier: rows for courier, rows in completed.groupby("courier_id", sort=False)}
    closure_times = {courier: np.sort(rows.delivery_ts.to_numpy(dtype="datetime64[ns]"))
                     for courier, rows in closed.groupby("courier_id", sort=False)}
    query = candidates.accept_ts.to_numpy(dtype="datetime64[ns]")
    day = candidates.accept_ts.dt.normalize().to_numpy(dtype="datetime64[ns]")
    accepted_today = np.zeros(len(candidates), dtype=int)
    delivered_today = np.zeros(len(candidates), dtype=int)
    pending = np.zeros(len(candidates), dtype=int)
    idle = np.full(len(candidates), np.nan)
    distance = np.full(len(candidates), np.nan)
    for courier, idx in candidates.groupby("courier_id", sort=False).indices.items():
        accepted = np.sort(query[idx])
        earlier = np.searchsorted(accepted, query[idx], side="left")
        accepted_today[idx] = earlier - np.searchsorted(accepted, day[idx], side="left")
        pending[idx] = earlier
        if courier in closure_times:
            pending[idx] -= np.searchsorted(closure_times[courier], query[idx], side="left")
        history = delivery_groups.get(courier)
        if history is None:
            continue
        times = history.delivery_ts.to_numpy(dtype="datetime64[ns]")
        seen = np.searchsorted(times, query[idx], side="left")
        delivered_today[idx] = seen - np.searchsorted(times, day[idx], side="left")
        has_last = seen > 0
        eligible = idx[has_last]
        last = history.iloc[seen[has_last] - 1]
        idle[eligible] = (query[eligible] - times[seen[has_last] - 1]) / np.timedelta64(1, "m")
        current = candidates.iloc[eligible]
        valid = (_valid_coordinates(current.lat, current.lng).to_numpy(dtype=bool, na_value=False)
                 & _valid_coordinates(last.lat, last.lng).to_numpy(dtype=bool, na_value=False))
        distance[eligible] = np.where(valid, haversine_km(
            current.lat.to_numpy(dtype=float, na_value=np.nan),
            current.lng.to_numpy(dtype=float, na_value=np.nan),
            last.lat.to_numpy(dtype=float, na_value=np.nan),
            last.lng.to_numpy(dtype=float, na_value=np.nan),
        ), np.nan)
    return pd.DataFrame({
        "pending_order_count": pending, "courier_accepted_today": accepted_today,
        "courier_delivered_today": delivered_today, "courier_idle_min": idle,
        "distance_to_last_delivery_km": distance,
    }, index=candidates.index)


def build_observed_accept_features(events: pd.DataFrame, *, close_zero_duration: bool = True) -> pd.DataFrame:
    """Use earlier events even when their eventual labels are missing.

    Zero-duration completions close the queue but do not enter averages.
    """
    schema = load_schema()
    candidates = events.loc[events.accept_ts.notna(), role_columns("candidate", schema)].copy()
    candidates["order_id"] = candidates.order_id.astype(str)
    candidates = candidates.set_index("order_id", verify_integrity=True)
    completed = events.loc[:, role_columns("observed_completed", schema)].reset_index(drop=True)
    duration = (completed.delivery_ts - completed.accept_ts).dt.total_seconds() / 60
    closed = completed.loc[duration.ge(0) if close_zero_duration else duration.gt(0)]
    completed = completed.loc[duration.gt(0)].assign(duration_min=duration)
    completed = completed.sort_values(["delivery_ts", "order_id"], kind="stable")
    candidates["hour"] = candidates.accept_ts.dt.hour
    completed["hour"] = completed.accept_ts.dt.hour
    delivered_on = completed.delivery_ts.dt.normalize()
    gaps = completed.groupby(["courier_id", delivered_on], sort=False).delivery_ts.diff()
    completed["gap_min"] = gaps.dt.total_seconds() / 60

    features = _observed_courier_state(candidates, completed, closed)
    features["completed_order_count"], features["courier_avg_min"] = _completion_history(
        candidates, completed, "courier_id", "duration_min",
    )
    features["aoi_past_count"], features["aoi_past_avg_min"] = _completion_history(
        candidates, completed, "aoi_id", "duration_min",
    )
    features["aoi_recent_count"], features["aoi_recent_avg_min"] = _completion_history(
        candidates, completed, "aoi_id", "duration_min", days=28,
    )
    features["region_hour_recent_count"], features["region_hour_recent_avg_min"] = _completion_history(
        candidates, completed, ["region_id", "hour"], "duration_min", days=28,
    )
    _, features["courier_recent_avg_min"] = _completion_history(
        candidates, completed, "courier_id", "duration_min", days=7,
    )
    _, features["courier_recent_gap_avg_min"] = _completion_history(
        candidates, completed, "courier_id", "gap_min", days=7,
    )
    features["accept_to_stop_km"] = acceptance_distance(candidates)
    candidate_columns = {"lat": "candidate_lat", "lng": "candidate_lng",
                         "aoi_type": "candidate_aoi_type", "region_id": "candidate_region_id"}
    features = features.join(candidates.loc[:, list(candidate_columns)].rename(columns=candidate_columns))
    features["accept_hour"] = candidates.hour + candidates.accept_ts.dt.minute / 60
    return features
