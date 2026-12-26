"""Tạo đặc trưng lúc nhận, ghép nhãn và chia cửa sổ thời gian."""
from __future__ import annotations

from collections.abc import Mapping
from pathlib import Path

import numpy as np
import pandas as pd

from lakehouse.config import SOURCE_COLUMNS

from .features import (
    build_observed_accept_features, load_schema, role_columns,
)

TARGET = "target_remaining_minutes"
B_FEATURES = [
    "pending_order_count", "completed_order_count", "courier_avg_min",
    "distance_to_last_delivery_km", "candidate_lat", "candidate_lng",
    "candidate_aoi_type", "candidate_region_id", "accept_hour",
]
AOI_FEATURES = ["aoi_past_avg_min", "aoi_past_count"]
QUEUE_HISTORY_FEATURES = [
    "courier_accepted_today", "courier_delivered_today", "courier_idle_min",
    "aoi_recent_count", "aoi_recent_avg_min", "region_hour_recent_count",
    "region_hour_recent_avg_min", "courier_recent_avg_min", "courier_recent_gap_avg_min",
]
FEATURES = [*B_FEATURES, *AOI_FEATURES, "accept_to_stop_km", *QUEUE_HISTORY_FEATURES]


def read_lade_csv(path: str | Path, year: int = 2022) -> pd.DataFrame:
    raw = pd.read_csv(path, dtype="string", keep_default_na=False)
    return parse_lade_frame(raw, year)


def parse_lade_frame(raw: pd.DataFrame, year: int = 2022) -> pd.DataFrame:
    """Parse an already loaded Bronze frame using the same CSV contract."""
    if list(raw.columns) != SOURCE_COLUMNS:
        raise ValueError(f"Expected LaDe-D columns, received {list(raw.columns)}")
    out = raw.astype('string')
    for col in ["region_id", "courier_id", "aoi_id", "aoi_type", "lng", "lat",
                "accept_gps_lng", "accept_gps_lat", "delivery_gps_lng", "delivery_gps_lat"]:
        out[col] = pd.to_numeric(out[col], errors="coerce")
    for source, target in [("accept_time", "accept_ts"), ("delivery_time", "delivery_ts"),
                           ("accept_gps_time", "accept_gps_ts"), ("delivery_gps_time", "delivery_gps_ts")]:
        out[target] = pd.to_datetime(f"{year}-" + out[source].astype(str), format="%Y-%m-%d %H:%M:%S", errors="coerce")
    out["delivery_minutes"] = (out.delivery_ts - out.accept_ts).dt.total_seconds() / 60
    out["ds_date"] = pd.to_datetime(f"{year}-" + out.ds.astype(str).str.zfill(4), format="%Y-%m%d", errors="coerce")
    return out


def build_acceptance_spine(events: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Return V3 query features and a separate table of valid delivery labels."""
    accepted = events.loc[events.accept_ts.notna() & events.courier_id.notna()].reset_index(drop=True)
    keys = accepted.order_id.astype("string")
    if keys.isna().any() or keys.str.strip().eq("").any() or keys.duplicated().any():
        raise ValueError("Acceptance events require unique, nonempty order_id values")
    accepted["order_id"] = keys
    queries = accepted[["order_id", "courier_id", "accept_ts"]].rename(columns={"accept_ts": "query_ts"})
    queries["courier_day"] = queries.query_ts.dt.strftime("%Y-%m-%d")
    features = build_observed_accept_features(accepted, close_zero_duration=True)
    features = features.loc[:, FEATURES]
    queries = queries.join(features, on="order_id", validate="one_to_one")

    duration = (accepted.delivery_ts - accepted.accept_ts).dt.total_seconds() / 60
    valid = duration.gt(0)
    labels = accepted.loc[valid, ["order_id", "delivery_ts"]].assign(**{TARGET: duration.loc[valid]})
    labels = labels.set_index("order_id", verify_integrity=True)
    return queries, labels


def observed_order_features(
    order: Mapping, history: pd.DataFrame, *, close_zero_duration: bool = True,
) -> pd.DataFrame:
    """Build the registered accept-time features from a candidate and parsed event history."""
    schema = load_schema()
    candidate_columns = role_columns("candidate", schema)
    gps_columns = {"accept_gps_ts", "accept_gps_lng", "accept_gps_lat"}
    missing = set(candidate_columns) - gps_columns - order.keys()
    unknown = order.keys() - set(candidate_columns)
    if missing or unknown:
        raise ValueError(f"Invalid order columns. Missing {sorted(missing)}; unexpected {sorted(unknown)}")
    if pd.isna(order["order_id"]) or not str(order["order_id"]).strip():
        raise ValueError("Expected a nonempty order_id")

    candidate = dict(order, order_id=str(order["order_id"]))
    for name in ("accept_ts", "accept_gps_ts"):
        timestamp = pd.Timestamp(order.get(name, pd.NaT))
        if (name == "accept_ts" and pd.isna(timestamp)) or timestamp.tzinfo is not None:
            raise ValueError(f"{name} must use the dataset's local time without a timezone offset")
        candidate[name] = timestamp
    for name in ("courier_id", "aoi_id", "aoi_type", "region_id", "lat", "lng", "accept_gps_lat", "accept_gps_lng"):
        candidate[name] = pd.to_numeric(candidate.get(name, np.nan))
    if pd.isna(candidate["courier_id"]):
        raise ValueError("Expected a courier_id")

    columns = list(dict.fromkeys([*candidate_columns, *role_columns("observed_completed", schema)]))
    candidate["delivery_ts"] = pd.NaT
    events = pd.DataFrame([candidate], columns=columns)
    if not history.empty:
        if history.order_id.astype(str).eq(candidate["order_id"]).any():
            raise ValueError("The candidate order_id is already in the history")
        earlier = history.loc[history.accept_ts.lt(candidate["accept_ts"]), columns].copy()
        later_delivery = earlier.delivery_ts.ge(candidate["accept_ts"])
        earlier.loc[later_delivery, "delivery_ts"] = pd.NaT
        if not earlier.empty:
            events = pd.concat([earlier, events], ignore_index=True)

    features = build_observed_accept_features(events, close_zero_duration=close_zero_duration)
    return features.loc[[candidate["order_id"]], FEATURES]


def labels_available_before(samples: pd.DataFrame, orders: pd.DataFrame, cutoff: pd.Timestamp) -> pd.DataFrame:
    """Select rows whose delivery label was observable before the fit cutoff."""
    return samples.loc[samples.order_id.map(orders.delivery_ts).lt(cutoff)]


def fixed_acceptance_windows(
    queries: pd.DataFrame, labels: pd.DataFrame, *, fit_end: pd.Timestamp, tuning_end: pd.Timestamp,
    score_start: pd.Timestamp, score_end_exclusive: pd.Timestamp,
) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """Attach labels only to dated fit, tuning and conformal partitions."""
    if not fit_end < tuning_end < score_start < score_end_exclusive:
        raise ValueError("Acceptance evaluation cutoffs must be strictly increasing")
    when = queries.query_ts
    masks = [when.lt(fit_end), when.ge(fit_end) & when.lt(tuning_end),
             when.ge(tuning_end) & when.lt(score_start)]
    train, early, conformal = (
        labels_available_before(queries.loc[mask], labels, cutoff).join(labels[TARGET], on="order_id",
                                                                       validate="one_to_one")
        for mask, cutoff in zip(masks, (fit_end, tuning_end, score_start))
    )
    scored = queries.loc[when.ge(score_start) & when.lt(score_end_exclusive)]
    if train.empty or early.empty or conformal.empty or scored.empty:
        raise ValueError("Expected observed fit, tuning and conformal labels and at least one candidate to score")
    return train, early, conformal, scored
