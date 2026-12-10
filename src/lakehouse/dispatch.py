"""Publish delivery operations at the completed V3 replay cutoff."""
from __future__ import annotations

import argparse
from hashlib import file_digest
import json
from pathlib import Path
from typing import TYPE_CHECKING

import numpy as np
import pandas as pd

from eta.features import build_observed_accept_features
from eta.intervals import AcceptEtaIntervalModel

if TYPE_CHECKING:
    from pyspark.sql import SparkSession


def _dispatch_candidates(
    orders: pd.DataFrame, model: AcceptEtaIntervalModel, as_of: pd.Timestamp, *, deadline_minutes: float, capacity: int,
) -> tuple[pd.DataFrame, pd.DataFrame, dict]:
    if not np.isfinite(deadline_minutes) or deadline_minutes <= 0 or capacity < 0:
        raise ValueError("Use a positive deadline and a nonnegative review capacity")
    if not model.close_zero_duration or as_of < model.available_from:
        raise ValueError("Replay requires a V3 model available by the decision time")

    seen = orders.loc[orders.accept_ts.lt(as_of)].reset_index(drop=True)
    seen["delivery_ts"] = seen.delivery_ts.where(seen.delivery_ts.lt(as_of))
    open_orders = seen.loc[seen.delivery_ts.isna()].copy()
    elapsed = (as_of - open_orders.accept_ts).dt.total_seconds() / 60
    overdue = elapsed.ge(deadline_minutes)
    can_score = open_orders.accept_ts.ge(model.available_from) & open_orders.courier_id.notna()
    eligible = open_orders.loc[~overdue & can_score].copy()
    return seen, eligible, {
        "deadline_minutes": deadline_minutes,
        "capacity": capacity,
        "open_orders": len(open_orders),
        "overdue_orders": int(overdue.sum()),
        "unscored_orders": int((~overdue & ~can_score).sum()),
        "eligible_orders": len(eligible),
        "above_deadline_p90": 0,
        "selected_orders": min(capacity, (len(eligible) + 4) // 5),
        "rows": [],
    }

def _forecast(
    seen: pd.DataFrame, eligible: pd.DataFrame, model: AcceptEtaIntervalModel, deadline_minutes: float,
) -> pd.DataFrame:
    history = seen.loc[seen.courier_id.notna()]
    features = build_observed_accept_features(history, close_zero_duration=model.close_zero_duration)
    order_ids = pd.Index(eligible.order_id, name="order_id")
    forecast = model.predict(features.loc[order_ids.astype(str)], deadline_minutes=deadline_minutes)
    return forecast.set_axis(order_ids)


def _rank(eligible: pd.DataFrame, forecast: pd.DataFrame, as_of: pd.Timestamp, snapshot: dict) -> dict:
    if eligible.empty:
        return snapshot
    ranked = eligible.join(forecast, on="order_id", validate="one_to_one")
    elapsed = (as_of - ranked.accept_ts).dt.total_seconds() / 60
    ranked["minutes_to_deadline"] = snapshot["deadline_minutes"] - elapsed
    ranked = ranked.sort_values(["promise_p90_minutes", "accept_ts", "order_id"], ascending=[False, True, True])
    snapshot["above_deadline_p90"] = int(ranked.late_risk.sum())
    columns = ["order_id", "region_id", "courier_id", "accept_ts", "minutes_to_deadline",
               "p50_minutes", "lower_80_minutes", "upper_80_minutes", "promise_p90_minutes", "late_risk"]
    selected = ranked.head(snapshot["selected_orders"])[columns].copy()
    selected["accept_ts"] = selected.accept_ts.dt.strftime("%Y-%m-%dT%H:%M:%S")
    snapshot["rows"] = selected.astype(object).where(selected.notna(), None).to_dict(orient="records")
    return snapshot


def rank_open_orders(
    orders: pd.DataFrame, model: AcceptEtaIntervalModel, as_of: pd.Timestamp, *, deadline_minutes: float, capacity: int,
) -> dict:
    """Score the open decisions using strictly earlier events for each acceptance."""
    seen, eligible, snapshot = _dispatch_candidates(
        orders, model, as_of, deadline_minutes=deadline_minutes, capacity=capacity,
    )
    if eligible.empty:
        return snapshot
    return _rank(eligible, _forecast(seen, eligible, model, deadline_minutes), as_of, snapshot)


def publish_dispatch(
    spark: SparkSession, warehouse: Path, models: Path, *, deadline_minutes: float, capacity: int,
    expected_cutoff: str | None = None,
) -> dict:
    from lakehouse.delivery_operations import (
        DELIVERY_EVALUATION, ETA_COLUMNS, PREDICTION_LOG, PREDICTION_SCHEMA, append_predictions,
        evaluate_deliveries, export_lifecycle, read_ledger,
    )
    from lakehouse.replay import (
        REPLAY_STATE, SILVER_ORDERS, TIMEZONE, _minio_storage, delta_location, read_delta, replay_lock, write_json_atomic,
    )

    warehouse = warehouse.resolve(strict=True)
    with replay_lock(warehouse):
        state = json.loads((warehouse / REPLAY_STATE).read_text(encoding="utf-8"))
        if state["pending_until"] is not None:
            raise ValueError("Finish the interrupted replay batch before publishing dispatch")
        if expected_cutoff is not None and state["cursor"] != expected_cutoff:
            raise ValueError("Replay advanced before dispatch could publish this cutoff")
        if spark.conf.get("spark.sql.session.timeZone") != state["timezone"] or state["timezone"] != TIMEZONE:
            raise ValueError("The decision and replay must use Asia/Shanghai")
        report = json.loads((models / "summary.json").read_text(encoding="utf-8"))
        model_path = models / "eta_model.json"
        model = AcceptEtaIntervalModel.load(model_path)
        if (report["scope"] != "historical_development" or report["source_sha256"] != state["source_sha256"]
                or report["seed"] != model.seed
                or pd.Timestamp(report["score_start"]) != model.available_from):
            raise ValueError("The V3 model report does not match this replay")

        with model_path.open("rb") as binary:
            model_sha256 = file_digest(binary, "sha256").hexdigest()
        root = _minio_storage(spark, None, state).get("delta_root", warehouse)
        order_state = read_delta(spark, delta_location(root, SILVER_ORDERS))
        orders = order_state.toPandas()
        as_of = pd.Timestamp(state["cursor"])
        seen, eligible, counts = _dispatch_candidates(
            orders, model, as_of, deadline_minutes=deadline_minutes, capacity=capacity,
        )

        prediction_path = delta_location(root, PREDICTION_LOG)
        predictions = read_ledger(spark, prediction_path, PREDICTION_SCHEMA)
        logged = predictions.toPandas().set_index("order_id", verify_integrity=True)
        if (logged.source_sha256.ne(state["source_sha256"]) | logged.model_sha256.ne(model_sha256)
                | logged.deadline_minutes.ne(deadline_minutes) | logged.issued_at.gt(as_of)).any():
            raise ValueError("Prediction log differs from this replay, model or deadline. Use a new warehouse.")
        new_orders = eligible.loc[~eligible.order_id.isin(logged.index)]
        if not new_orders.empty:
            predictions = append_predictions(
                spark, prediction_path, _forecast(seen, new_orders, model, deadline_minutes),
                new_orders.set_index("order_id").accept_ts, as_of=as_of, source_sha256=state["source_sha256"],
                model_sha256=model_sha256, deadline_minutes=deadline_minutes,
            )
            logged = predictions.toPandas().set_index("order_id", verify_integrity=True)

        evaluation = evaluate_deliveries(order_state, predictions, delta_location(root, DELIVERY_EVALUATION), as_of)
        evaluated = evaluation.toPandas().set_index("order_id", verify_integrity=True)
        lifecycle_sha256, metrics = export_lifecycle(warehouse, orders, logged, evaluated)
        snapshot = {
            "scope": "historical_replay",
            "source_sha256": state["source_sha256"],
            "delta_root": state.get("delta_root"),
            "timezone": state["timezone"],
            "as_of": state["cursor"],
            "model_available_from": model.available_from.isoformat(),
            "model_sha256": model_sha256,
            "lifecycle_sha256": lifecycle_sha256,
            "evaluation": metrics,
            **_rank(eligible, logged.loc[:, list(ETA_COLUMNS)], as_of, counts),
        }
        write_json_atomic(warehouse / "dispatch_snapshot.json", snapshot)
        return snapshot


def main() -> None:
    from lakehouse.common import create_spark

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--warehouse", type=Path, required=True)
    parser.add_argument("--models", type=Path, required=True)
    parser.add_argument("--capacity", type=int, required=True)
    parser.add_argument("--deadline-minutes", type=float, default=360.)
    args = parser.parse_args()
    spark = create_spark("LaDe V3 dispatch snapshot")
    try:
        snapshot = publish_dispatch(spark, args.warehouse, args.models, deadline_minutes=args.deadline_minutes,
                                    capacity=args.capacity)
        print(json.dumps({key: value for key, value in snapshot.items() if key != "rows"}, indent=2))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
