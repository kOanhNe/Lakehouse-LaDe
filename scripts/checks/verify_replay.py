"""Verify a fresh replay of the registered Yantai CSV against the batch Silver policy."""
from __future__ import annotations

import argparse
from datetime import timedelta
from hashlib import file_digest
import json
import os
from pathlib import Path
from unittest.mock import patch

from pyspark.sql import DataFrame, SparkSession, functions as F

from eta.dataset import load_accept_prereg
from eta.features import load_schema
from lakehouse import PROJECT_ROOT, replay
from lakehouse.common import create_spark, parse_timestamp
from lakehouse.notebooks import load_notebook_steps


STATUSES = ("OPEN", "DELIVERED", "DELIVERY_ONLY", "INVALID_TIMELINE")
VERIFY_COLUMNS = ["order_id", *replay.ACCEPT_FIELDS, "accept_ts", "delivery_ts", "delivery_minutes", "label_valid"]


def demo_snapshot(spark: SparkSession, warehouse: Path, order_id: str) -> dict:
    bronze = replay.read_delta(spark, warehouse / replay.BRONZE_EVENTS)
    silver = replay.read_delta(spark, warehouse / replay.SILVER_ORDERS)
    events = (bronze.where(F.col("order_id") == order_id)
              .withColumn("event_ts", F.col("event_ts").cast("string"))
              .withColumn("accept_gps_ts", F.col("accept_gps_ts").cast("string"))
              .orderBy("event_ts", "event_type"))
    order = (silver.where(F.col("order_id") == order_id)
             .select("order_id", F.col("accept_ts").cast("string").alias("accept_ts"),
                     F.col("delivery_ts").cast("string").alias("delivery_ts"),
                     "status", "label_valid", "delivery_minutes").first())
    return {
        "checkpoint": json.loads((warehouse / replay.REPLAY_STATE).read_text(encoding="utf-8")),
        "events": bronze.count(),
        "orders": silver.count(),
        "example_events": [row.asDict() for row in events.collect()],
        "example_order": order.asDict() if order else None,
    }


def demonstrate_recovery(spark: SparkSession, raw: DataFrame, source: Path, warehouse: Path, batch_hours: int) -> dict:
    order_id = "1213589"
    row = raw.where(F.col("order_id") == order_id).first()
    accept, delivery = (replay.local_timestamp(f"{os.getenv('DATA_YEAR', '2022')}-{row[col]}")
                        for col in ("accept_time", "delivery_time"))
    after_accept = accept + timedelta(seconds=1)
    after_delivery = delivery + timedelta(seconds=1)

    def advance(cutoff):
        return replay.run_replay(spark, source, warehouse, cutoff, batch_hours=batch_hours)

    advance(accept)
    received_neither = demo_snapshot(spark, warehouse, order_id)
    advance(after_accept)
    received_order = demo_snapshot(spark, warehouse, order_id)
    if received_neither["example_events"] or received_neither["example_order"] is not None:
        raise AssertionError("The example appeared at its exclusive acceptance cutoff")
    if received_order["example_order"]["status"] != "OPEN":
        raise AssertionError("Expected an open order after its acceptance")

    finalize = replay.write_json_atomic
    failure = "simulated stop after both Delta commits and before the final checkpoint"

    def interrupt_checkpoint(path, payload):
        if path.name == replay.REPLAY_STATE and payload["cursor"] == after_delivery.isoformat():
            raise RuntimeError(failure)
        return finalize(path, payload)

    with patch.object(replay, "write_json_atomic", interrupt_checkpoint):
        try:
            advance(after_delivery)
        except RuntimeError as exc:
            if str(exc) != failure:
                raise
        else:
            raise AssertionError("The checkpoint failure probe did not run")
    interrupted = demo_snapshot(spark, warehouse, order_id)
    if (interrupted["checkpoint"]["cursor"] != after_accept.isoformat()
            or interrupted["checkpoint"]["pending_until"] != after_delivery.isoformat()
            or interrupted["example_order"]["status"] != "DELIVERED"):
        raise AssertionError("Expected completed table writes with a pending checkpoint")
    recovery = advance(after_delivery)
    recovered = demo_snapshot(spark, warehouse, order_id)
    if (recovery["batches"] != 1 or recovered["checkpoint"]["pending_until"] is not None
            or recovered["events"] != interrupted["events"] or recovered["orders"] != interrupted["orders"]
            or recovered["example_order"] != interrupted["example_order"]):
        raise AssertionError("Recovering the batch changed its committed result")
    rerun = advance(after_delivery)
    if rerun["batches"] != 0:
        raise AssertionError("The completed batch should require no work")
    return {"raw_columns": raw.columns, "raw_example": row.asDict(), "before_acceptance": received_neither,
            "after_acceptance": received_order, "interrupted": interrupted, "recovered": recovered,
            "recovery_batches": recovery["batches"], "rerun_batches": rerun["batches"]}


def compare_batch(spark: SparkSession, raw: DataFrame, warehouse: Path) -> dict:
    batch, rejected = load_notebook_steps().split_silver(raw)
    baseline = batch.unionByName(rejected.drop("reject_reason"))
    gps_visible = parse_timestamp("accept_gps_time") <= F.col("accept_ts")
    baseline = baseline.withColumn("accept_gps_ts", F.when(gps_visible, parse_timestamp("accept_gps_time")))
    for col in ("accept_gps_lat", "accept_gps_lng"):
        baseline = baseline.withColumn(col, F.when(gps_visible, F.col(col)))
    baseline = baseline.withColumn("label_valid", F.col("eligible_duration")).select(*VERIFY_COLUMNS)
    bronze = replay.read_delta(spark, warehouse / replay.BRONZE_EVENTS)
    silver = replay.read_delta(spark, warehouse / replay.SILVER_ORDERS)
    replay._verify_table(baseline, silver, "Silver Order State under the batch policy")
    event_counts = bronze.agg(
        F.count("*").alias("events"),
        F.countDistinct("event_id").alias("unique_events"),
        F.count(F.when(F.col("event_type") == "ACCEPTED", 1)).alias("accepted_events"),
        F.count(F.when(F.col("event_type") == "DELIVERED", 1)).alias("delivered_events"),
    ).first().asDict()
    cross_day = F.to_date("accept_ts") != F.to_date("delivery_ts")
    duration = F.col("delivery_ts").cast("long") - F.col("accept_ts").cast("long")
    order_counts = silver.agg(
        F.count("*").alias("orders"),
        F.countDistinct("order_id").alias("unique_orders"),
        F.count(F.when(F.col("label_valid"), 1)).alias("label_valid"),
        F.count(F.when(cross_day, 1)).alias("cross_day_orders"),
        F.sum(F.when(F.col("label_valid"), duration)).alias("valid_delivery_seconds"),
    ).first().asDict()
    counts = {row.status: row["count"] for row in silver.groupBy("status").count().collect()}
    return {
        **event_counts, **order_counts,
        "duplicate_events": event_counts["events"] - event_counts["unique_events"],
        "duplicate_orders": order_counts["orders"] - order_counts["unique_orders"],
        "status_counts": {key: counts.get(key, 0) for key in STATUSES},
        "batch_silver_rows": batch.count(),
        "batch_rejected_rows": rejected.count(),
        "batch_compared_columns": VERIFY_COLUMNS,
    }


def verify_replay(spark: SparkSession, source: Path, warehouse: Path, *, batch_hours: int, demo: bool) -> dict:
    prereg = load_accept_prereg()
    year = str(load_schema()["assumptions"]["source_year"])
    with source.open("rb") as binary:
        checksum = file_digest(binary, "sha256").hexdigest()
    if checksum != prereg["data"]["sha256"] or os.getenv("DATA_YEAR", "2022") != year:
        raise ValueError("Verification requires the registered Yantai source and year")
    warehouse.mkdir(parents=True, exist_ok=False)
    raw = load_notebook_steps().read_bronze_csv(spark, source.resolve().as_uri())
    latest = raw.select(
        F.max(parse_timestamp("accept_time")).cast("string").alias("acceptance"),
        F.max(parse_timestamp("delivery_time")).cast("string").alias("delivery"),
    ).first()
    cutoff = replay.local_timestamp(max(latest.acceptance, latest.delivery)) + timedelta(seconds=1)
    trace = demonstrate_recovery(spark, raw, source, warehouse, batch_hours) if demo else None
    state = replay.run_replay(spark, source, warehouse, cutoff, batch_hours=batch_hours, verify=True)
    result = {"source_sha256": checksum, "latest_acceptance": latest.acceptance, "latest_delivery": latest.delivery,
              "cutoff": state["cursor"], **compare_batch(spark, raw, warehouse)}
    if trace is not None:
        result["demo"] = trace
    path = warehouse / "replay_verification.json"
    with path.open("x", encoding="utf-8") as output:
        json.dump(result, output, ensure_ascii=False, indent=2)
    return result


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, default=PROJECT_ROOT / "data/delivery_yt.csv")
    parser.add_argument("--warehouse", type=Path, required=True, help="Fresh local directory for the full replay")
    parser.add_argument("--batch-hours", type=int, default=2400)
    parser.add_argument("--demo", action="store_true", help="Record a real order and simulate a checkpoint failure")
    args = parser.parse_args()
    spark = create_spark("Verify Yantai incremental replay")
    try:
        result = verify_replay(spark, args.source, args.warehouse, batch_hours=args.batch_hours, demo=args.demo)
        print(json.dumps({key: value for key, value in result.items() if key != "demo"}, indent=2))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
