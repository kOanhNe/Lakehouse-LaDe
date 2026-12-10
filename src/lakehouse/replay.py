"""Replay LaDe event timestamps into a separate Delta warehouse."""
from __future__ import annotations

import argparse
from contextlib import contextmanager
from datetime import datetime, timedelta
from hashlib import file_digest
import json
import os
from pathlib import Path
import re
from tempfile import NamedTemporaryFile
from time import sleep
from uuid import uuid4

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, functions as F

from lakehouse.common import create_spark, parse_timestamp, require_unique_orders
from lakehouse.etl import read_bronze_csv


BRONZE_EVENTS = "bronze_events"
SILVER_ORDERS = "silver_order_state"
REPLAY_STATE = "replay_state.json"
TIMESTAMP_ISSUES = "replay_timestamp_issues.json"
TIMEZONE = "Asia/Shanghai"
ACCEPT_FIELDS = ("city", "courier_id", "region_id", "aoi_id", "aoi_type", "lat", "lng",
                 "accept_gps_ts", "accept_gps_lat", "accept_gps_lng")


def local_timestamp(value: str) -> datetime:
    timestamp = datetime.fromisoformat(value)
    if timestamp.tzinfo is not None or timestamp.microsecond:
        raise ValueError("Use a local timestamp at second precision in Asia/Shanghai")
    return timestamp


def write_json_atomic(path: Path, payload: dict) -> None:
    write_text_atomic(path, json.dumps(payload, ensure_ascii=False, allow_nan=False))


def write_text_atomic(path: Path, contents: str) -> None:
    output = NamedTemporaryFile(mode="w", encoding="utf-8", newline="", dir=path.parent, delete=False)
    temporary = Path(output.name)
    try:
        with output:
            output.write(contents)
            output.flush()
            os.fsync(output.fileno())
        for attempt in range(5):
            try:
                temporary.replace(path)
                break
            except PermissionError:
                # Windows bind mounts can briefly deny a replace while the file is open.
                if attempt == 4:
                    raise
                sleep(0.05 * 2**attempt)
    finally:
        temporary.unlink(missing_ok=True)


@contextmanager
def replay_lock(warehouse: Path):
    """Serialize commands against one local warehouse. Closing the handle releases the lock."""
    with (warehouse / ".replay.lock").open("a+b") as handle:
        try:
            if os.name == "nt":
                import msvcrt
                handle.seek(0)
                msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl
                fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            raise ValueError(f"Another replay command holds the lock for {warehouse}") from exc
        yield


def build_events(raw: DataFrame) -> DataFrame:
    """Keep acceptance attributes on ACCEPTED and publish only a time on DELIVERED."""
    accepted_at = parse_timestamp("accept_time")
    gps_at = parse_timestamp("accept_gps_time")
    gps_visible = gps_at <= accepted_at
    accepted = raw.select(
        "order_id", F.lit("ACCEPTED").alias("event_type"), accepted_at.alias("event_ts"), "city",
        *(F.col(name).cast("long").alias(name) for name in ("courier_id", "region_id", "aoi_id", "aoi_type")),
        *(F.col(name).cast("double").alias(name) for name in ("lat", "lng")),
        F.when(gps_visible, gps_at).alias("accept_gps_ts"),
        *(F.when(gps_visible, F.col(name).cast("double")).alias(name) for name in ("accept_gps_lat", "accept_gps_lng")),
    )
    delivered = raw.select("order_id", F.lit("DELIVERED").alias("event_type"),
                           parse_timestamp("delivery_time").alias("event_ts"))
    return (accepted.unionByName(delivered, allowMissingColumns=True).where("event_ts IS NOT NULL")
            .withColumn("event_id", F.concat_ws("/", "order_id", "event_type")))


def timestamp_issues(raw: DataFrame) -> DataFrame:
    """Link rejected event times and withheld acceptance GPS to the immutable CSV."""
    accepted_at = parse_timestamp("accept_time")
    gps_at = parse_timestamp("accept_gps_time")

    def issues(column: str, event_type: str, timestamp, *, acceptance_gps: bool = False) -> DataFrame:
        value = F.col(column)
        reason = (F.when(value.isNull() | (F.trim(value) == ""), "missing_timestamp")
                  .when(timestamp.isNull(), "invalid_timestamp"))
        if acceptance_gps:
            reason = reason.when(gps_at > accepted_at, "gps_after_acceptance")
        return (raw.select("order_id", F.lit(event_type).alias("event_type"), F.lit(column).alias("source_column"),
                           value.alias("source_value"), reason.alias("reason")).where("reason IS NOT NULL"))

    return (issues("accept_time", "ACCEPTED", accepted_at)
            .unionByName(issues("delivery_time", "DELIVERED", parse_timestamp("delivery_time")))
            .unionByName(issues("accept_gps_time", "ACCEPTED", gps_at, acceptance_gps=True)))


def order_state(events: DataFrame) -> DataFrame:
    accepted = events.where("event_type = 'ACCEPTED'").select(
        "order_id", F.col("event_ts").alias("accept_ts"), *ACCEPT_FIELDS,
    )
    delivered = events.where("event_type = 'DELIVERED'").select("order_id", F.col("event_ts").alias("delivery_ts"))
    state = accepted.join(delivered, "order_id", "full")
    duration = (F.col("delivery_ts").cast("long") - F.col("accept_ts").cast("long")) / 60
    return (state.withColumn("delivery_minutes", duration)
            .withColumn("label_valid", F.coalesce(duration > 0, F.lit(False)))
            .withColumn("status", F.when(F.col("accept_ts").isNull(), "DELIVERY_ONLY")
                        .when(F.col("delivery_ts").isNull(), "OPEN")
                        .when(duration < 0, "INVALID_TIMELINE").otherwise("DELIVERED")))


def delta_location(root: Path | str, table: str) -> Path | str:
    return root / table if isinstance(root, Path) else f"{root.rstrip('/')}/{table}"


def _delta_uri(path: Path | str) -> str:
    return path.resolve().as_uri() if isinstance(path, Path) else path


def read_delta(spark: SparkSession, path: Path | str) -> DataFrame:
    return spark.read.format("delta").load(_delta_uri(path))


def ensure_table(rows: DataFrame, path: Path | str, *, append_only: bool = False) -> None:
    spark = rows.sparkSession
    uri = _delta_uri(path)
    if isinstance(path, Path):
        commits = any((path / "_delta_log").glob("*.json"))
    else:
        pattern = spark._jvm.org.apache.hadoop.fs.Path(f"{uri}/_delta_log/*.json")
        filesystem = pattern.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
        commits = bool(filesystem.globStatus(pattern))
    if not commits:
        writer = rows.limit(0).write.format("delta").mode("append")
        if append_only:
            writer = writer.option("delta.appendOnly", "true")
        writer.save(uri)


def merge_rows(rows: DataFrame, path: Path | str, key: str, *, update: bool = False) -> None:
    source = f"replay_{uuid4().hex}"
    rows.createOrReplaceTempView(source)
    spark = rows.sparkSession
    matched = ""
    if update:
        same = " AND ".join(f"t.{name} <=> s.{name}" for name in rows.columns if name != key)
        matched = f"WHEN MATCHED AND NOT ({same}) THEN UPDATE SET *"
    target = _delta_uri(path).replace("`", "``")
    try:
        spark.sql(f"""
            MERGE INTO delta.`{target}` t
            USING {source} s ON t.{key} = s.{key}
            {matched}
            WHEN NOT MATCHED THEN INSERT *
        """).collect()
    finally:
        spark.catalog.dropTempView(source)


def merge_event_batch(batch: DataFrame, delta_root: Path | str) -> None:
    """Insert immutable observed events and rebuild the affected keys from Bronze."""
    events = batch.dropDuplicates()
    if events.isEmpty():
        return
    spark = events.sparkSession
    bronze = delta_location(delta_root, BRONZE_EVENTS)
    silver = delta_location(delta_root, SILVER_ORDERS)
    ensure_table(events, bronze)
    seen = read_delta(spark, bronze).select(*events.columns).join(events.select("event_id").distinct(), "event_id")
    payloads = events.unionByName(seen).dropDuplicates()
    if payloads.groupBy("event_id").count().where("count > 1").limit(1).count():
        raise ValueError("Conflicting payload for a replay event_id")
    merge_rows(events, bronze, "event_id")
    changed = read_delta(spark, bronze).join(events.select("order_id").distinct(), "order_id")
    updates = order_state(changed)
    ensure_table(updates, silver)
    merge_rows(updates, silver, "order_id", update=True)


def _time_literal(value: datetime):
    return F.lit(value.isoformat(sep=" ")).cast("timestamp")


def _first_event_time(events: DataFrame) -> datetime | None:
    first = events.select(F.date_format(F.min("event_ts"), "yyyy-MM-dd HH:mm:ss")).first()[0]
    return local_timestamp(first) if first is not None else None


def _verify_table(expected: DataFrame, actual: DataFrame, name: str) -> int:
    actual = actual.select(*expected.columns)
    if expected.exceptAll(actual).unionByName(actual.exceptAll(expected)).limit(1).count():
        raise ValueError(f"{name} differs from a full replay at this cutoff")
    return actual.count()


def _minio_storage(spark: SparkSession, prefix: str | None, state: dict | None) -> dict:
    """Bind a durable local checkpoint to one unique S3A namespace."""
    if prefix is not None:
        prefix = prefix.rstrip("/")
        if not re.fullmatch(r"s3a://[a-zA-Z0-9._-]+(?:/[a-zA-Z0-9._-]+)*", prefix):
            raise ValueError("Use an S3A bucket and a simple prefix for MinIO")
        if any(part in (".", "..") for part in prefix.split("/")[2:]):
            raise ValueError("MinIO prefix cannot contain dot path components")
    saved = state.get("delta_root") if state else None
    if prefix is None and saved is None:
        return {}
    endpoint = spark.conf.get("spark.hadoop.fs.s3a.endpoint", "").rstrip("/")
    if not endpoint:
        raise ValueError("Configure the Spark S3A endpoint for MinIO replay")
    if state is not None:
        if saved is None or (prefix is not None and saved.rsplit("/", 1)[0] != prefix):
            raise ValueError("Replay storage changed. Use a new checkpoint directory.")
        if state.get("minio_endpoint") != endpoint:
            raise ValueError("MinIO endpoint changed. Use the endpoint recorded in the checkpoint.")
        return {"delta_root": saved, "minio_endpoint": endpoint}
    return {"delta_root": f"{prefix}/replay-{uuid4().hex}", "minio_endpoint": endpoint}


def run_replay(
    spark: SparkSession, source: Path, warehouse: Path, until: datetime, *, batch_hours: int = 24, verify: bool = False,
    minio_prefix: str | None = None,
) -> dict:
    """Advance the exclusive replay cutoff, recovering an interrupted batch first."""
    if until.tzinfo is not None or until.microsecond or batch_hours < 1:
        raise ValueError("Use local seconds and a positive batch size")
    if spark.conf.get("spark.sql.session.timeZone") != TIMEZONE:
        raise ValueError(f"Replay requires the {TIMEZONE} Spark session timezone")
    if str(warehouse).startswith(("s3a:", "s3:", "s3n:")):
        raise ValueError("Use a local checkpoint directory and specify MinIO separately")
    source = source.resolve(strict=True)
    warehouse = warehouse.resolve()
    warehouse.mkdir(parents=True, exist_ok=True)
    state_path = warehouse / REPLAY_STATE
    with replay_lock(warehouse):
        with source.open("rb") as binary:
            checksum = file_digest(binary, "sha256").hexdigest()
        source_info = {"source_sha256": checksum, "year": os.getenv("DATA_YEAR", "2022"), "timezone": TIMEZONE}
        state = json.loads(state_path.read_text(encoding="utf-8")) if state_path.exists() else None
        if state is not None and any(state.get(key) != value for key, value in source_info.items()):
            raise ValueError("Replay source or timestamp contract changed. Use a new warehouse.")
        storage = _minio_storage(spark, minio_prefix, state)
        delta_root = storage.get("delta_root", warehouse)
        if state is None and any((warehouse / name).exists() for name in (BRONZE_EVENTS, SILVER_ORDERS)):
            raise ValueError("Replay tables already exist without a checkpoint")
        raw = None
        if state is not None:
            cursor = local_timestamp(state["cursor"])
            pending = local_timestamp(state["pending_until"]) if state["pending_until"] else None
            if pending is not None and pending <= cursor:
                raise ValueError("Replay checkpoint has an invalid pending cutoff")
            if until < (pending or cursor):
                raise ValueError("Replay cutoff cannot move backwards. Use a new warehouse.")
            missing = [name for name in (BRONZE_EVENTS, SILVER_ORDERS)
                       if not DeltaTable.isDeltaTable(spark, _delta_uri(delta_location(delta_root, name)))]
            if missing:
                # Only the first pending batch still starts at the first event in the source.
                if pending is not None:
                    raw = read_bronze_csv(spark, source.as_uri())
                if pending is None or cursor != _first_event_time(build_events(raw)):
                    raise ValueError(
                        f"Replay checkpoint has committed data but Delta tables are missing or invalid: "
                        f"{', '.join(missing)} under {delta_root}. Restore the tables or replay into a new warehouse."
                    )
            if until == cursor and not verify:
                return {**state, "batches": 0}

        if raw is None:
            raw = read_bronze_csv(spark, source.as_uri())
        require_unique_orders(raw)
        issues_path = warehouse / TIMESTAMP_ISSUES
        if not issues_path.exists():
            issues = timestamp_issues(raw).orderBy("order_id", "source_column").collect()
            write_json_atomic(issues_path, {**source_info, "source_path": str(source),
                                           "issues": [row.asDict() for row in issues]})
        events = build_events(raw).persist()
        try:
            first = _first_event_time(events)
            if first is None or until <= first:
                raise ValueError("Cutoff must follow the first observed event")
            if state is None:
                cursor, pending = first, None
                state = {**source_info, **storage, "cursor": cursor.isoformat(), "pending_until": pending}

            batches = 0
            while cursor < until:
                end = pending or min(cursor + timedelta(hours=batch_hours), until)
                state["pending_until"] = end.isoformat()
                write_json_atomic(state_path, state)
                batch = events.where((F.col("event_ts") >= _time_literal(cursor)) & (F.col("event_ts") < _time_literal(end)))
                merge_event_batch(batch, delta_root)
                cursor, pending = end, None
                state.update(cursor=cursor.isoformat(), pending_until=None)
                write_json_atomic(state_path, state)
                batches += 1
                print(f"Replay committed through {state['cursor']} (exclusive)", flush=True)

            result = {**state, "batches": batches}
            if verify:
                expected = events.where(F.col("event_ts") < _time_literal(until))
                actual = read_delta(spark, delta_location(delta_root, SILVER_ORDERS))
                bronze = read_delta(spark, delta_location(delta_root, BRONZE_EVENTS))
                result["events"] = _verify_table(expected, bronze, BRONZE_EVENTS)
                result["orders"] = _verify_table(order_state(expected), actual, SILVER_ORDERS)
                result["status_counts"] = {row.status: row["count"] for row in actual.groupBy("status").count().collect()}
            return result
        finally:
            events.unpersist()


def replay_parser(description: str | None) -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=description)
    parser.add_argument("--source", type=Path, required=True)
    parser.add_argument("--warehouse", type=Path, required=True)
    parser.add_argument("--until", type=local_timestamp, required=True)
    parser.add_argument("--batch-hours", type=int, default=24)
    parser.add_argument("--verify", action="store_true")
    parser.add_argument("--minio-prefix", help="S3A prefix under which this checkpoint gets its own replay namespace")
    return parser


def main() -> None:
    args = replay_parser(__doc__).parse_args()
    spark = create_spark("LaDe V3 incremental replay")
    try:
        result = run_replay(spark, args.source, args.warehouse, args.until, batch_hours=args.batch_hours,
                            verify=args.verify, minio_prefix=args.minio_prefix)
        print(json.dumps(result, indent=2), flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
