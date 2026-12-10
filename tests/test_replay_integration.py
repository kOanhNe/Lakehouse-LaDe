import json
import os
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest


@pytest.fixture(scope="module")
def delta_spark():
    pytest.importorskip("pyspark", reason="Replay tests require Spark with Delta jars")
    from lakehouse.common import create_spark

    spark = create_spark("v3-replay-integration")
    spark.sparkContext.setLogLevel("ERROR")
    try:
        yield spark
    finally:
        spark.stop()


@pytest.mark.integration
def test_replay_recovers_after_bronze_commit(delta_spark, write_lade_csv, tmp_path, monkeypatch):
    from lakehouse import replay

    source = write_lade_csv(tmp_path / "orders.csv", [
        {"order_id": "across", "accept_gps_time": "06-04 08:05:00"},
        {"order_id": "zero", "delivery_time": "06-04 08:00:00"},
        {"order_id": "reversed", "accept_time": "06-04 08:40:00", "delivery_time": "06-04 08:20:00"},
        {"order_id": "bad-times", "accept_time": "06-31 08:30:00", "delivery_time": ""},
    ])
    warehouse = tmp_path / "v3"
    initial = replay.local_timestamp("2022-06-04 08:40:00")
    final = replay.local_timestamp("2022-06-04 09:01:00")
    real_replace = Path.replace
    attempts = 0

    def transient_sharing_error(path, target):
        nonlocal attempts
        if target.name == replay.REPLAY_STATE:
            attempts += 1
            if attempts == 1:
                raise PermissionError("temporary checkpoint sharing error")
        return real_replace(path, target)

    with monkeypatch.context() as patch:
        patch.setattr(Path, "replace", transient_sharing_error)
        first = replay.run_replay(delta_spark, source, warehouse, initial, verify=True)
    assert attempts == 3
    assert (first["events"], first["orders"], first["batches"]) == (4, 3, 1)
    bronze = replay.read_delta(delta_spark, warehouse / replay.BRONZE_EVENTS)
    assert bronze.where("event_id = 'across/ACCEPTED'").first().accept_gps_ts is None
    assert not {"delivery_ts", "delivery_minutes", "ingestion_ts"} & set(bronze.columns)
    assert bronze.where("event_ts >= timestamp'2022-06-04 08:40:00'").isEmpty()
    issues = json.loads((warehouse / replay.TIMESTAMP_ISSUES).read_text(encoding="utf-8"))
    assert issues["source_sha256"] == first["source_sha256"]
    assert {(row["order_id"], row["source_column"], row["reason"]) for row in issues["issues"]} == {
        ("across", "accept_gps_time", "gps_after_acceptance"),
        ("bad-times", "accept_time", "invalid_timestamp"),
        ("bad-times", "delivery_time", "missing_timestamp"),
    }
    states = {row.order_id: row for row in replay.read_delta(delta_spark, warehouse / replay.SILVER_ORDERS).collect()}
    assert states["across"].status == "OPEN" and states["across"].delivery_ts is None
    assert states["zero"].status == "DELIVERED" and not states["zero"].label_valid
    assert states["reversed"].status == "DELIVERY_ONLY"

    merge = replay.merge_rows

    def fail_silver(rows, path, key, **kwargs):
        if key == "order_id":
            raise RuntimeError("injected after Bronze Delta commit")
        return merge(rows, path, key, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(replay, "merge_rows", fail_silver)
        with pytest.raises(RuntimeError, match="after Bronze"):
            replay.run_replay(delta_spark, source, warehouse, final)
    state = json.loads((warehouse / replay.REPLAY_STATE).read_text(encoding="utf-8"))
    assert state["cursor"] == initial.isoformat() and state["pending_until"] == final.isoformat()
    assert replay.read_delta(delta_spark, warehouse / replay.BRONZE_EVENTS).count() == 6
    assert replay.read_delta(delta_spark, warehouse / replay.SILVER_ORDERS).where(
        "order_id = 'across'"
    ).first().status == "OPEN"

    def fail_after_silver(rows, path, key, **kwargs):
        merge(rows, path, key, **kwargs)
        if key == "order_id":
            raise RuntimeError("injected after Silver Delta commit")

    with monkeypatch.context() as patch:
        patch.setattr(replay, "merge_rows", fail_after_silver)
        with pytest.raises(RuntimeError, match="after Silver"):
            replay.run_replay(delta_spark, source, warehouse, final)
    assert json.loads((warehouse / replay.REPLAY_STATE).read_text(encoding="utf-8")) == state
    assert replay.read_delta(delta_spark, warehouse / replay.SILVER_ORDERS).where(
        "order_id = 'across'"
    ).first().status == "DELIVERED"

    replace = replay.write_json_atomic

    def fail_before_checkpoint(path, payload):
        if path.name == replay.REPLAY_STATE and payload["pending_until"] is None:
            raise RuntimeError("injected before final checkpoint")
        return replace(path, payload)

    with monkeypatch.context() as patch:
        patch.setattr(replay, "write_json_atomic", fail_before_checkpoint)
        with pytest.raises(RuntimeError, match="before final checkpoint"):
            replay.run_replay(delta_spark, source, warehouse, final)
    assert json.loads((warehouse / replay.REPLAY_STATE).read_text(encoding="utf-8")) == state

    resumed = replay.run_replay(delta_spark, source, warehouse, final, verify=True)
    assert (resumed["events"], resumed["orders"], resumed["batches"]) == (6, 3, 1)
    assert resumed["pending_until"] is None
    states = {row.order_id: row for row in replay.read_delta(delta_spark, warehouse / replay.SILVER_ORDERS).collect()}
    assert states["across"].status == "DELIVERED" and states["across"].delivery_minutes == 60
    assert states["across"].label_valid
    assert states["reversed"].status == "INVALID_TIMELINE"
    rerun = replay.run_replay(delta_spark, source, warehouse, final)
    assert rerun["batches"] == 0
    with pytest.raises(ValueError, match="backwards"):
        replay.run_replay(delta_spark, source, warehouse, initial)


@pytest.mark.integration
def test_late_acceptance_updates_delivery_only_without_changing_immutable_events(delta_spark, write_lade_csv, tmp_path):
    from pyspark.sql import functions as F
    from lakehouse import replay
    from lakehouse.etl import read_bronze_csv

    source = write_lade_csv(tmp_path / "late.csv", [{
        "order_id": "late", "accept_time": "06-03 23:50:00", "delivery_time": "06-04 01:10:00",
        "accept_gps_time": "06-03 23:45:00", "ds": "1201",
    }])
    raw = read_bronze_csv(delta_spark, source.as_uri())
    events = replay.build_events(raw)
    accepted = events.where("event_type = 'ACCEPTED'")
    delivered = events.where("event_type = 'DELIVERED'")
    warehouse = tmp_path / "late-events"
    warehouse.mkdir()
    bronze, silver = (warehouse / name for name in (replay.BRONZE_EVENTS, replay.SILVER_ORDERS))

    replay.merge_event_batch(delivered, warehouse)
    delivery_only = replay.read_delta(delta_spark, silver).first()
    assert delivery_only.status == "DELIVERY_ONLY" and delivery_only.accept_ts is None
    assert delivered.first().courier_id is None
    acceptance_epoch = accepted.select(F.col("event_ts").cast("long")).first()[0]
    expected_epoch = int(datetime(2022, 6, 3, 23, 50, tzinfo=ZoneInfo("Asia/Shanghai")).timestamp())
    assert acceptance_epoch == expected_epoch
    replay.merge_event_batch(accepted.unionByName(accepted), warehouse)
    resolved = replay.read_delta(delta_spark, silver).first()
    assert resolved.status == "DELIVERED" and resolved.label_valid and resolved.delivery_minutes == 80
    assert resolved.delivery_ts == delivery_only.delivery_ts

    replay.merge_event_batch(accepted, warehouse)
    with pytest.raises(ValueError, match="Conflicting payload"):
        replay.merge_event_batch(accepted.withColumn("region_id", F.lit(999).cast("long")), warehouse)
    observed = replay.read_delta(delta_spark, bronze)
    assert {item.event_id for item in observed.collect()} == {"late/ACCEPTED", "late/DELIVERED"}
    assert observed.count() == 2 and replay.read_delta(delta_spark, silver).first() == resolved


@pytest.mark.integration
@pytest.mark.parametrize(("interruption", "expected_tables"), [
    ("before_tables", (False, False)),
    ("after_bronze", (True, False)),
    ("before_checkpoint_commit", (True, True)),
])
def test_first_batch_recovers_with_incomplete_tables(delta_spark, write_lade_csv, tmp_path, monkeypatch,
                                                     interruption, expected_tables):
    from lakehouse import replay

    source = write_lade_csv(tmp_path / "orders.csv", [{"order_id": "first"}])
    warehouse = tmp_path / "replay"
    state_path = warehouse / replay.REPLAY_STATE
    final = replay.local_timestamp("2022-06-04T09:01:00")
    merge_rows = replay.merge_rows
    write_checkpoint = replay.write_json_atomic

    def interrupt(*_args, **_kwargs):
        raise RuntimeError("injected first-batch interruption")

    def interrupt_after_bronze(rows, path, key, **kwargs):
        merge_rows(rows, path, key, **kwargs)
        if key == "event_id":
            interrupt()

    def interrupt_checkpoint(path, payload):
        if path == state_path and payload["pending_until"] is None:
            interrupt()
        write_checkpoint(path, payload)

    with monkeypatch.context() as patch:
        if interruption == "before_tables":
            patch.setattr(replay, "merge_event_batch", interrupt)
        elif interruption == "after_bronze":
            patch.setattr(replay, "merge_rows", interrupt_after_bronze)
        else:
            patch.setattr(replay, "write_json_atomic", interrupt_checkpoint)
        with pytest.raises(RuntimeError, match="first-batch interruption"):
            replay.run_replay(delta_spark, source, warehouse, final)

    pending = json.loads(state_path.read_bytes())
    assert pending["cursor"] == "2022-06-04T08:00:00" and pending["pending_until"] == final.isoformat()
    assert tuple((warehouse / name).exists() for name in (replay.BRONZE_EVENTS, replay.SILVER_ORDERS)) == expected_tables
    resumed = replay.run_replay(delta_spark, source, warehouse, final, verify=True)
    assert (resumed["events"], resumed["orders"], resumed["batches"]) == (2, 1, 1)
    assert resumed["pending_until"] is None
    checkpoint = state_path.read_bytes()
    assert replay.run_replay(delta_spark, source, warehouse, final)["batches"] == 0
    assert state_path.read_bytes() == checkpoint


@pytest.mark.integration
@pytest.mark.parametrize("minio_prefix", [None, "s3a://lakehouse/replay-table-loss-tests"], ids=["local", "minio"])
def test_replay_rejects_missing_committed_tables(delta_spark, write_lade_csv, tmp_path, monkeypatch, minio_prefix):
    if minio_prefix and not os.environ.get("MINIO_ENDPOINT"):
        pytest.skip("Set MINIO_ENDPOINT for the MinIO checkpoint recovery test")
    from lakehouse import replay

    source = write_lade_csv(tmp_path / "orders.csv", [
        {"order_id": "old"},
        {"order_id": "new", "accept_time": "06-04 10:00:00", "delivery_time": "06-04 10:30:00"},
    ])
    warehouse = tmp_path / "replay"
    state_path = warehouse / replay.REPLAY_STATE
    first = replay.local_timestamp("2022-06-04T09:30:00")
    final = replay.local_timestamp("2022-06-04T11:00:00")
    spark = delta_spark
    committed = replay.run_replay(spark, source, warehouse, first, minio_prefix=minio_prefix, verify=True)
    assert (committed["events"], committed["orders"]) == (2, 1)
    checkpoint = state_path.read_bytes()
    delta_root = committed.get("delta_root", warehouse)
    if minio_prefix:
        assert delta_root.startswith(f"{minio_prefix}/replay-")

    bronze, silver = replay.BRONZE_EVENTS, replay.SILVER_ORDERS
    hadoop_path = spark._jvm.org.apache.hadoop.fs.Path
    tables = {name: hadoop_path(replay._delta_uri(replay.delta_location(delta_root, name))) for name in (bronze, silver)}
    fs = tables[bronze].getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    for names in ((bronze,), (silver,), (bronze, silver)):
        moved = [(tables[name], hadoop_path(tables[name].getParent(), f"{name}-hidden")) for name in names]
        for original, backup in moved:
            assert fs.rename(original, backup)
        for cutoff in (first, final):
            with pytest.raises(ValueError, match="Delta tables are missing or invalid") as error:
                replay.run_replay(spark, source, warehouse, cutoff)
            assert all(name in str(error.value) for name in names)
            assert state_path.read_bytes() == checkpoint
            assert all(not fs.exists(path) for path, _backup in moved)
        for original, backup in moved:
            assert fs.rename(backup, original)

    def interrupt(*_args, **_kwargs):
        raise RuntimeError("injected later-batch interruption")

    with monkeypatch.context() as patch:
        patch.setattr(replay, "merge_event_batch", interrupt)
        with pytest.raises(RuntimeError, match="later-batch interruption"):
            replay.run_replay(spark, source, warehouse, final)
    checkpoint = state_path.read_bytes()
    pending = json.loads(checkpoint)
    assert pending["cursor"] == first.isoformat() and pending["pending_until"] == final.isoformat()

    # Simulate a directory with files and no Delta log during a later pending batch.
    log = hadoop_path(tables[silver], "_delta_log")
    moved_log = hadoop_path(tables[silver], "_hidden_delta_log")
    assert fs.rename(log, moved_log)
    with pytest.raises(ValueError, match=f"Delta tables are missing or invalid: {silver}"):
        replay.run_replay(spark, source, warehouse, final)
    assert state_path.read_bytes() == checkpoint
    assert not fs.exists(log)
    assert fs.rename(moved_log, log)

    resumed = replay.run_replay(spark, source, warehouse, final, verify=True)
    assert (resumed["events"], resumed["orders"], resumed["batches"]) == (4, 2, 1)
    checkpoint = state_path.read_bytes()
    assert replay.run_replay(spark, source, warehouse, final)["batches"] == 0
    assert state_path.read_bytes() == checkpoint
