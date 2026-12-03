import json
import os
from urllib.request import urlopen

import pytest


@pytest.mark.integration
def test_prefect_replays_to_an_isolated_minio_namespace(write_lade_csv, tmp_path):
    if not (os.environ.get("PREFECT_API_URL") and os.environ.get("MINIO_ENDPOINT")):
        pytest.skip("Set PREFECT_API_URL and MINIO_ENDPOINT for the replay service integration test")
    from lakehouse.common import create_spark
    from lakehouse import replay
    from pipeline.incremental_flow import incremental_replay

    api = os.environ["PREFECT_API_URL"].rstrip("/")
    with urlopen(f"{api}/health", timeout=10) as response:
        assert response.status == 200

    prefix = "s3a://lakehouse/v3-replay-integration"
    source = write_lade_csv(tmp_path / "orders.csv", [{"order_id": "same-key"}])
    warehouse = tmp_path / "prefect"
    until = "2022-06-04T09:01:00"
    result = incremental_replay(str(source), str(warehouse), until, batch_hours=1, verify=True, minio_prefix=prefix)
    with urlopen(f"{api}/flow_runs/{result['prefect_flow_run_id']}", timeout=10) as response:
        assert json.load(response)["state"]["type"] == "COMPLETED"
    assert result["delta_root"].startswith(f"{prefix}/replay-")
    assert (result["events"], result["orders"], result["batches"]) == (2, 1, 2)
    assert result["status_counts"] == {"DELIVERED": 1}
    checkpoint = json.loads((warehouse / replay.REPLAY_STATE).read_text(encoding="utf-8"))
    assert checkpoint["delta_root"] == result["delta_root"] and checkpoint["pending_until"] is None
    assert not (warehouse / replay.BRONZE_EVENTS).exists()

    spark = create_spark("read-back isolated MinIO replay")
    spark.sparkContext.setLogLevel("ERROR")
    try:
        old_root = checkpoint["delta_root"]
        isolated = replay.run_replay(spark, source, tmp_path / "other", replay.local_timestamp("2022-06-04T08:30:00"),
                                     minio_prefix=prefix, verify=True)
        assert isolated["delta_root"] != old_root
        assert isolated["status_counts"] == {"OPEN": 1}
        original = replay.read_delta(spark, replay.delta_location(old_root, replay.SILVER_ORDERS)).first()
        assert original.order_id == "same-key" and original.status == "DELIVERED" and original.delivery_minutes == 60.
        resumed = replay.run_replay(spark, source, warehouse, replay.local_timestamp(until))
        assert resumed["delta_root"] == old_root and resumed["batches"] == 0
    finally:
        spark.stop()
