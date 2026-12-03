from hashlib import sha256
import json
import os
from urllib.request import urlopen

import pandas as pd
import pytest

from dashboard.operations import load_dispatch, load_lifecycle
from eta.dataset import read_lade_csv
from lakehouse.dispatch import rank_open_orders


class DemoModel:
    available_from = pd.Timestamp("2022-06-04 08:00")
    close_zero_duration = True

    def predict(self, features, *, deadline_minutes):
        assert "delivery_ts" not in features
        return pd.DataFrame({"p10_minutes": 65.0, "p50_minutes": 120.0, "p90_minutes": 215.0,
                             "lower_80_minutes": 60.0, "upper_80_minutes": 220.0,
                             "promise_p90_minutes": 240.0, "late_risk": 240 > deadline_minutes},
                            index=range(len(features)))


def test_dispatch_uses_visible_orders_and_common_budget(tmp_path, write_lade_csv):
    rows = [
        {"order_id": f"order-{i}", "accept_time": "06-04 08:30:00", "delivery_time": "06-04 10:00:00"}
        for i in range(6)
    ]
    rows.extend([
        {"order_id": "before-model", "accept_time": "06-04 07:30:00", "delivery_time": "06-04 12:00:00"},
        {"order_id": "deadline-now", "accept_time": "06-04 07:00:00", "delivery_time": "06-04 12:00:00"},
        {"order_id": "closed", "accept_time": "06-04 08:10:00", "delivery_time": "06-04 09:50:00"},
        {"order_id": "future", "accept_time": "06-04 10:00:00", "delivery_time": "06-04 11:00:00"},
    ])
    orders = read_lade_csv(write_lade_csv(tmp_path / "orders.csv", rows))
    cutoff = pd.Timestamp("2022-06-04 10:00")
    decision = rank_open_orders(orders, DemoModel(), cutoff, deadline_minutes=180, capacity=4)
    assert (decision["open_orders"], decision["overdue_orders"], decision["unscored_orders"]) == (8, 1, 1)
    assert (decision["eligible_orders"], decision["above_deadline_p90"], decision["selected_orders"]) == (6, 6, 2)
    assert [row["order_id"] for row in decision["rows"]] == ["order-0", "order-1"]
    assert decision["rows"][0]["minutes_to_deadline"] == 90
    assert "delivery_ts" not in decision["rows"][0]
    visible = orders.loc[orders.accept_ts.lt(cutoff)].copy()
    visible.loc[visible.delivery_ts.ge(cutoff), "delivery_ts"] = pd.NaT
    assert decision == rank_open_orders(visible, DemoModel(), cutoff, deadline_minutes=180, capacity=4)
    capped = rank_open_orders(visible, DemoModel(), cutoff, deadline_minutes=180, capacity=1)
    assert capped["selected_orders"] == 1
    with pytest.raises(ValueError, match="available"):
        rank_open_orders(orders, DemoModel(), cutoff.normalize(), deadline_minutes=180, capacity=1)


def test_dashboard_hides_stale_and_unfinished_dispatch(tmp_path):
    path = tmp_path / "replay_state.json"
    state = {"cursor": "2022-06-04T10:00:00", "source_sha256": "source", "timezone": "Asia/Shanghai",
             "pending_until": None}
    snapshot = {"as_of": state["cursor"], "source_sha256": state["source_sha256"], "timezone": state["timezone"],
                "scope": "historical_replay", "rows": [], "selected_orders": 0}
    path.write_text(json.dumps(state), encoding="utf-8")
    assert load_dispatch(tmp_path) == ("EMPTY", None)
    (tmp_path / "dispatch_snapshot.json").write_text(json.dumps(snapshot), encoding="utf-8")
    assert load_dispatch(tmp_path) == ("READY", snapshot)
    path.write_text(json.dumps(dict(state, pending_until="2022-06-04T11:00:00")), encoding="utf-8")
    assert load_dispatch(tmp_path) == ("RUNNING", None)
    path.write_text(json.dumps(dict(state, cursor="2022-06-04T11:00:00")), encoding="utf-8")
    assert load_dispatch(tmp_path) == ("STALE", None)


def test_lifecycle_checks_generation_and_uses_exact_order_id(tmp_path):
    state = {"cursor": "2022-06-04T10:00:00", "pending_until": None, "source_sha256": "source",
             "delta_root": "s3a://lakehouse/replay", "timezone": "Asia/Shanghai"}
    state_path = tmp_path / "replay_state.json"
    state_path.write_text(json.dumps(state), encoding="utf-8")
    data = b"order_id,status,delivery_ts\n001,OPEN,\n1,DELIVERED,2022-06-04T09:00:00\n"
    lifecycle_path = tmp_path / "order_lifecycle.csv"
    lifecycle_path.write_bytes(data)
    snapshot = {**state, "as_of": state["cursor"], "scope": "historical_replay", "rows": [],
                "selected_orders": 0, "lifecycle_sha256": sha256(data).hexdigest()}
    (tmp_path / "dispatch_snapshot.json").write_text(json.dumps(snapshot), encoding="utf-8")
    assert load_lifecycle(tmp_path, "001") == ("READY", {"order_id": "001", "status": "OPEN", "delivery_ts": ""})
    assert load_lifecycle(tmp_path, "missing") == ("NOT_FOUND", None)
    lifecycle_path.write_bytes(data.replace(b"OPEN", b"DELIVERED"))
    assert load_lifecycle(tmp_path, "001") == ("STALE", None)
    state["delta_root"] += "-other"
    state_path.write_text(json.dumps(state), encoding="utf-8")
    assert load_dispatch(tmp_path) == ("STALE", None)


@pytest.mark.integration
def test_prefect_minio_recovers_prediction_log_and_evaluates_visible_deliveries(tmp_path, write_lade_csv, monkeypatch):
    if not (os.environ.get("PREFECT_API_URL") and os.environ.get("MINIO_ENDPOINT")):
        pytest.skip("Set PREFECT_API_URL and MINIO_ENDPOINT for the delivery operations integration test")
    from lakehouse import delivery_operations as ledger, dispatch
    from lakehouse.common import create_spark
    from lakehouse.replay import delta_location, read_delta
    from pipeline.delivery_operations_flow import delivery_operations

    class TrackedModel(DemoModel):
        calls = []

        def predict(self, features, *, deadline_minutes):
            self.calls.append(set(features.index))
            return super().predict(features, deadline_minutes=deadline_minutes)

    source = write_lade_csv(tmp_path / "orders.csv", [
        {"order_id": "at-cutoff"},
        {"order_id": "open", "delivery_time": "06-04 10:00:00"},
        {"order_id": "unlabeled", "delivery_time": ""},
        {"order_id": "closed", "delivery_time": "06-04 08:45:00"},
        {"order_id": "zero", "delivery_time": "06-04 08:00:00"},
        {"order_id": "accepted-at-cutoff", "accept_time": "06-04 09:00:00", "delivery_time": "06-04 09:30:00"},
    ])
    warehouse = tmp_path / "replay"
    models = tmp_path / "models"
    models.mkdir()
    (models / "eta_model.json").write_text("fixture", encoding="utf-8")
    (models / "summary.json").write_text(json.dumps({
        "scope": "historical_development", "source_sha256": sha256(source.read_bytes()).hexdigest(),
        "seed": 42, "score_start": DemoModel.available_from.isoformat(),
    }), encoding="utf-8")
    model = TrackedModel()
    model.seed = 42
    monkeypatch.setattr(dispatch.AcceptEtaIntervalModel, "load", lambda _: model)

    args = (str(source), str(warehouse), str(models))
    options = {"minio_prefix": "s3a://lakehouse/v3-operations-integration", "batch_hours": 3, "capacity": 0}
    cutoff = "2022-06-04T09:00:00"

    def fail_evaluation(*args, **kwargs):
        raise RuntimeError("injected failure after prediction log")

    with monkeypatch.context() as fault:
        fault.setattr(ledger, "evaluate_deliveries", fail_evaluation)
        with pytest.raises(RuntimeError, match="injected failure after prediction log"):
            delivery_operations(*args, cutoff, **options)
    assert load_dispatch(warehouse) == ("EMPTY", None)

    first = delivery_operations(*args, cutoff, **options)
    assert first["replay"]["batches"] == 0 and first["dispatch"]["selected_orders"] == 0
    assert first["dispatch"]["evaluation"]["logged"] == first["dispatch"]["evaluation"]["pending_delivery"] == 3
    assert first["dispatch"]["evaluation"]["evaluated"] == 0
    status, before = load_lifecycle(warehouse, "at-cutoff")
    assert status == "READY" and before["status"] == "OPEN" and before["delivery_ts"] == ""
    assert before["issued_at"] == cutoff and not before["evaluated_at"]

    later = "2022-06-04T10:30:00"

    def fail_publication(*args, **kwargs):
        raise RuntimeError("injected failure after delivery evaluation")

    with monkeypatch.context() as fault:
        fault.setattr(ledger, "export_lifecycle", fail_publication)
        with pytest.raises(RuntimeError, match="injected failure after delivery evaluation"):
            delivery_operations(*args, later, **options)
    assert load_dispatch(warehouse) == ("STALE", None)

    after = delivery_operations(*args, later, **options)
    assert after["replay"]["batches"] == 0
    assert model.calls == [{"at-cutoff", "open", "unlabeled"}]
    assert after["dispatch"]["evaluation"] == {
        "logged": 3, "evaluated": 2, "pending_delivery": 1, "closed_without_evaluation": 0,
        "mae_minutes": 30.0, "coverage_80": 1.0, "met_p90": 1.0,
    }
    status, delivered = load_lifecycle(warehouse, "at-cutoff")
    assert status == "READY" and delivered["status"] == "DELIVERED"
    assert delivered["delivery_ts"] == delivered["issued_at"] == cutoff
    assert delivered["p50_minutes"] == before["p50_minutes"]
    assert delivered["evaluated_at"] == "2022-06-04T10:30:00"
    assert load_lifecycle(warehouse, "accepted-at-cutoff")[1]["issued_at"] == ""

    api = os.environ["PREFECT_API_URL"].rstrip("/")
    with urlopen(f"{api}/flow_runs/{after['prefect_flow_run_id']}", timeout=10) as response:
        assert json.load(response)["state"]["type"] == "COMPLETED"
    spark = create_spark("Verify append-only Delta ledgers")
    try:
        root = after["replay"]["delta_root"]
        for table, expected in ((ledger.PREDICTION_LOG, 3), (ledger.DELIVERY_EVALUATION, 2)):
            path = delta_location(root, table)
            assert read_delta(spark, path).count() == expected
            detail = spark.sql(f"DESCRIBE DETAIL delta.`{path}`").first()
            assert detail.properties["delta.appendOnly"] == "true"
            with pytest.raises(Exception, match="(?i)append.only"):
                spark.sql(f"DELETE FROM delta.`{path}` WHERE order_id = 'at-cutoff'").collect()
    finally:
        spark.stop()
