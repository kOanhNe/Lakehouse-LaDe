"""Verify the frozen Yantai model before and after delivery in a fresh replay."""
import argparse
import json
from pathlib import Path

import numpy as np
import pandas as pd

from dashboard.operations import load_lifecycle
from lakehouse.common import create_spark
from lakehouse.delivery_operations import DELIVERY_EVALUATION, ETA_MINUTES, PREDICTION_LOG
from lakehouse.replay import delta_location, read_delta, write_json_atomic
from pipeline.delivery_operations_flow import delivery_operations


def read_ledgers(replay: dict, warehouse: Path) -> tuple[pd.DataFrame, pd.DataFrame]:
    spark = create_spark("Verify delivery operations ledgers")
    try:
        root = replay.get("delta_root", warehouse)
        predictions = read_delta(spark, delta_location(root, PREDICTION_LOG)).orderBy("order_id").toPandas()
        evaluations = read_delta(spark, delta_location(root, DELIVERY_EVALUATION)).orderBy("order_id").toPandas()
        return predictions, evaluations
    finally:
        spark.stop()


def verify(source: Path, models: Path, output: Path, minio_prefix: str | None) -> dict:
    warehouse = output / "replay"
    if (warehouse / "replay_state.json").exists():
        raise ValueError("Choose a fresh output directory for the two-cutoff verification")
    options = {"batch_hours": 2400, "minio_prefix": minio_prefix, "verify": True}
    inputs = (str(source), str(warehouse), str(models))

    before = delivery_operations(*inputs, "2022-09-13T10:00:00", **options)
    predictions, unevaluated = read_ledgers(before["replay"], warehouse)
    count = before["dispatch"]["eligible_orders"]
    assert count > 0 and len(predictions) == predictions.order_id.nunique() == count and unevaluated.empty
    assert predictions.issued_at.eq(pd.Timestamp(before["dispatch"]["as_of"])).all()
    order_id = str(before["dispatch"]["rows"][0]["order_id"])
    status, opened = load_lifecycle(warehouse, order_id)
    assert status == "READY" and opened["status"] == "OPEN" and not opened["delivery_ts"]
    write_json_atomic(output / "demo_before.json", before)

    after = delivery_operations(*inputs, "2022-11-05T22:31:01", **options)
    retained, scored = read_ledgers(after["replay"], warehouse)
    pd.testing.assert_frame_equal(predictions, retained)
    assert len(scored) == scored.order_id.nunique() == count
    paired = scored.merge(retained, on="order_id", validate="one_to_one")
    assert (paired.delivery_ts >= paired.issued_at).all() and (paired.evaluated_at > paired.delivery_ts).all()
    np.testing.assert_allclose(paired.absolute_error_minutes, (paired.actual_minutes - paired.p50_minutes).abs())
    status, delivered = load_lifecycle(warehouse, order_id)
    assert status == "READY" and delivered["status"] == "DELIVERED" and delivered["evaluated_at"]

    # Compare every original forecast with the frozen Phase 1 run by order and query time.
    reference = pd.read_csv(models / "predictions.csv", dtype={"order_id": str}, parse_dates=["query_ts"])
    checked = retained.merge(reference, on=["order_id", "query_ts"], validate="one_to_one", suffixes=("", "_frozen"))
    assert len(checked) == count
    np.testing.assert_allclose(checked[list(ETA_MINUTES)], checked[[f"{name}_frozen" for name in ETA_MINUTES]],
                               rtol=0, atol=1e-9)
    write_json_atomic(output / "demo_after.json", after)
    retained.to_csv(output / "prediction_log.csv", index=False)
    scored.to_csv(output / "delivery_evaluation.csv", index=False)
    pd.DataFrame([opened, delivered]).assign(as_of=[before["dispatch"]["as_of"], after["dispatch"]["as_of"]]).to_csv(
        output / "example_lifecycle.csv", index=False,
    )
    summary = {
        "scope": "historical_replay", "order_id": order_id, "matched_frozen_predictions": len(checked),
        "before_flow_run_id": before["prefect_flow_run_id"], "after_flow_run_id": after["prefect_flow_run_id"],
        "before_cutoff": before["dispatch"]["as_of"], "after_cutoff": after["dispatch"]["as_of"],
        "source_sha256": after["dispatch"]["source_sha256"], "model_sha256": after["dispatch"]["model_sha256"],
        "delta_root": after["dispatch"]["delta_root"], "before": before["dispatch"]["evaluation"],
        "after": after["dispatch"]["evaluation"],
    }
    write_json_atomic(output / "demo_verification.json", summary)
    return summary


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, default=Path("data/delivery_yt.csv"))
    parser.add_argument("--models", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--minio-prefix")
    args = parser.parse_args()
    print(json.dumps(verify(args.source, args.models, args.output, args.minio_prefix), indent=2))
