"""Advance V3 replay and publish delivery operations through Prefect."""
import json
from pathlib import Path

from prefect import flow, task
from prefect.runtime import flow_run

from lakehouse.common import create_spark
from lakehouse.dispatch import publish_dispatch
from lakehouse.replay import replay_parser
from pipeline.incremental_flow import replay_batch_windows


@task(name="Log ETA, evaluate deliveries and publish dispatch")
def publish_delivery_operations(
    warehouse: str, models: str, cutoff: str, deadline_minutes: float, capacity: int,
) -> dict:
    spark = create_spark("LaDe V3 delivery operations")
    try:
        return publish_dispatch(spark, Path(warehouse), Path(models), deadline_minutes=deadline_minutes,
                                capacity=capacity, expected_cutoff=cutoff)
    finally:
        spark.stop()


@flow(name="delivery-operations-replay", log_prints=True)
def delivery_operations(
    source: str, warehouse: str, models: str, until: str, *, batch_hours: int = 24, verify: bool = False,
    minio_prefix: str | None = None, deadline_minutes: float = 360.0, capacity: int = 20,
) -> dict:
    replay = replay_batch_windows(source, warehouse, until, batch_hours, verify, minio_prefix)
    dispatch = publish_delivery_operations(warehouse, models, replay["cursor"], deadline_minutes, capacity)
    return {"prefect_flow_run_id": str(flow_run.id), "replay": replay, "dispatch": dispatch}


if __name__ == "__main__":
    parser = replay_parser(__doc__)
    parser.add_argument("--models", type=Path, required=True)
    parser.add_argument("--deadline-minutes", type=float, default=360.0)
    parser.add_argument("--capacity", type=int, default=20)
    args = parser.parse_args()
    result = delivery_operations(
        str(args.source), str(args.warehouse), str(args.models), args.until.isoformat(),
        batch_hours=args.batch_hours, verify=args.verify, minio_prefix=args.minio_prefix,
        deadline_minutes=args.deadline_minutes, capacity=args.capacity,
    )
    print(json.dumps(result, ensure_ascii=False, indent=2))
