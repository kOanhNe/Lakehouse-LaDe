"""Run the V3 event replay through Prefect with a durable local checkpoint."""
import json
from pathlib import Path

from prefect import flow, task
from prefect.runtime import flow_run

from lakehouse.common import create_spark
from lakehouse.replay import local_timestamp, replay_parser, run_replay


@task(name="Replay Bronze events and Silver order state")
def replay_batch_windows(
    source: str, warehouse: str, until: str, batch_hours: int, verify: bool, minio_prefix: str | None,
) -> dict:
    spark = create_spark("LaDe V3 incremental replay")
    try:
        return run_replay(spark, Path(source), Path(warehouse), local_timestamp(until), batch_hours=batch_hours,
                          verify=verify, minio_prefix=minio_prefix)
    finally:
        spark.stop()


@flow(name="delivery-incremental-replay", log_prints=True)
def incremental_replay(
    source: str, warehouse: str, until: str, *, batch_hours: int = 24, verify: bool = False,
    minio_prefix: str | None = None,
) -> dict:
    result = replay_batch_windows(source, warehouse, until, batch_hours, verify, minio_prefix)
    return {**result, "prefect_flow_run_id": str(flow_run.id)}


if __name__ == "__main__":
    args = replay_parser(__doc__).parse_args()
    result = incremental_replay(str(args.source), str(args.warehouse), args.until.isoformat(),
                                batch_hours=args.batch_hours, verify=args.verify, minio_prefix=args.minio_prefix)
    print(json.dumps(result, indent=2))
