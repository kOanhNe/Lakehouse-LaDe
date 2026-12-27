"""Run the eight synchronous Prefect tasks in one process under the publication lock."""
import json
from pathlib import Path
from time import perf_counter
from uuid import uuid4

from prefect import flow, task
from prefect.runtime import flow_run
from pyspark.sql import functions as F

from dashboard.delta_reader import client, encode, load, require, sha
from lakehouse import common
from lakehouse.bronze import bronze as write_bronze
from lakehouse.silver import silver as write_silver
from lakehouse.config import SOURCE_COLUMNS
from lakehouse.gold import gold_star as write_star, gold_aggregates as write_aggregates
from lakehouse.layout import ML, MODELS, SCHEMA_VERSION
from lakehouse.storage import Batch, now
from pipeline import publication as pub
from pipeline.verify import verify


@task(name="Bronze", cache_policy=None)
def bronze(ctx):
    write_bronze(ctx)


@task(name="Silver", cache_policy=None)
def silver(ctx):
    write_silver(ctx)


@task(name="Gold Star Schema", cache_policy=None)
def gold_star(ctx):
    write_star(ctx)


@task(name="Gold Aggregates", cache_policy=None)
def gold_aggregates(ctx):
    write_aggregates(ctx)


@task(name="Timeline", cache_policy=None)
def timeline(ctx):
    events = ctx.get("bronze").select(
        "order_id",
        "region_id",
        "courier_id",
        "aoi_id",
        "aoi_type",
        "accept_time",
        "delivery_time",
    )
    ctx.write(
        "replay",
        events.withColumn(
            "accept_ts", common.parse_timestamp("accept_time")
        ).withColumn("delivery_ts", common.parse_timestamp("delivery_time")),
        ["bronze"],
    )


@task(name="Training", cache_policy=None)
def training(ctx):
    import pandas as pd
    from eta.experiment import train

    path = Path("/artifacts") / ctx.m["run_id"] / "ml"
    raw = load(ctx.s3, ctx.m["tables"]["bronze"])[SOURCE_COLUMNS].fillna("")
    order = pd.read_csv("/input/delivery_yt.csv", usecols=["order_id"], dtype=str)
    raw = (
        raw.set_index("order_id", verify_integrity=True)
        .loc[order.order_id]
        .reset_index()
    )
    raw.attrs["source_sha256"] = ctx.m["source_sha256"]
    start = perf_counter()
    train(raw, path)
    ctx.m["ml"] = json.loads((path / "summary.json").read_bytes())
    ctx.m["timings"]["training"] = perf_counter() - start
    ctx.m["models"] = {}
    for name in sorted(MODELS):
        data = (path / name).read_bytes()
        pub.immutable(ctx.s3, "models/" + ctx.m["attempt_id"] + "/" + name, data)
        ctx.m["models"][name] = sha(data)
    lineage = {
        "state": ["bronze"],
        "predictions": ["state"],
        "metrics": ["predictions"],
        "importance": ["state"],
    }
    for name in ML:
        df = pd.read_csv(
            path / (name + ".csv"),
            float_precision="round_trip",
            dtype={"order_id": str},
        )
        df["run_id"] = ctx.m["run_id"]
        df["model_sha256"] = ctx.m["models"]["summary.json"]
        df["scope"] = "historical_development"
        ctx.write(name, df, lineage[name])


@task(name="Validate", cache_policy=None)
def validate(manifest):
    checks = verify(manifest)
    require(sources() == manifest["sources"], "source files changed during execution")
    return checks


@task(name="Publish", cache_policy=None)
def publish(s3, lock, manifest, etag):
    return pub.promote(s3, lock, manifest, etag)


def sources():
    return {
        str(p): sha(p.read_bytes())
        for d in ["src", "dashboard", "pipeline", "config"]
        for p in Path(d).rglob("*")
        if p.suffix in [".py", ".yaml", ".json", ".sha256"]
    }


@flow(name="LaDe-TLCN", log_prints=True)
def run_batch():
    with pub.exclusive() as lock:
        s3 = client()
        previous, etag = pub.parent(s3)
        m = dict(
            schema_version=SCHEMA_VERSION,
            run_id=uuid4().hex,
            attempt_id=uuid4().hex,
            started_at=now(),
            timezone="Asia/Shanghai",
            prefect_run_id=str(flow_run.id),
            parent=previous,
            threshold=485.0,
            tables={},
            timings={},
            status="BUILDING",
        )
        out = Path("/artifacts") / m["run_id"]
        out.mkdir()
        m.update(sources=sources(), git=Path("/runtime/revision").read_text().strip())
        m["code_sha256"] = sha(encode(m["sources"]))
        print("START", m["run_id"], m["attempt_id"], flush=True)
        try:
            spark = common.create_spark("LaDe-TLCN")
            spark.sparkContext.setLogLevel("ERROR")
            batch = Batch(spark, s3, m)
            try:
                bronze(batch)
                silver(batch)
                gold_star(batch)
                gold_aggregates(batch)
                timeline(batch)
            finally:
                spark.stop()
                # The Python process continues with local training. Release the JVM heap.
                spark.sparkContext._gateway.shutdown()
            training(batch)
            (out / "candidate.json").write_bytes(encode(m))
            m["checks"] = validate(m)
            m.update(ended_at=now(), status="COMPLETED")
            pointer = publish(s3, lock, m, etag)
            (out / "manifest.json").write_bytes(encode(m))
            (out / "manifest.sha256").write_text(
                pointer["sha256"] + "  manifest.json" + chr(10)
            )
            print("PUBLISHED", pointer)
            return pointer
        except Exception:
            (out / "attempt.json").write_bytes(encode(m))
            raise


if __name__ == "__main__":
    run_batch()
