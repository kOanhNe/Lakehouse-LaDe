"""Single-host, full-snapshot publisher. Run via Compose."""

import csv
from datetime import datetime, timezone
import json
from pathlib import Path
from uuid import uuid4
from time import perf_counter
import os

from prefect import flow, task
from prefect.runtime import flow_run
from pyspark.sql import functions as F
from lakehouse import common, etl, gold
from lakehouse.config import SOURCE_COLUMNS
from dashboard.delta_reader import (
    client,
    table,
    sha,
    read,
    require,
    load,
    encode,
    validate,
    ML,
    MODELS,
    BUCKET,
    SOURCE_HASH,
    options,
)
from pipeline import publication as pub


def now():
    return datetime.now(timezone.utc).isoformat()


def pinned(spark, uri, version):
    return (
        spark.read.format("delta")
        .option("versionAsOf", version)
        .load(uri.replace("s3://", "s3a://", 1))
    )


class Batch:
    def __init__(self, spark, s3, m):
        self.spark, self.s3, self.m = spark, s3, m

    def get(self, name):
        t = self.m["tables"][name]
        return pinned(self.spark, t["uri"], t["version"])

    def write(self, name, frame, inputs):
        start = perf_counter()
        key = "snapshots/" + self.m["attempt_id"] + "/" + name
        uri = "s3://" + BUCKET + "/" + key
        print("WRITE", name, now(), flush=True)
        if name in ML:
            from deltalake import write_deltalake

            # One writer per unique attempt prefix. Never update an existing table.
            write_deltalake(
                uri,
                frame,
                mode="error",
                storage_options={**options(), "AWS_S3_ALLOW_UNSAFE_RENAME": "true"},
            )
        else:
            frame.coalesce(2).write.format("delta").mode("errorifexists").save(
                "s3a://" + BUCKET + "/" + key
            )
        dt = table(uri, 0)
        files = {f: sha(read(self.s3, key + "/" + f)[0]) for f in dt.files()}
        entry = dict(
            uri=uri,
            version=0,
            id=dt.metadata().id,
            schema=dt.schema().json(),
            files=files,
            rows=dt.to_pyarrow_dataset().count_rows(),
            inputs={k: self.m["tables"][k]["version"] for k in inputs},
        )
        self.m["tables"][name] = entry
        self.m["timings"][name] = perf_counter() - start
        if os.getenv("TLCN_TEST_STOP_AFTER") == name:
            raise RuntimeError("Injected failure after " + name)
        return entry

    def bronze(self):
        path = Path("/input/delivery_yt.csv")
        digest = sha(path.read_bytes())
        require(digest == SOURCE_HASH, "source")
        key = "raw/" + digest + "/" + path.name
        pub.immutable(self.s3, key, path.read_bytes())
        with path.open(encoding="utf8", newline="") as src:
            rows = csv.reader(src, strict=True)
            require(next(rows) == SOURCE_COLUMNS, "header")
            n = 0
            for row in rows:
                require(len(row) == len(SOURCE_COLUMNS), "width")
                n += 1
        self.m.update(source_sha256=digest, source_uri="s3://" + BUCKET + "/" + key)
        df = etl.read_bronze_csv(self.spark, "s3a://" + BUCKET + "/" + key)
        common.require_unique_orders(df)
        for col, value in dict(
            source_file=path.name,
            source_sha256=digest,
            ingested_at=now(),
            run_id=self.m["run_id"],
        ).items():
            df = df.withColumn(col, F.lit(value))
        require(self.write("bronze", df, [])["rows"] == n, "raw count")

    def silver(self):
        raw = self.get("bronze")
        good, bad = etl.split_silver(raw)
        self.write("silver", good, ["bronze"])
        self.write("rejected", bad, ["bronze"])
        etl.reconcile_silver(raw, self.get("silver"), self.get("rejected"))

    def star(self):
        df = self.get("silver")
        dims = common.build_dimensions(df)
        self.write("dim_courier", common.courier_history(df), ["silver"])
        for name, d in dims.items():
            self.write(name, d, ["silver"])
        joined = common.join_courier_history(df, self.get("dim_courier"))
        fact = common.attach_dimension_keys(joined, {n: self.get(n) for n in dims})
        self.write("fact", fact, ["silver", "dim_courier", *dims])

    def aggregates(self):
        fact = self.get("fact").cache()
        outputs = gold.operational_frames(fact, self.m["threshold"])
        outputs.update(
            gold.business_frames(
                fact, self.get("dim_courier"), self.get("dim_date"), self.m["threshold"]
            )
        )
        for name, df in outputs.items():
            self.write(name, df, ["fact", "dim_courier", "dim_date"])
        fact.unpersist()

    def timeline(self):
        timeline = self.get("bronze").select(
            "order_id",
            "region_id",
            "courier_id",
            "aoi_id",
            "aoi_type",
            "accept_time",
            "delivery_time",
        )
        self.write(
            "replay",
            timeline.withColumn(
                "accept_ts", common.parse_timestamp("accept_time")
            ).withColumn("delivery_ts", common.parse_timestamp("delivery_time")),
            ["bronze"],
        )

    def eta(self):
        import pandas as pd
        from eta.experiment import train

        path = Path("/artifacts") / self.m["run_id"] / "ml"
        raw = load(self.s3, self.m["tables"]["bronze"])[SOURCE_COLUMNS].fillna("")
        order = pd.read_csv("/input/delivery_yt.csv", usecols=["order_id"], dtype=str)
        raw = (
            raw.set_index("order_id", verify_integrity=True)
            .loc[order.order_id]
            .reset_index()
        )
        raw.attrs["source_sha256"] = self.m["source_sha256"]
        start = perf_counter()
        train(raw, path)
        self.m["ml"] = json.loads((path / "summary.json").read_bytes())
        self.m["timings"]["training"] = perf_counter() - start
        self.m["models"] = {}
        for name in sorted(MODELS):
            data = (path / name).read_bytes()
            pub.immutable(self.s3, "models/" + self.m["attempt_id"] + "/" + name, data)
            self.m["models"][name] = sha(data)
        lineage = {
            "state": ["bronze", "replay"],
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
            df["run_id"] = self.m["run_id"]
            df["model_sha256"] = self.m["models"]["summary.json"]
            df["scope"] = "historical_development"
            self.write(name, df, lineage[name])


def sources():
    return {
        str(p): sha(p.read_bytes())
        for d in ["src", "dashboard", "pipeline", "config"]
        for p in Path(d).rglob("*")
        if p.suffix in [".py", ".yaml", ".json", ".sha256"]
    }


@flow(name="LaDe-TLCN", log_prints=True)
def publish():
    with pub.exclusive() as lock:
        s3 = client()
        previous, etag = pub.parent(s3)
        m = dict(
            schema_version=2,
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
                for stage in [
                    batch.bronze,
                    batch.silver,
                    batch.star,
                    batch.aggregates,
                    batch.timeline,
                ]:
                    task(name=stage.__name__, cache_policy=None)(stage)()
            finally:
                spark.stop()
                # The Python process continues with local training. Release the JVM heap.
                spark.sparkContext._gateway.shutdown()
            task(name="training", cache_policy=None)(batch.eta)()
            from pipeline.verify import verify

            (out / "candidate.json").write_bytes(encode(m))
            m["checks"] = task(name="validate", cache_policy=None)(verify)(m)
            require(sources() == m["sources"], "source files changed during execution")
            m.update(ended_at=now(), status="COMPLETED")
            pointer = task(name="publish", cache_policy=None)(pub.promote)(
                s3, lock, m, etag
            )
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
    publish()
