"""Pinned reads and single-write Delta tables for one attempt."""
from datetime import datetime, timezone
import os
from time import perf_counter

from dashboard.delta_reader import options, read, sha, table
from lakehouse.layout import BUCKET, ML, table_key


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
        key = table_key(self.m["schema_version"], self.m["attempt_id"], name)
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
