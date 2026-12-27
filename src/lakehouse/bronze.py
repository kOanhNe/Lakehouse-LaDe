"""Verify the registered source before writing Bronze."""
import csv
from pathlib import Path
from pyspark.sql import functions as F

from dashboard.delta_reader import SOURCE_HASH, require, sha
from lakehouse.common import require_unique_orders
from lakehouse.config import SOURCE_COLUMNS
from lakehouse.layout import BUCKET
from lakehouse.storage import now
from pipeline.publication import immutable


def read_bronze_csv(spark, source):
    df = spark.read.csv(source, header=True, inferSchema=False, mode="FAILFAST")
    if df.columns != SOURCE_COLUMNS:
        raise ValueError(f"Sai cấu trúc CSV LaDe-D: {df.columns}")
    return df


def bronze(ctx):
    path = Path("/input/delivery_yt.csv")
    digest = sha(path.read_bytes())
    require(digest == SOURCE_HASH, "source")
    key = "raw/" + digest + "/" + path.name
    immutable(ctx.s3, key, path.read_bytes())
    with path.open(encoding="utf8", newline="") as src:
        rows = csv.reader(src, strict=True)
        require(next(rows) == SOURCE_COLUMNS, "header")
        n = 0
        for row in rows:
            require(len(row) == len(SOURCE_COLUMNS), "width")
            n += 1
    ctx.m.update(source_sha256=digest, source_uri="s3://" + BUCKET + "/" + key)
    df = read_bronze_csv(ctx.spark, "s3a://" + BUCKET + "/" + key)
    require_unique_orders(df)
    for col, value in dict(
        source_file=path.name,
        source_sha256=digest,
        ingested_at=now(),
        run_id=ctx.m["run_id"],
    ).items():
        df = df.withColumn(col, F.lit(value))
    require(ctx.write("bronze", df, [])["rows"] == n, "raw count")
