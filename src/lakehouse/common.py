"""Shared Spark runtime for the local delivery lakehouse notebooks."""

import os

from pyspark.sql import SparkSession
import pyspark.sql.functions as F

PACKAGES = (
    "org.apache.hadoop:hadoop-aws:3.3.4,"
    "com.amazonaws:aws-java-sdk-bundle:1.12.262,"
    "io.delta:delta-spark_2.12:3.3.2"
)


def create_spark(app_name):
    settings = {
        "MINIO_ENDPOINT": os.getenv("MINIO_ENDPOINT", "http://minio:9000"),
        "MINIO_ACCESS_KEY": os.getenv("MINIO_ACCESS_KEY"),
        "MINIO_SECRET_KEY": os.getenv("MINIO_SECRET_KEY"),
    }
    if not all(settings.values()):
        raise ValueError("Set MINIO_ENDPOINT, MINIO_ACCESS_KEY and MINIO_SECRET_KEY")
    builder = SparkSession.builder.appName(app_name)
    # In Docker, packages are supplied once through PYSPARK_SUBMIT_ARGS.  When
    # running outside Docker, keep the builder fallback for a normal checkout.
    if not os.getenv("PYSPARK_SUBMIT_ARGS", "").strip():
        builder = builder.config("spark.jars.packages", PACKAGES)
    return (
        builder.config(
            "spark.jars.ivy", os.getenv("SPARK_IVY_DIR", "/tmp/lakehouse-ivy")
        )
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.databricks.delta.snapshotPartitions", "2")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.hadoop.fs.s3a.endpoint", settings["MINIO_ENDPOINT"])
        .config("spark.hadoop.fs.s3a.access.key", settings["MINIO_ACCESS_KEY"])
        .config("spark.hadoop.fs.s3a.secret.key", settings["MINIO_SECRET_KEY"])
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config(
            "spark.hadoop.fs.s3a.connection.ssl.enabled",
            str(settings["MINIO_ENDPOINT"].startswith("https:")).lower(),
        )
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config(
            "spark.sql.session.timeZone", os.getenv("DATA_TIMEZONE", "Asia/Shanghai")
        )
        .config("spark.sql.ansi.enabled", "false")
        .config("spark.sql.legacy.timeParserPolicy", "CORRECTED")
        .config(
            "spark.sql.shuffle.partitions", os.getenv("SPARK_SHUFFLE_PARTITIONS", "8")
        )
        .getOrCreate()
    )


def parse_timestamp(column):
    year = os.getenv("DATA_YEAR", "2022")
    return F.to_timestamp(
        F.concat(F.lit(year + "-"), F.col(column)), "yyyy-MM-dd HH:mm:ss"
    )


def valid_coordinates(lat, lng):
    la, ln = F.col(lat).cast("double"), F.col(lng).cast("double")
    return F.coalesce(
        la.isNotNull()
        & ln.isNotNull()
        & ~F.isnan(la)
        & ~F.isnan(ln)
        & la.between(-90, 90)
        & ln.between(-180, 180)
        & ~((la == 0) & (ln == 0)),
        F.lit(False),
    )


def haversine(lat1, lng1, lat2, lng2):
    la1, ln1, la2, ln2 = [F.col(c).cast("double") for c in (lat1, lng1, lat2, lng2)]
    a = (
        F.sin(F.radians(la2 - la1) / 2) ** 2
        + F.cos(F.radians(la1))
        * F.cos(F.radians(la2))
        * F.sin(F.radians(ln2 - ln1) / 2) ** 2
    )
    # Guard validity before clamping: Spark least/greatest skip NULL operands.
    return F.when(
        valid_coordinates(lat1, lng1) & valid_coordinates(lat2, lng2),
        2 * 6371.0 * F.asin(F.sqrt(F.least(F.lit(1.0), F.greatest(F.lit(0.0), a)))),
    )


def require_unique_orders(df):
    if (
        df.filter(
            F.col("order_id").isNull()
            | (F.trim(F.col("order_id").cast("string")) == "")
        )
        .limit(1)
        .count()
    ):
        raise ValueError("Missing order_id")
    if df.groupBy("order_id").count().filter("count > 1").limit(1).count():
        raise ValueError("Duplicate order_id; resolve source conflicts before writing")
