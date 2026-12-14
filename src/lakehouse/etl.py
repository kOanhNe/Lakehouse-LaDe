"""Xây dựng các bảng Bronze, Silver, Dimension và Gold Fact bằng Spark."""
import os

from pyspark.sql import functions as F

from lakehouse import PROJECT_ROOT, config
from lakehouse.common import (
    attach_dimension_keys, build_dimensions, courier_history, haversine,
    join_courier_history, parse_timestamp, require_unique_orders, valid_coordinates,
)


# 1. Bronze Layer


def _exists(spark, path):
    p = spark._jvm.org.apache.hadoop.fs.Path(path)
    return p.getFileSystem(spark._jsc.hadoopConfiguration()).exists(p)


def read_bronze_csv(spark, source):
    df = spark.read.csv(source, header=True, inferSchema=False, mode="FAILFAST")
    if df.columns != config.SOURCE_COLUMNS:
        raise ValueError(f"Sai cấu trúc CSV LaDe-D: {df.columns}")
    return df


def reconcile_order_keys(source, output, label):
    """Check an exact one-to-one mapping, including missing and extra orders."""
    expected = source.select("order_id", F.lit(1).alias("expected"), F.lit(0).alias("actual"))
    actual = output.select("order_id", F.lit(0).alias("expected"), F.lit(1).alias("actual"))
    mismatches = (expected.unionByName(actual).groupBy("order_id").agg(
        F.sum("expected").alias("expected"), F.sum("actual").alias("actual"))
        .filter("order_id IS NULL OR trim(order_id) = '' OR expected <> 1 OR actual <> 1"))
    if mismatches.limit(1).count():
        raise ValueError(f"{label}: khóa order_id thiếu, dư hoặc trùng")


def ingest_bronze(spark):
    src = os.getenv("SOURCE_PATH", "s3a://lakehouse/delivery_yt.csv")
    if not _exists(spark, src):
        src = os.getenv("LOCAL_SOURCE", (PROJECT_ROOT / "data" / "delivery_yt.csv").as_uri())
    df = read_bronze_csv(spark, src)
    require_unique_orders(df)
    n = df.count()
    if n == 0:
        raise ValueError("CSV rỗng")
    (df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(config.BRONZE))
    persisted = spark.read.format("delta").load(config.BRONZE)
    reconcile_order_keys(df, persisted, "CSV → Bronze")
    return {"source": src, "bronze_rows": persisted.count()}


# 2. Silver Layer


def split_silver(df):
    d = (df.withColumn("accept_ts", parse_timestamp("accept_time"))
           .withColumn("delivery_ts", parse_timestamp("delivery_time")))
    for c in ["lng", "lat", "accept_gps_lng", "accept_gps_lat", "delivery_gps_lng", "delivery_gps_lat"]:
        d = d.withColumn(c, F.col(c).cast("double"))
    for c in ["region_id", "courier_id", "aoi_id", "aoi_type"]:
        d = d.withColumn(c, F.col(c).cast("long"))
    d = (d.withColumn("delivery_minutes",
                      (F.col("delivery_ts").cast("long") - F.col("accept_ts").cast("long")) / 60.0)
         .withColumn("day_gap", F.datediff(F.to_date("delivery_ts"), F.to_date("accept_ts")))
         .withColumn("distance_km", haversine("lat", "lng", "accept_gps_lat", "accept_gps_lng"))
         .withColumn("delivery_stop_distance_km",
                     haversine("lat", "lng", "delivery_gps_lat", "delivery_gps_lng")))
    d = (d.withColumn("q_invalid_timestamp", F.col("accept_ts").isNull() | F.col("delivery_ts").isNull())
         .withColumn("q_zero_duration", F.col("delivery_minutes") == 0)
         .withColumn("q_negative_duration", F.col("delivery_minutes") < 0)
         .withColumn("q_cross_day", F.col("day_gap") > 0)
         .withColumn("q_duration_gt24h", F.col("delivery_minutes") > 1440)
         .withColumn("q_accept_gps_invalid", ~valid_coordinates("accept_gps_lat", "accept_gps_lng"))
         .withColumn("q_delivery_gps_invalid", ~valid_coordinates("delivery_gps_lat", "delivery_gps_lng"))
         .withColumn("q_accept_distance_gt50km", F.col("distance_km") > 50)
         .withColumn("q_delivery_distance_gt50km", F.col("delivery_stop_distance_km") > 50)
         .withColumn("eligible_duration", F.col("accept_ts").isNotNull() & F.col("delivery_ts").isNotNull()
                     & (F.col("delivery_minutes") > 0))
         .withColumn("eligible_ml_distance", F.col("eligible_duration") & F.col("distance_km").isNotNull()
                     & ~F.col("q_accept_gps_invalid")))
    rejected = (d.filter(~F.col("eligible_duration"))
                .withColumn("reject_reason",
                            F.when(F.col("q_invalid_timestamp"), "invalid_timestamp")
                             .when(F.col("q_negative_duration") | F.col("q_zero_duration"), "non_positive_duration")
                             .otherwise("duration_not_eligible")))
    return d.filter(F.col("eligible_duration")), rejected


def reconcile_silver(bronze, silver, rejected):
    reconcile_order_keys(bronze, silver.select("order_id").unionByName(rejected.select("order_id")),
                         "Bronze → Silver/Rejected")
    valid_timestamp = F.col("accept_ts").isNotNull() & F.col("delivery_ts").isNotNull()
    eligible = F.coalesce(valid_timestamp & (F.col("delivery_ts") > F.col("accept_ts")), F.lit(False))
    expected_reason = F.when(~valid_timestamp, "invalid_timestamp").otherwise("non_positive_duration")
    if silver.filter(~eligible).limit(1).count():
        raise ValueError("Silver chứa dòng có timestamp lỗi hoặc thời lượng không dương")
    if rejected.filter(eligible | ~F.col("reject_reason").eqNullSafe(expected_reason)).limit(1).count():
        raise ValueError("Rejected chứa dòng hợp lệ hoặc sai lý do từ chối")
    return {"bronze_rows": bronze.count(), "silver_rows": silver.count(), "rejected_rows": rejected.count()}


def transform_silver(spark):
    df = spark.read.format("delta").load(config.BRONZE)
    require_unique_orders(df)
    final, rejected = split_silver(df)
    final.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(config.SILVER)
    rejected.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(config.REJECTED)
    return reconcile_silver(df, spark.read.format("delta").load(config.SILVER),
                            spark.read.format("delta").load(config.REJECTED))


# 3. Dimension và SCD2


def build_dim_courier(spark):
    silver = spark.read.format("delta").load(config.SILVER)
    h = courier_history(silver)
    if h.filter("effective_date >= end_date").count():
        raise ValueError("SCD2: có dòng effective_date >= end_date")
    if h.groupBy("courier_id", "effective_date").count().filter("count > 1").count():
        raise ValueError("SCD2: trùng (courier_id, effective_date)")
    if h.groupBy("courier_sk").count().filter("count != 1").limit(1).count():
        raise ValueError("SCD2: khóa phiên bản không duy nhất")
    active = h.groupBy("courier_id").agg(F.sum(F.col("is_active").cast("int")).alias("n"))
    if active.filter("n != 1").limit(1).count():
        raise ValueError("SCD2: cần đúng một phiên bản hiện tại cho mỗi shipper")
    h.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(config.DIM)
    return {"dim_rows": h.count(), "couriers": h.select("courier_id").distinct().count()}


def build_star_dimensions(spark):
    """Dựng dim_region, dim_aoi, dim_date, dim_hour (cùng dim_courier tạo thành star schema)."""
    silver = spark.read.format("delta").load(config.SILVER)
    out = {}
    for name, df in build_dimensions(silver).items():
        df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(config.DIMS[name])
        out[name] = df.count()
    return out


# 4. Gold Fact


def build_fact(spark):
    silver = spark.read.format("delta").load(config.SILVER)
    dim = spark.read.format("delta").load(config.DIM)
    fact = join_courier_history(silver, dim)
    fact = attach_dimension_keys(fact, {n: spark.read.format("delta").load(p) for n, p in config.DIMS.items()})
    fact.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(config.FACT)
    fact = spark.read.format("delta").load(config.FACT)
    reconcile_order_keys(silver, fact, "Silver → Fact")
    return fact
