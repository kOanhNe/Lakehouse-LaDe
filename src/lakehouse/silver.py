"""Parse events and reconcile both sides of the Silver partition."""
from pyspark.sql import functions as F

from lakehouse.common import haversine, parse_timestamp, valid_coordinates


def reconcile_order_keys(source, output, label):
    """Check an exact one-to-one mapping, including missing and extra orders."""
    expected = source.select(
        "order_id", F.lit(1).alias("expected"), F.lit(0).alias("actual")
    )
    actual = output.select(
        "order_id", F.lit(0).alias("expected"), F.lit(1).alias("actual")
    )
    mismatches = (
        expected.unionByName(actual)
        .groupBy("order_id")
        .agg(F.sum("expected").alias("expected"), F.sum("actual").alias("actual"))
        .filter(
            "order_id IS NULL OR trim(order_id) = '' OR expected <> 1 OR actual <> 1"
        )
    )
    if mismatches.limit(1).count():
        raise ValueError(f"{label}: khóa order_id thiếu, dư hoặc trùng")


def split_silver(df):
    d = df.withColumn("accept_ts", parse_timestamp("accept_time")).withColumn(
        "delivery_ts", parse_timestamp("delivery_time")
    )
    for c in [
        "lng",
        "lat",
        "accept_gps_lng",
        "accept_gps_lat",
        "delivery_gps_lng",
        "delivery_gps_lat",
    ]:
        d = d.withColumn(c, F.col(c).cast("double"))
    for c in ["region_id", "courier_id", "aoi_id", "aoi_type"]:
        d = d.withColumn(c, F.col(c).cast("long"))
    d = (
        d.withColumn(
            "delivery_minutes",
            (F.col("delivery_ts").cast("long") - F.col("accept_ts").cast("long"))
            / 60.0,
        )
        .withColumn(
            "day_gap", F.datediff(F.to_date("delivery_ts"), F.to_date("accept_ts"))
        )
        .withColumn(
            "distance_km", haversine("lat", "lng", "accept_gps_lat", "accept_gps_lng")
        )
        .withColumn(
            "delivery_stop_distance_km",
            haversine("lat", "lng", "delivery_gps_lat", "delivery_gps_lng"),
        )
    )
    d = (
        d.withColumn(
            "q_invalid_timestamp",
            F.col("accept_ts").isNull() | F.col("delivery_ts").isNull(),
        )
        .withColumn("q_zero_duration", F.col("delivery_minutes") == 0)
        .withColumn("q_negative_duration", F.col("delivery_minutes") < 0)
        .withColumn("q_cross_day", F.col("day_gap") > 0)
        .withColumn("q_duration_gt24h", F.col("delivery_minutes") > 1440)
        .withColumn(
            "q_accept_gps_invalid",
            ~valid_coordinates("accept_gps_lat", "accept_gps_lng"),
        )
        .withColumn(
            "q_delivery_gps_invalid",
            ~valid_coordinates("delivery_gps_lat", "delivery_gps_lng"),
        )
        .withColumn("q_accept_distance_gt50km", F.col("distance_km") > 50)
        .withColumn(
            "q_delivery_distance_gt50km", F.col("delivery_stop_distance_km") > 50
        )
        .withColumn(
            "eligible_duration",
            F.col("accept_ts").isNotNull()
            & F.col("delivery_ts").isNotNull()
            & (F.col("delivery_minutes") > 0),
        )
        .withColumn(
            "eligible_ml_distance",
            F.col("eligible_duration")
            & F.col("distance_km").isNotNull()
            & ~F.col("q_accept_gps_invalid"),
        )
    )
    rejected = d.filter(~F.col("eligible_duration")).withColumn(
        "reject_reason",
        F.when(F.col("q_invalid_timestamp"), "invalid_timestamp")
        .when(
            F.col("q_negative_duration") | F.col("q_zero_duration"),
            "non_positive_duration",
        )
        .otherwise("duration_not_eligible"),
    )
    return d.filter(F.col("eligible_duration")), rejected


def reconcile_silver(bronze, silver, rejected):
    reconcile_order_keys(
        bronze,
        silver.select("order_id").unionByName(rejected.select("order_id")),
        "Bronze → Silver/Rejected",
    )
    valid_timestamp = F.col("accept_ts").isNotNull() & F.col("delivery_ts").isNotNull()
    eligible = F.coalesce(
        valid_timestamp & (F.col("delivery_ts") > F.col("accept_ts")), F.lit(False)
    )
    expected_reason = F.when(~valid_timestamp, "invalid_timestamp").otherwise(
        "non_positive_duration"
    )
    if silver.filter(~eligible).limit(1).count():
        raise ValueError(
            "Silver chứa dòng có timestamp lỗi hoặc thời lượng không dương"
        )
    if (
        rejected.filter(eligible | ~F.col("reject_reason").eqNullSafe(expected_reason))
        .limit(1)
        .count()
    ):
        raise ValueError("Rejected chứa dòng hợp lệ hoặc sai lý do từ chối")
    return {
        "bronze_rows": bronze.count(),
        "silver_rows": silver.count(),
        "rejected_rows": rejected.count(),
    }


def silver(ctx):
    raw = ctx.get("bronze")
    good, bad = split_silver(raw)
    ctx.write("silver", good, ["bronze"])
    ctx.write("rejected", bad, ["bronze"])
    reconcile_silver(raw, ctx.get("silver"), ctx.get("rejected"))
