from pyspark.sql import functions as F
from pyspark.sql.window import Window

from . import dimensions


def operational_frames(fact, thr):
    late = (F.col("delivery_minutes") > F.lit(thr)).cast("double")

    reg = fact.groupBy("courier_id", "region_id").count()
    pick = Window.partitionBy("courier_id").orderBy(F.desc("count"), F.asc("region_id"))
    main = (
        reg.withColumn("rn", F.row_number().over(pick))
        .filter("rn = 1")
        .select("courier_id", F.col("region_id").alias("main_region_id"))
    )

    agg_courier = (
        fact.groupBy("courier_id")
        .agg(
            F.count("order_id").alias("total_orders"),
            F.round(F.avg("distance_km"), 2).alias("avg_distance_km"),
            F.round(F.avg("delivery_minutes"), 2).alias("avg_delivery_minutes"),
            F.round(F.expr("percentile(delivery_minutes, 0.5)"), 2).alias(
                "median_delivery_minutes"
            ),
            F.sum(late.cast("long")).alias("over_threshold"),
            F.avg(late).alias("late_rate"),
            F.round(F.max("delivery_minutes"), 2).alias("max_delivery_minutes"),
        )
        .join(main, "courier_id", "left")
        .withColumn("late_threshold_min", F.lit(float(thr)))
    )

    agg_region_daily = fact.groupBy("region_id", "order_date").agg(
        F.count("order_id").alias("total_orders"),
        F.countDistinct("courier_id").alias("active_couriers"),
        F.round(F.avg("distance_km"), 2).alias("avg_distance_km"),
        F.round(F.avg("delivery_minutes"), 2).alias("avg_delivery_minutes"),
        F.round(F.expr("percentile(delivery_minutes, 0.5)"), 2).alias(
            "median_delivery_minutes"
        ),
        F.sum(late.cast("long")).alias("over_threshold"),
        F.avg(late).alias("late_rate"),
    )

    agg_hourly = (
        fact.withColumn("accept_hour", F.hour("accept_ts"))
        .groupBy("accept_hour")
        .agg(
            F.count("order_id").alias("total_orders"),
            F.round(F.avg("delivery_minutes"), 2).alias("avg_delivery_minutes"),
            F.round(F.expr("percentile(delivery_minutes, 0.5)"), 2).alias(
                "median_delivery_minutes"
            ),
            F.sum(late.cast("long")).alias("over_threshold"),
            F.avg(late).alias("late_rate"),
        )
    )

    over24 = (F.col("delivery_minutes") > 1440).cast("double")
    agg_region_hourly = (
        fact.withColumn("accept_hour", F.hour("accept_ts"))
        .groupBy("region_id", "accept_hour")
        .agg(
            F.count("*").alias("total_orders"),
            F.expr("percentile(delivery_minutes, 0.5)").alias(
                "median_delivery_minutes"
            ),
            F.sum(late.cast("long")).alias("over_threshold"),
            F.avg(late).alias("late_rate"),
        )
    )
    agg_region_summary = fact.groupBy("region_id").agg(
        F.sum(over24.cast("long")).alias("over_24h"),
        F.expr(
            "percentile(IF(delivery_minutes <= 1440, delivery_minutes, NULL), 0.5)"
        ).alias("median_up_to_24h"),
        F.count("order_id").alias("total_orders"),
        F.countDistinct("courier_id").alias("couriers"),
        F.round(F.avg("delivery_minutes"), 2).alias("avg_delivery_minutes"),
        F.round(F.expr("percentile(delivery_minutes, 0.5)"), 2).alias(
            "median_delivery_minutes"
        ),
        F.round(F.expr("percentile(delivery_minutes, 0.9)"), 2).alias(
            "p90_delivery_minutes"
        ),
        F.sum(late.cast("long")).alias("over_threshold"),
        F.avg(late).alias("late_rate"),
        F.round(F.avg(over24), 4).alias("over_24h_rate"),
    )

    agg_overview = fact.agg(
        F.count("order_id").alias("total_orders"),
        F.countDistinct("courier_id").alias("couriers"),
        F.countDistinct("region_id").alias("regions"),
        F.round(F.avg("delivery_minutes"), 2).alias("avg_delivery_minutes"),
        F.round(F.expr("percentile(delivery_minutes, 0.5)"), 2).alias(
            "median_delivery_minutes"
        ),
        F.round(F.expr("percentile(delivery_minutes, 0.9)"), 2).alias(
            "p90_delivery_minutes"
        ),
        F.sum(late.cast("long")).alias("over_threshold"),
        F.avg(late).alias("late_rate"),
        F.round(F.avg(over24), 4).alias("over_24h_rate"),
    )

    return {
        "agg_courier_performance": agg_courier,
        "agg_region_daily": agg_region_daily,
        "agg_hourly": agg_hourly,
        "agg_region_hourly": agg_region_hourly,
        "agg_region_summary": agg_region_summary,
        "agg_overview": agg_overview,
    }


def business_frames(fact, history, dates, thr):
    """Dùng ngày sự kiện cho số dư và ngày nhận cho phân tích thời lượng."""
    accepted = (
        fact.groupBy("accept_date_key")
        .count()
        .selectExpr("accept_date_key as date_key", "count as accepted")
    )
    delivered = (
        fact.groupBy("delivery_date_key")
        .count()
        .selectExpr("delivery_date_key as date_key", "count as delivered")
    )
    timeline = Window.orderBy("date_key").rowsBetween(
        Window.unboundedPreceding, Window.currentRow
    )
    balance = (
        dates.select("date_key", "full_date")
        .join(accepted, "date_key", "left")
        .join(delivered, "date_key", "left")
        .fillna(0, subset=["accepted", "delivered"])
        .withColumn(
            "closing", F.sum(F.col("accepted") - F.col("delivered")).over(timeline)
        )
        .withColumn(
            "opening", F.col("closing") - F.col("accepted") + F.col("delivered")
        )
    )
    minutes = F.col("delivery_minutes")
    bucket = (
        F.when(minutes <= 60, 1)
        .when(minutes <= 120, 2)
        .when(minutes <= 240, 3)
        .when(minutes <= 360, 4)
        .when(minutes <= 480, 5)
        .when(minutes <= 720, 6)
        .when(minutes <= 1440, 7)
        .otherwise(8)
    )
    distribution = fact.groupBy(bucket.alias("bucket")).agg(
        F.count("*").alias("total_orders")
    )

    def summary(rows, label):
        return rows.agg(
            F.count("*").alias("total_orders"),
            F.avg(minutes).alias("mean_min"),
            F.expr("percentile(delivery_minutes, 0.5)").alias("median_min"),
            F.expr("percentile(delivery_minutes, 0.9)").alias("p90_min"),
            F.count(F.when(minutes > thr, 1)).alias("over_threshold"),
            F.count(F.when(F.col("day_gap") > 0, 1)).alias("cross_day"),
        ).withColumn("cohort", F.lit(label))

    sensitivity = summary(fact, "all").unionByName(
        summary(fact.filter(minutes <= 1440), "up_to_24h")
    )
    current = history.filter("is_active").select(
        "courier_id", F.col("region_id").alias("current_region")
    )
    joined = fact.join(current, "courier_id", "left")
    scd = joined.agg(
        F.count("*").alias("total_orders"),
        F.countDistinct("courier_id").alias("couriers"),
        F.countDistinct("courier_sk").alias("versions"),
        F.count(F.when(F.col("courier_region_id") != F.col("current_region"), 1)).alias(
            "reassigned"
        ),
        F.count(F.when(F.col("courier_region_id") != F.col("region_id"), 1)).alias(
            "order_vs_history"
        ),
    )
    return {
        "agg_daily_balance": balance,
        "agg_duration": distribution,
        "agg_sensitivity": sensitivity,
        "agg_scd2": scd,
    }


def gold_star(ctx):
    df = ctx.get("silver")
    dims = dimensions.build_dimensions(df)
    ctx.write("dim_courier", dimensions.courier_history(df), ["silver"])
    for name, d in dims.items():
        ctx.write(name, d, ["silver"])
    joined = dimensions.join_courier_history(df, ctx.get("dim_courier"))
    fact = dimensions.attach_dimension_keys(joined, {n: ctx.get(n) for n in dims})
    ctx.write("fact", fact, ["silver", "dim_courier", *dims])

def gold_aggregates(ctx):
    fact = ctx.get("fact").cache()
    outputs = operational_frames(fact, ctx.m["threshold"])
    outputs.update(
        business_frames(
            fact, ctx.get("dim_courier"), ctx.get("dim_date"), ctx.m["threshold"]
        )
    )
    for name, df in outputs.items():
        ctx.write(name, df, ["fact", "dim_courier", "dim_date"])
    fact.unpersist()
