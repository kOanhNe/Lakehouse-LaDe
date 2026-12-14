"""KPI và bảng phục vụ. Ghi JDBC rồi đọc lại dữ liệu trong MySQL."""
import os

from pyspark.sql import functions as F
from pyspark.sql.window import Window

from lakehouse import config


def mysql_jdbc_options():
    return {
        "url": os.getenv("MYSQL_JDBC_URL",
                         "jdbc:mysql://mysql:3306/delivery_source?allowPublicKeyRetrieval=true&useSSL=false"),
        "driver": "com.mysql.cj.jdbc.Driver",
        "user": os.getenv("MYSQL_USER", "delivery"),
        "password": os.environ["MYSQL_PASSWORD"],
    }


def write_mysql(df, table, *, run_id=None):
    if run_id is not None:
        df = df.withColumn("pipeline_run_id", F.lit(run_id))
    expected = df.count()
    if not expected:
        raise ValueError(f"Bảng {table} rỗng")
    options = {**mysql_jdbc_options(), "dbtable": table}
    df.coalesce(1).write.format("jdbc").options(**options).mode("overwrite").save()
    written = df.sparkSession.read.format("jdbc").options(**options).load()
    if run_id is not None:
        result = written.agg(F.count("*").alias("total"),
                             F.count(F.when(F.col("pipeline_run_id") == run_id, 1)).alias("matched")).first()
        if result.total != result.matched:
            raise ValueError(f"MySQL {table}: dữ liệu thuộc nhiều lần chạy")
        actual = result.total
    else:
        actual = written.count()
    if actual != expected:
        raise ValueError(f"MySQL {table}: đã đọc lại {actual}, cần {expected} dòng")
    return actual


def serving_frames(fact, pred, thr):
    late = (F.col("delivery_minutes") > F.lit(thr)).cast("double")

    reg = fact.groupBy("courier_id", "region_id").count()
    pick = Window.partitionBy("courier_id").orderBy(F.desc("count"), F.asc("region_id"))
    main = (reg.withColumn("rn", F.row_number().over(pick)).filter("rn = 1")
            .select("courier_id", F.col("region_id").alias("main_region_id")))

    cp = (pred.groupBy("courier_id").agg(
            F.round(F.avg("pred_gbt"), 2).alias("avg_pred_eta_minutes"),
            F.round(F.avg(F.abs(F.col("pred_gbt") - F.col("delivery_minutes"))), 2).alias("mae_gbt_test")))
    agg_courier = (fact.groupBy("courier_id").agg(
            F.count("order_id").alias("total_orders"),
            F.round(F.avg("distance_km"), 2).alias("avg_distance_km"),
            F.round(F.avg("delivery_minutes"), 2).alias("avg_delivery_minutes"),
            F.round(F.expr("percentile(delivery_minutes, 0.5)"), 2).alias("median_delivery_minutes"),
            F.sum(late.cast("long")).alias("over_threshold"),
            F.avg(late).alias("late_rate"),
            F.round(F.max("delivery_minutes"), 2).alias("max_delivery_minutes"))
        .join(main, "courier_id", "left").join(cp, "courier_id", "left")
        .withColumn("late_threshold_min", F.lit(float(thr))))

    agg_region_daily = fact.groupBy("region_id", "order_date").agg(
        F.count("order_id").alias("total_orders"),
        F.countDistinct("courier_id").alias("active_couriers"),
        F.round(F.avg("distance_km"), 2).alias("avg_distance_km"),
        F.round(F.avg("delivery_minutes"), 2).alias("avg_delivery_minutes"),
        F.round(F.expr("percentile(delivery_minutes, 0.5)"), 2).alias("median_delivery_minutes"),
        F.sum(late.cast("long")).alias("over_threshold"),
        F.avg(late).alias("late_rate"))

    agg_hourly = (fact.withColumn("accept_hour", F.hour("accept_ts")).groupBy("accept_hour").agg(
        F.count("order_id").alias("total_orders"),
        F.round(F.avg("delivery_minutes"), 2).alias("avg_delivery_minutes"),
        F.round(F.expr("percentile(delivery_minutes, 0.5)"), 2).alias("median_delivery_minutes"),
        F.sum(late.cast("long")).alias("over_threshold"),
        F.avg(late).alias("late_rate")))

    over24 = (F.col("delivery_minutes") > 1440).cast("double")
    agg_region_hourly = fact.withColumn("accept_hour", F.hour("accept_ts")).groupBy("region_id", "accept_hour").agg(
        F.count("*").alias("total_orders"),
        F.expr("percentile(delivery_minutes, 0.5)").alias("median_delivery_minutes"),
        F.sum(late.cast("long")).alias("over_threshold"),
        F.avg(late).alias("late_rate"))
    agg_region_summary = fact.groupBy("region_id").agg(
        F.sum(over24.cast("long")).alias("over_24h"),
        F.expr("percentile(IF(delivery_minutes <= 1440, delivery_minutes, NULL), 0.5)").alias("median_up_to_24h"),
        F.count("order_id").alias("total_orders"),
        F.countDistinct("courier_id").alias("couriers"),
        F.round(F.avg("delivery_minutes"), 2).alias("avg_delivery_minutes"),
        F.round(F.expr("percentile(delivery_minutes, 0.5)"), 2).alias("median_delivery_minutes"),
        F.round(F.expr("percentile(delivery_minutes, 0.9)"), 2).alias("p90_delivery_minutes"),
        F.sum(late.cast("long")).alias("over_threshold"),
        F.avg(late).alias("late_rate"),
        F.round(F.avg(over24), 4).alias("over_24h_rate"))

    agg_overview = fact.agg(
        F.count("order_id").alias("total_orders"),
        F.countDistinct("courier_id").alias("couriers"),
        F.countDistinct("region_id").alias("regions"),
        F.round(F.avg("delivery_minutes"), 2).alias("avg_delivery_minutes"),
        F.round(F.expr("percentile(delivery_minutes, 0.5)"), 2).alias("median_delivery_minutes"),
        F.round(F.expr("percentile(delivery_minutes, 0.9)"), 2).alias("p90_delivery_minutes"),
        F.sum(late.cast("long")).alias("over_threshold"),
        F.avg(late).alias("late_rate"),
        F.round(F.avg(over24), 4).alias("over_24h_rate"))

    agg_region_error = pred.groupBy("region_id").agg(
        F.count("*").alias("n_test"),
        F.round(F.avg(F.abs(F.col("pred_median") - F.col("delivery_minutes"))), 2).alias("mae_baseline"),
        F.round(F.avg(F.abs(F.col("pred_lr") - F.col("delivery_minutes"))), 2).alias("mae_lr"),
        F.round(F.avg(F.abs(F.col("pred_gbt") - F.col("delivery_minutes"))), 2).alias("mae_gbt"))

    sample = (pred.orderBy(F.xxhash64("order_id"), "order_id").limit(3000).select(
        F.col("order_id").cast("string").alias("order_id"), "courier_id", "region_id", "aoi_type",
        F.round("distance_km", 2).alias("distance_km"), F.round("accept_hour", 2).alias("accept_hour"),
        F.round("delivery_minutes", 1).alias("actual_minutes"),
        F.round("pred_lr", 1).alias("pred_lr"), F.round("pred_gbt", 1).alias("pred_gbt")))

    return {
        "agg_courier_performance": agg_courier, "agg_region_daily": agg_region_daily,
        "agg_hourly": agg_hourly, "agg_region_error": agg_region_error,
        "agg_region_hourly": agg_region_hourly,
        "agg_region_summary": agg_region_summary, "agg_overview": agg_overview,
        "eta_prediction_sample": sample,
    }


def business_frames(fact, history, dates, thr):
    """Dùng ngày sự kiện cho số dư và ngày nhận cho phân tích thời lượng."""
    accepted = fact.groupBy("accept_date_key").count().selectExpr("accept_date_key as date_key", "count as accepted")
    delivered = fact.groupBy("delivery_date_key").count().selectExpr("delivery_date_key as date_key", "count as delivered")
    timeline = Window.orderBy("date_key").rowsBetween(Window.unboundedPreceding, Window.currentRow)
    balance = (dates.select("date_key", "full_date").join(accepted, "date_key", "left")
               .join(delivered, "date_key", "left").fillna(0, subset=["accepted", "delivered"])
               .withColumn("closing", F.sum(F.col("accepted") - F.col("delivered")).over(timeline))
               .withColumn("opening", F.col("closing") - F.col("accepted") + F.col("delivered")))
    minutes = F.col("delivery_minutes")
    bucket = (F.when(minutes <= 60, 1).when(minutes <= 120, 2).when(minutes <= 240, 3)
              .when(minutes <= 360, 4).when(minutes <= 480, 5).when(minutes <= 720, 6)
              .when(minutes <= 1440, 7).otherwise(8))
    distribution = fact.groupBy(bucket.alias("bucket")).agg(F.count("*").alias("total_orders"))

    def summary(rows, label):
        return rows.agg(
            F.count("*").alias("total_orders"), F.avg(minutes).alias("mean_min"),
            F.expr("percentile(delivery_minutes, 0.5)").alias("median_min"),
            F.expr("percentile(delivery_minutes, 0.9)").alias("p90_min"),
            F.count(F.when(minutes > thr, 1)).alias("over_threshold"),
            F.count(F.when(F.col("day_gap") > 0, 1)).alias("cross_day"),
        ).withColumn("cohort", F.lit(label))

    sensitivity = summary(fact, "all").unionByName(summary(fact.filter(minutes <= 1440), "up_to_24h"))
    current = history.filter("is_active").select("courier_id", F.col("region_id").alias("current_region"))
    joined = fact.join(current, "courier_id", "left")
    scd = joined.agg(
        F.count("*").alias("total_orders"),
        F.countDistinct("courier_id").alias("couriers"),
        F.countDistinct("courier_sk").alias("versions"),
        F.count(F.when(F.col("courier_region_id") != F.col("current_region"), 1)).alias("reassigned"),
        F.count(F.when(F.col("courier_region_id") != F.col("region_id"), 1)).alias("order_vs_history"),
    )
    return {"agg_daily_balance": balance, "agg_duration": distribution,
            "agg_sensitivity": sensitivity, "agg_scd2": scd}


def serve_to_mysql(spark, *, run_id=None):
    fact = spark.read.format("delta").load(config.FACT)
    pred = spark.read.format("delta").load(config.PRED)
    thr = spark.read.format("delta").load(config.RUN_INFO).first()["late_threshold_min"]
    out = {name: write_mysql(df, name, run_id=run_id)
           for name, df in serving_frames(fact, pred, thr).items()}
    history = spark.read.format("delta").load(config.DIM)
    dates = spark.read.format("delta").load(config.DIMS["dim_date"])
    for name, frame in business_frames(fact, history, dates, thr).items():
        out[name] = write_mysql(frame, name, run_id=run_id)
    for name, path in config.DIMS.items():
        out[name] = write_mysql(spark.read.format("delta").load(path), name, run_id=run_id)
    out["dim_courier"] = write_mysql(history, "dim_courier", run_id=run_id)
    return out
