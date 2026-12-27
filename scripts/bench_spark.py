"""Compare the common projection of one local batch, materializing at stage boundaries."""
import argparse
from pathlib import Path
from time import perf_counter

import pandas as pd

from scripts import bench_semantics as ref
from scripts.bench_timer import profile, report


def frame_kpi(fact):
    return (fact.assign(over=fact.delivery_minutes.gt(ref.THRESHOLD)).groupby("courier_region_id")
            .agg(n=("order_id", "size"), mean_min=("delivery_minutes", "mean"),
                 over=("over", "sum")).reset_index())


def pandas_run(path, stage):
    raw = stage("read", lambda: ref.read_source(path))
    parsed = stage("parse", lambda: ref.parse(raw))
    silver = stage("clean", lambda: ref.clean(parsed))
    history = stage("scd2", lambda: ref.scd2(silver)[0])
    fact = stage("join", lambda: ref.temporal_join(silver, history))
    kpi = stage("kpi", lambda: frame_kpi(fact))
    return fact, history, kpi


def spark_run(path, stage, spark):
    import pyspark.sql.functions as F
    from lakehouse.common import parse_timestamp
    from lakehouse.dimensions import courier_history

    raw = stage("read", lambda: spark.read.csv(str(path.resolve()), header=True, mode="FAILFAST"))
    parsed = stage("parse", lambda: raw.withColumn("accept_ts", parse_timestamp("accept_time"))
                   .withColumn("delivery_ts", parse_timestamp("delivery_time")))
    silver = stage("clean", lambda: parsed.filter("delivery_ts > accept_ts").selectExpr(
        "CAST(order_id AS BIGINT) order_id", "CAST(region_id AS BIGINT) region_id",
        "CAST(courier_id AS BIGINT) courier_id", "accept_ts", "delivery_ts",
        "(CAST(delivery_ts AS BIGINT) - CAST(accept_ts AS BIGINT))/CAST(60 AS DOUBLE) delivery_minutes",
        "to_date(accept_ts) order_date"))
    history = stage("scd2", lambda: courier_history(silver).select(
        "courier_id", "region_id", "effective_date", "end_date"))
    fact = stage("join", lambda: silver.alias("d").join(history.alias("h"),
        F.expr("d.courier_id = h.courier_id AND d.order_date >= h.effective_date AND d.order_date < h.end_date"),
        "left").selectExpr("d.*", "h.region_id courier_region_id", "h.effective_date", "h.end_date"))
    kpi = stage("kpi", lambda: fact.groupBy("courier_region_id").agg(
        F.count("*").alias("n"), F.avg("delivery_minutes").alias("mean_min"),
        F.sum((F.col("delivery_minutes") > ref.THRESHOLD).cast("long")).alias("over")))
    return fact, history, kpi


def verify(reference, output):
    """Full keyed comparison outside timing. Null end in pandas is the open Spark interval."""
    keys = ["order_id", "courier_id", "region_id", "delivery_minutes", "courier_region_id", "effective_date"]
    fact, history, kpi = output
    actual = [fact.select(*keys).toPandas(), history.toPandas(), kpi.toPandas()]
    for expected, result, columns in zip(reference, actual, [keys, list(history.columns), list(kpi.columns)]):
        left = expected[columns].copy()
        for name in ("effective_date", "end_date"):
            if name in columns:
                result[name] = result[name].astype(str)
                left[name] = left[name].dt.strftime("%Y-%m-%d").fillna("9999-12-31")
        pd.testing.assert_frame_equal(left.sort_values(columns).reset_index(drop=True),
                                      result.sort_values(columns).reset_index(drop=True),
                                      check_dtype=False, rtol=1e-10, atol=1e-10)


def run(path, out, repeats):
    from pyspark.sql import SparkSession

    out.mkdir(parents=True, exist_ok=False)
    rows = []
    for rep in range(repeats + 1):
        def stage(name, callback):
            result, stats = profile(callback, engine="pandas", rep=rep, task=name)
            rows.append(dict(**stats, rows=len(result)))
            return result
        reference = pandas_run(path, stage)
        print("pandas", rep, flush=True)

    start = perf_counter()
    spark = (SparkSession.builder.appName("TLCN benchmark").config("spark.ui.enabled", "false")
             .config("spark.ui.showConsoleProgress", "false")
             .config("spark.sql.session.timeZone", "Asia/Shanghai")
             .config("spark.sql.shuffle.partitions", "4")
             .config("spark.sql.execution.arrow.pyspark.enabled", "true").getOrCreate())
    startup = perf_counter() - start
    spark.sparkContext.setLogLevel("ERROR")
    checks = []
    try:
        for rep in range(repeats + 1):
            def spark_stage(name, callback):
                def materialize():
                    frame = callback().persist()
                    return frame, frame.count()
                (data, count), stats = profile(materialize, engine="pyspark", rep=rep, task=name)
                rows.append(dict(**stats, rows=count))
                return data

            groups = spark_run(path, spark_stage, spark)
            verify(reference, groups)
            checks.append(rep)
            print("Spark verified", rep, flush=True)
            if rep == 0:
                fit = groups[0].filter("accept_ts < '2022-10-01' AND delivery_ts < '2022-10-01'")
                p90 = fit.approxQuantile("delivery_minutes", [0.9], 0.01)[0]
                p90_n = fit.count()
            spark.catalog.clearCache()

        report(path, out, rows, spark=spark.version, master=spark.sparkContext.master,
               spark_start_s=startup, verified_reps=checks, approx_p90=p90, n_fit=p90_n,
               shuffle_partitions=spark.conf.get("spark.sql.shuffle.partitions"))
    finally:
        spark.stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--csv", type=Path, default=ref.DEFAULT_SOURCE)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--repeats", type=int, default=5)
    args = parser.parse_args()
    run(args.csv, args.out, args.repeats)
