"""Đọc lại Delta và MySQL, đối chiếu với CSV và lần chạy trước."""
import argparse
import hashlib
import json
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import functions as F

from dashboard.serving import TABLES
from lakehouse import PROJECT_ROOT, config, serving
from lakehouse.common import create_spark
from lakehouse.etl import reconcile_order_keys, reconcile_silver
from scripts.checks.doi_soat_nghiep_vu import audit

DIM_KEYS = {"dim_courier": "courier_sk", "dim_region": "region_sk", "dim_aoi": "aoi_sk",
            "dim_date": "date_key", "dim_hour": "hour_key"}
PATHS = {config.BRONZE: "order_id", config.SILVER: "order_id", config.REJECTED: "order_id",
         config.DIM: "courier_sk", config.FACT: "order_id", config.PRED: "order_id",
         config.RUN_INFO: "run_ts", config.ETA_SAFE: "order_id", config.ETA_SAFE_METRICS: "seed",
         **{path: DIM_KEYS[name] for name, path in config.DIMS.items()}}
MYSQL_KEYS = {
    **DIM_KEYS, "agg_overview": "pipeline_run_id", "agg_region_daily": "region_id order_date",
    "agg_hourly": "accept_hour", "agg_region_summary": "region_id", "agg_region_error": "region_id",
    "agg_courier_performance": "courier_id", "ml_metrics": "model cohort", "ml_feature_importance": "feature",
    "eta_prediction_sample": "order_id", "eta_safe_metrics": "seed", "agg_region_hourly": "region_id accept_hour",
    "pipeline_run_info": "pipeline_run_id", "agg_daily_balance": "date_key", "agg_duration": "bucket",
    "agg_scd2": "pipeline_run_id", "agg_sensitivity": "cohort",
}
VOLATILE = {"run_id", "run_ts", "pipeline_run_id"}


def valid(condition, message):
    if not condition:
        raise ValueError(message)


def verify(spark, previous=None):
    def mysql(name):
        return spark.read.format("jdbc").options(**serving.mysql_jdbc_options(), dbtable=name).load()

    def latest():
        row = mysql("lakehouse_pipeline_runs").orderBy(F.desc("seq")).first()
        valid(row and row.status == "COMPLETED", "Chưa có lượt hoàn tất")
        return row.run_id, row.prefect_run_id

    rid, prefect_id = latest()
    report = {"run_id": rid, "prefect_run_id": prefect_id, "delta": {}, "mysql": {}}
    delta = {}
    for path, key in PATHS.items():
        name = path.rsplit("/", 1)[1]
        version = DeltaTable.forPath(spark, path).history(1).first().version
        frame = spark.read.format("delta").option("versionAsOf", version).load(path)
        delta[path] = frame
        n, distinct = frame.agg(F.count("*"), F.countDistinct(key)).first()
        valid(n == distinct and n > 0, f"Delta {name}: khóa {key}")
        report["delta"][name] = dict(rows=n, distinct=distinct, key=key, version=version)
        if "run_id" in frame.columns:
            valid(not frame.filter(~F.col("run_id").eqNullSafe(rid)).limit(1).count(), name)
        if previous:
            old = previous["delta"][name]
            valid(version > old["version"] and n == old["rows"], f"{name}: phiên bản hoặc số dòng")
            before = spark.read.format("delta").option("versionAsOf", old["version"]).load(path)
            fields = sorted(set(frame.columns) - VOLATILE)
            valid(set(frame.columns) == set(before.columns), f"{name}: schema thay đổi")
            # Cùng số dòng và so sánh đa tập một chiều đủ phát hiện mọi sai khác.
            valid(not frame.select(fields).exceptAll(before.select(fields)).limit(1).count(), f"{name}: khác dữ liệu")
        print(name, n, distinct, version, flush=True)

    fact = delta[config.FACT]
    reconcile_silver(delta[config.BRONZE], delta[config.SILVER], delta[config.REJECTED])
    reconcile_order_keys(delta[config.SILVER], fact, "Silver và Fact")
    refs = {
        "courier_sk": (config.DIM, "courier_sk"), "region_sk": (config.DIMS["dim_region"], "region_sk"),
        "aoi_sk": (config.DIMS["dim_aoi"], "aoi_sk"), "accept_hour_key": (config.DIMS["dim_hour"], "hour_key"),
        "accept_date_key": (config.DIMS["dim_date"], "date_key"),
        "delivery_date_key": (config.DIMS["dim_date"], "date_key"),
    }
    report["orphans"] = {}
    for name, (path, column) in refs.items():
        orphan = fact.join(delta[path].select(F.col(column).alias(name)), name, "left_anti").count()
        valid(orphan == 0, f"Khóa ngoại {name}")
        report["orphans"][name] = orphan
    joined = fact.alias("f").join(delta[config.DIM].alias("d"), "courier_sk")
    valid(not joined.filter("f.courier_id != d.courier_id OR f.order_date < d.effective_date "
                            "OR f.order_date >= d.end_date OR f.courier_region_id != d.region_id").count(), "SCD2")

    valid(set(MYSQL_KEYS) == set(TABLES) | set(DIM_KEYS), "Thiếu bảng kiểm tra")
    tables = {}
    for name, key in MYSQL_KEYS.items():
        rows = [row.asDict() for row in mysql(name).collect()]
        keys = {tuple(row[c] for c in key.split()) for row in rows}
        valid(rows and len(keys) == len(rows) and all(None not in k for k in keys), name)
        valid(all(row["pipeline_run_id"] == rid for row in rows), f"{name}: run_id")
        values = sorted(json.dumps({k: v for k, v in row.items() if k not in VOLATILE},
                                   sort_keys=True, default=str, allow_nan=False) for row in rows)
        digest = hashlib.sha256("\n".join(values).encode()).hexdigest()
        report["mysql"][name] = dict(rows=len(rows), distinct=len(keys), key=key, sha256=digest)
        tables[name] = rows
    info = tables["pipeline_run_info"][0]
    csv = audit(PROJECT_ROOT / "data/delivery_yt.csv", info["late_threshold_min"])
    total = tables["agg_overview"][0]
    valid(csv["positive"] == total["total_orders"] == fact.count(), "Tổng số đơn")
    valid(csv["all"]["over"] == total["over_threshold"], "Số vượt ngưỡng")
    valid(csv["all"]["median"] == total["median_delivery_minutes"], "Trung vị")
    for table, key, attr in [("agg_region_summary", "region_id", "by_region"), ("agg_hourly", "accept_hour", "by_hour")]:
        actual = {r[key]: (r["total_orders"], r["over_threshold"]) for r in tables[table]}
        expected = {r[key.removeprefix("accept_")]: (r["total"], r["over"]) for r in csv[attr]}
        valid(actual == expected, table)
    daily = {str(row["full_date"]): {k: row[k] for k in ("opening", "accepted", "delivered", "closing")}
             for row in tables["agg_daily_balance"]}
    valid(daily == csv["daily"], "Số dư đơn hàng")
    for key in ("versions", "couriers", "reassigned", "order_vs_history"):
        valid(tables["agg_scd2"][0][key] == csv["scd2"][key], key)
    for row in tables["agg_region_hourly"]:
        ref = csv["region_hour"].get(f"{row['region_id']}-{row['accept_hour']:02}")
        if ref:
            valid((row["total_orders"], row["over_threshold"], row["median_delivery_minutes"]) ==
                  (ref["n"], ref["over"], ref["median"]), "Vùng và giờ")
    report.update(threshold=info["late_threshold_min"], source_sha256=csv["sha256"],
                  business=csv["all"], scd2=csv["scd2"], protocol_b=tables["eta_safe_metrics"],
                  spark=tables["ml_metrics"], daily_checked=len(daily))
    if previous:
        valid(previous["run_id"] != rid, "Cần chạy lại batch trước khi đối chiếu")
        changed = [name for name in MYSQL_KEYS if previous["mysql"][name] != report["mysql"][name]]
        valid(not changed, f"MySQL khác dữ liệu ở {changed}")
        report["same_content_as"] = previous["run_id"]
    valid(latest() == (rid, prefect_id), "Đã có lượt mới trong lúc đọc")
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--previous", type=Path)
    args = parser.parse_args()
    session = create_spark("TLCN - Delta and MySQL checks")
    session.sparkContext.setLogLevel("ERROR")
    try:
        result = verify(session, json.loads(args.previous.read_bytes()) if args.previous else None)
        args.output.parent.mkdir(parents=True, exist_ok=True)
        with args.output.open("x", encoding="utf-8") as f:
            json.dump(result, f, indent=2, default=str, allow_nan=False)
        print("Verified", result["run_id"], args.output)
    finally:
        session.stop()
