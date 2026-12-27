"""Compare pandas reads of the local source, validated Delta Fact and validated Gold."""
import argparse
import hashlib
import json
from pathlib import Path

import pandas as pd

from dashboard import delta_reader as dr
from scripts import bench_semantics as ref
from scripts.bench_timer import report, profile

TABLES = dict(accepted="agg_daily_balance", regional_rate="agg_region_summary",
              hourly_median="agg_hourly", closing="agg_daily_balance", courier="agg_courier_performance")


def prepare(data, engine):
    if engine == "csv":
        valid = ref.clean(ref.parse(ref.read_source(data)))
        return valid.assign(accept_hour=valid.accept_ts.dt.hour, delivery_date=valid.delivery_ts.dt.normalize())
    return data.assign(order_date=pd.to_datetime(data.order_date),
                       delivery_date=pd.to_datetime(data.delivery_date_key.astype(str), format="%Y%m%d"),
                       accept_hour=data.accept_hour_key)


def query(df, task, engine):
    if engine == "gold":
        if task in {"accepted", "closing"}:
            result = df[[task]].copy()
            result.index = pd.to_datetime(df.full_date)
        elif task == "hourly_median":
            result = df.set_index("accept_hour")[["median_delivery_minutes"]]
        elif task == "regional_rate":
            result = df.set_index("region_id")[["late_rate"]]
        else:
            result = df.set_index("courier_id")[["total_orders", "over_threshold", "late_rate"]]
    elif task in {"accepted", "closing"}:
        days = pd.date_range(df.order_date.min(), df.delivery_date.max())
        series = df.order_date.value_counts().reindex(days, fill_value=0)
        if task == "closing":
            delivered = df.delivery_date.value_counts().reindex(days, fill_value=0)
            series = (series - delivered).cumsum()
        result = series.to_frame(task)
    elif task == "hourly_median":
        result = df.groupby("accept_hour").delivery_minutes.median().round(2).to_frame("median_delivery_minutes")
    elif task == "regional_rate":
        result = (df.delivery_minutes > ref.THRESHOLD).groupby(df.region_id).mean().to_frame("late_rate")
    else:
        result = (df.delivery_minutes > ref.THRESHOLD).groupby(df.courier_id).agg(
            total_orders="size", over_threshold="sum", late_rate="mean")
    result.index.name = "key"
    return result.sort_index()


def storage(s3, m):
    prefix = f"snapshots/{m['attempt_id']}/"
    sizes = {}
    prefixes = {entry["uri"].split("/", 3)[3] + "/": name for name, entry in m["tables"].items()}
    pages = s3.get_paginator("list_objects_v2").paginate(Bucket=dr.BUCKET, Prefix=prefix)
    for page in pages:
        for obj in page.get("Contents", []):
            for path, table in prefixes.items():
                if obj["Key"].startswith(path):
                    sizes[table] = sizes.get(table, 0) + obj["Size"]
                    break
    if set(m["tables"]).difference(sizes):
        raise ValueError("Incomplete object listing")
    return sizes


def run(path, out, repeats):
    s3 = dr.client()
    m, digest = dr.discover(s3)
    if m["source_sha256"] != hashlib.sha256(path.read_bytes()).hexdigest() or m["threshold"] != ref.THRESHOLD:
        raise ValueError("Different source or threshold")
    out.mkdir(parents=True, exist_ok=False)
    sizes = storage(s3, m)
    rows, expected = [], {}

    def load(engine, table):
        if engine == "csv":
            return prepare(path, engine)
        raw = dr.load(s3, m["tables"][table])
        return prepare(raw, engine) if engine == "fact" else raw

    engines = ["csv", "fact", "gold"]
    for rep in range(repeats + 1):
        shift = rep % len(engines)
        for engine in engines[shift:] + engines[:shift]:
            groups = list(dict.fromkeys(TABLES.values())) if engine == "gold" else [engine]
            for table in groups:
                frame, read = profile(lambda: load(engine, table), engine=engine, rep=rep, task="load_" + table)
                rows.append(read)
                for task, source in TABLES.items():
                    if engine == "gold" and table != source:
                        continue
                    data, stats = profile(lambda frame=frame: query(frame, task, engine), engine=engine, rep=rep, task=task)
                    combined = dict(stats, task="total_" + task, ms=stats["ms"] + read["ms"],
                                    peak_rss_mib=max(read["peak_rss_mib"], stats["peak_rss_mib"]),
                                    rss_start_mib=read["rss_start_mib"])
                    rows.extend([stats, combined])
                    if task not in expected:
                        expected[task] = data
                        data.to_csv(out / (task + ".csv"))
                    pd.testing.assert_frame_equal(expected[task], data, check_dtype=False, check_freq=False,
                                                  check_index_type=False, rtol=1e-10, atol=1e-10)
                del frame
        print("Equivalent", rep, flush=True)

    snapshot = sum(sizes.values())
    gold = sum(sizes[key] for key in dr.AGG)
    times = m["timings"]
    summary = report(path, out, rows, run_id=m["run_id"], manifest_sha256=digest, table_bytes=sizes,
                     snapshot_bytes=snapshot, gold_bytes=gold, cost_seconds=times,
                     equal_size_snapshots_bytes={n: n*snapshot for n in (1, 2, 7, 30)},
                     validated_repetitions=repeats + 1)
    times = summary.pivot(index="task", columns="engine", values="median_ms").dropna()
    times["csv_over_fact"] = times.csv/times.fact
    times["csv_over_gold"] = times.csv/times.gold
    times["fact_over_gold"] = times.fact/times.gold
    times.to_csv(out / "ratios.csv")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--csv", type=Path, default=ref.DEFAULT_SOURCE)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--repeats", type=int, default=5)
    args = parser.parse_args()
    run(args.csv, args.out, args.repeats)
