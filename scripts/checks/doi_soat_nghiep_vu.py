"""Tính độc lập từ CSV để đối soát kết quả Spark và MySQL."""
import argparse
import hashlib
import json
from pathlib import Path

import pandas as pd
import yaml

from lakehouse import PROJECT_ROOT
from lakehouse.config import SOURCE_COLUMNS


def daily_balance(rows):
    accepted = rows.start.dt.normalize().value_counts()
    delivered = rows.end.dt.normalize().value_counts()
    days = pd.date_range(rows.start.min().normalize(), rows.end.max().normalize())
    daily = pd.DataFrame({"accepted": accepted, "delivered": delivered}, index=days).fillna(0).astype(int)
    daily["closing"] = (daily.accepted - daily.delivered).cumsum()
    daily["opening"] = daily.closing.shift(fill_value=0)
    if daily.closing.min() < 0 or daily.closing.iloc[-1] != 0:
        raise ValueError("Số dư đơn hàng không hợp lệ")
    return daily


def charts(rows, threshold, directory):
    """Dựng lại bốn biểu đồ mô tả từ chính tập đã đối soát."""
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    directory.mkdir(parents=True, exist_ok=False)

    def save(name, figure):
        figure.tight_layout()
        figure.savefig(directory / (name + ".png"), dpi=180)
        plt.close(figure)

    fig, ax = plt.subplots(figsize=(10, 4))
    ax.hist(rows.minutes, bins=100, color="#007c78", log=True)
    ax.axvline(threshold, color="#c45224", label=f"Ngưỡng {threshold:g} phút")
    ax.set(xlabel="Thời lượng giao (phút)", ylabel="Số đơn (thang log)")
    ax.legend()
    save("3.1-thoi-luong", fig)

    fig, ax = plt.subplots(figsize=(10, 4))
    by_day = rows.groupby("day").size()
    ax.plot(by_day.index, by_day, color="#007c78")
    ax.set(xlabel="Ngày nhận", ylabel="Số đơn có thời lượng dương")
    save("3.2-ngay-nhan", fig)

    for column, name, label in [("hour", "3.3-gio-nhan", "Giờ nhận"), ("region_id", "4.5-vung", "Vùng của đơn")]:
        groups = rows.groupby(column).agg(n=("minutes", "size"), median=("minutes", "median"),
                                          over=("late", "sum"), rate=("late", "mean"))
        fig, axes = plt.subplots(2, 1, figsize=(10, 6), sharex=True)
        x = groups.index.astype(str)
        by_hour = column == "hour"
        axes[0].bar(x, groups.n if by_hour else groups.over, color="#007c78")
        axes[0].set_ylabel("Số đơn" if by_hour else f"Đơn trên {threshold:g} phút")
        axes[1].bar(x, groups["median"] if by_hour else 100 * groups.rate, color="#c45224")
        axes[1].set(xlabel=label, ylabel="Trung vị (phút)" if by_hour else "Tỷ lệ vượt (%)")
        save(name, fig)


def audit(source: Path, threshold: float, figures=None):
    if not 0 < threshold < float("inf"):
        raise ValueError("Ngưỡng phải dương và hữu hạn")
    with source.open("rb") as f:
        digest = hashlib.file_digest(f, "sha256").hexdigest()
    config = yaml.safe_load((PROJECT_ROOT / "config/prereg.yaml").read_bytes())
    if digest != config["data"]["sha256"]:
        raise ValueError("CSV không khớp SHA-256 đã đăng ký")
    raw = pd.read_csv(source, dtype={"order_id": "string"}, keep_default_na=False)
    if list(raw) != SOURCE_COLUMNS or raw.order_id.str.strip().eq("").any() or not raw.order_id.is_unique:
        raise ValueError("Kiểm tra lại schema và mã đơn")
    for field, name in [("accept_time", "start"), ("delivery_time", "end")]:
        raw[name] = pd.to_datetime("2022-" + raw[field], format="%Y-%m-%d %H:%M:%S", errors="coerce")
    raw["minutes"] = (raw.end - raw.start).dt.total_seconds() / 60
    rows = raw.loc[raw.minutes.gt(0)].copy()
    rows["late"] = rows.minutes.gt(threshold)
    rows["hour"] = rows.start.dt.hour
    rows["day"] = rows.start.dt.normalize()

    def groups(key):
        result = rows.groupby(key).late.agg(total="size", over="sum", rate="mean")
        return result.reset_index().to_dict("records")

    def summary(frame):
        return dict(n=len(frame), mean=float(frame.minutes.mean()), median=float(frame.minutes.median()),
                    p90=float(frame.minutes.quantile(.9)), over=int(frame.late.sum()), rate=float(frame.late.mean()))

    counts = rows.groupby(["courier_id", "day", "region_id"]).size().rename("orders").reset_index()
    daily = (counts.sort_values(["courier_id", "day", "orders", "region_id"], ascending=[True, True, False, True])
             .drop_duplicates(["courier_id", "day"]))
    daily["current"] = daily.groupby("courier_id").region_id.transform("last")
    changed = daily.region_id.ne(daily.groupby("courier_id").region_id.shift())
    versions = daily.loc[changed].groupby("courier_id").size()
    historical = rows.merge(daily[["courier_id", "day", "region_id", "current"]], on=["courier_id", "day"],
                            suffixes=("", "_history"), validate="many_to_one")
    if len(historical) != len(rows):
        raise ValueError("SCD2 làm thay đổi số đơn")
    balance = daily_balance(rows)
    alternative = (counts.sort_values(["courier_id", "day", "orders", "region_id"], ascending=[True, True, False, False])
                   .drop_duplicates(["courier_id", "day"]))
    alt_versions = alternative.region_id.ne(alternative.groupby("courier_id").region_id.shift())
    region = rows[rows.region_id == 146]
    long_orders = region[region.minutes > 1440]
    next_day = long_orders.end.dt.normalize().eq(long_orders.day + pd.Timedelta(days=1))
    in_window = long_orders.hour.between(8, 10) & long_orders.end.dt.hour.between(20, 22)
    morning = rows[rows.hour.between(8, 10)]
    example = rows[rows.hour.isin([6, 10]) & rows.region_id.isin([111, 115])]
    bounds = rows.end.dt.normalize().ne(rows.day)
    if balance.closing.sum() != (rows.end.dt.normalize() - rows.day).dt.days.sum():
        raise ValueError("Số dư cuối ngày không khớp các mốc nhận và giao")
    if figures is not None:
        charts(rows, threshold, figures)
    return {
        "sha256": digest, "source_rows": len(raw), "distinct_ids": raw.order_id.nunique(),
        "zero": int(raw.minutes.eq(0).sum()), "negative": int(raw.minutes.lt(0).sum()),
        "invalid": int(raw.minutes.isna().sum()), "positive": len(rows),
        "cross_day": int(rows.day.ne(rows.end.dt.normalize()).sum()),
        "over_24h": int(rows.minutes.gt(1440).sum()), "threshold_min": threshold,
        "all": summary(rows), "up_to_24h": summary(rows[rows.minutes.le(1440)]),
        "by_region": groups("region_id"), "by_hour": groups("hour"),
        "daily": {day.date().isoformat(): rec for day, rec in balance.to_dict("index").items()},
        "cross_day_up_to_24h": int((bounds & rows.minutes.le(1440)).sum()),
        "morning_08_11": summary(morning),
        "region_hour": {f"{r}-{h:02}": summary(part) for (r, h), part in example.groupby(["region_id", "hour"])},
        "region_146": {"all": summary(region), "up_to_24h": summary(region[region.minutes <= 1440]),
                       "over_24h": len(long_orders), "days": long_orders.day.nunique(),
                       "next_day": int(next_day.sum()), "both_windows": int((next_day & in_window).sum())},
        "scd2": {"tied_days": int((daily.region_id.to_numpy() != alternative.region_id.to_numpy()).sum()),
                 "changes_prefer_larger_id": int(alt_versions.sum() - len(versions)),"couriers": len(versions), "versions": int(versions.sum()),
                 "changing_couriers": int(versions.gt(1).sum()), "changes": int((versions - 1).sum()),
                 "reassigned": int(historical.region_id_history.ne(historical.current).sum()),
                 "order_vs_history": int(historical.region_id.ne(historical.region_id_history).sum())},
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, default=PROJECT_ROOT / "data/delivery_yt.csv")
    parser.add_argument("--threshold", type=float, required=True, help="late_threshold_min từ pipeline_run_info")
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--hinh", type=Path, help="Thư mục mới để lưu Hình 3.1–3.3 và 4.5")
    args = parser.parse_args()
    result = audit(args.source, args.threshold, args.hinh)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with args.output.open("x", encoding="utf-8") as f:
        json.dump(result, f, indent=2, allow_nan=False)
    print({k: v for k, v in result.items() if k not in {"daily", "by_hour", "by_region"}})
