"""Calculations for delivery snapshots and the recorded ETA benchmark."""
from __future__ import annotations

from pathlib import Path

import pandas as pd

PAPER = {  # Bài báo LaDe (arXiv 2306.10675), Yantai, bài toán ETA: MAE, RMSE, ACC@20 (%)
    "speed": (33.97, 40.27, 42.03),
    "lightgbm": (23.32, 27.82, 51.22),
    "M2G4RTP": (17.21, 19.71, 69.20),
}
LABELS = {"median_train": "Trung vị tập huấn luyện", "speed": "SPEED", "lightgbm": "LightGBM"}


def spark_baseline_metrics(metrics: pd.DataFrame) -> pd.DataFrame:
    """Select rows evaluated on the Spark cohort, including its reference baselines."""
    cohorts = ["test (tất cả)", "test (<=24h)", "test (<=24h, GPS hợp lệ)"]
    return metrics.loc[metrics["cohort"].isin(cohorts)]


def paper_summary(m: pd.DataFrame) -> pd.DataFrame:
    """Bảng rộng: mỗi mô hình một dòng, trung bình qua các seed."""
    wide = m.groupby(["model", "metric"]).value.mean().unstack()
    wide.index = [LABELS.get(i, i) for i in wide.index]
    return wide


def rank_late_orders(groups: pd.DataFrame, group_column: str) -> pd.DataFrame:
    """Rank by estimated late volume, retaining the denominator and rate."""
    ranked = groups.dropna(subset=[group_column, "total_orders", "late_rate"]).copy()
    ranked["late_orders_est"] = ranked.total_orders * ranked.late_rate
    return ranked.sort_values(["late_orders_est", "total_orders", group_column], ascending=[False, False, True])


def weekly_activity(daily: pd.DataFrame) -> pd.DataFrame:
    """Aggregate by Monday-start weeks, weighting each group's rate by order count."""
    days = pd.to_datetime(daily.order_date)
    grouped = daily.assign(
        week=days.dt.to_period("W-SUN").dt.start_time,
        late_orders_est=daily.total_orders * daily.late_rate,
    ).groupby("week", as_index=False)[["total_orders", "late_orders_est"]].sum()
    return grouped.assign(late_rate=grouped.late_orders_est / grouped.total_orders.where(grouped.total_orders.gt(0)))


def eta_benchmark(directory: Path) -> tuple[pd.Series, pd.DataFrame]:
    """Join the registered seed-42 reports on their scoring cohorts."""
    cohort = ["scope", "group", "score_start", "score_end_exclusive", "n"]
    point_columns = ["mae", "acc30_pct"]
    interval_columns = [
        "interval_coverage_pct", "median_width_min", "promise_coverage_pct", "median_promise_min",
        "mean_promise_min", "interval_ci95_low_pct", "interval_ci95_high_pct",
        "promise_ci95_low_pct", "promise_ci95_high_pct",
    ]
    point = pd.read_csv(directory / "eta_accept_benchmark_rolling.csv",
                        usecols=["variant", "seed", *cohort, *point_columns], dtype={"group": str})
    intervals = pd.read_csv(directory / "eta_accept_intervals_rolling.csv",
                            usecols=["variant", "seed", *cohort, *interval_columns],
                             dtype={"group": str})

    def queue_history_rows(report, columns):
        match = (report.variant.eq("protocol_b_queue_history") & report.seed.eq(42)
                 & report.scope.isin(["window", "pooled"]))
        return report.loc[match, cohort + columns]

    paired = queue_history_rows(point, point_columns).merge(
        queue_history_rows(intervals, interval_columns), on=cohort, how="outer", indicator=True, validate="one_to_one",
    )
    expected = {("window", "1"), ("window", "2"), ("window", "3"), ("pooled", "all")}
    if len(paired) != len(expected) or set(zip(paired.scope, paired.group)) != expected or not paired["_merge"].eq("both").all():
        raise ValueError("ETA benchmark reports must agree on all three windows and the pooled cohort")
    windows = paired.loc[paired.scope.eq("window")].sort_values("score_start")
    summary = paired.loc[paired.scope.eq("pooled")].iloc[0].copy()
    if windows["n"].sum() != summary["n"]:
        raise ValueError("Pooled ETA benchmark count must equal the three window counts")
    reference = point.loc[point.variant.eq("median_region_hour") & point.scope.eq("pooled")
                          & point.group.eq("all") & point["n"].eq(summary["n"]), "mae"]
    if len(reference) != 1:
        raise ValueError("Missing region-hour baseline for the pooled scoring cohort")
    summary["region_hour_mae"] = reference.iloc[0]
    return summary, windows


def point_score_window(metrics: pd.DataFrame) -> pd.DataFrame:
    """Keep the seeds for one Protocol B evaluation cohort."""
    if "protocol" in metrics:
        metrics = metrics.loc[metrics.protocol.eq("B")]
    if metrics.empty:
        return metrics
    cohort_columns = ("variant", "evaluation_scope", "split", "score_start", "score_end_exclusive", "n")
    cohorts = metrics
    if "score_start" in cohorts and cohorts.score_start.notna().any():
        cohorts = cohorts.sort_values("score_start", ascending=False, kind="stable")
    elif "split" in cohorts and cohorts.split.eq("test").any():
        cohorts = cohorts.loc[cohorts.split.eq("test")]
    match = pd.Series(True, index=cohorts.index)
    first = cohorts.iloc[0]
    for column in (name for name in cohort_columns if name in cohorts):
        match &= cohorts[column].isna() if pd.isna(first[column]) else cohorts[column].eq(first[column])
    return cohorts.loc[match]
