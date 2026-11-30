"""Calculations for the delivery story from a single serving snapshot."""
from __future__ import annotations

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
