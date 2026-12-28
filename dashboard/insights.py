"""Pure operations on one published snapshot, shared with the demonstration notebooks."""
import pandas as pd

def rank_late_orders(groups: pd.DataFrame, group_column: str) -> pd.DataFrame:
    """Rank by estimated late volume, retaining the denominator and rate."""
    ranked = groups.dropna(subset=[group_column, "total_orders", "late_rate"]).copy()
    ranked["late_orders_est"] = ranked.get("over_threshold", ranked.total_orders * ranked.late_rate)
    return ranked.sort_values(["late_orders_est", "total_orders", group_column], ascending=[False, False, True])


def weekly_activity(daily: pd.DataFrame) -> pd.DataFrame:
    """Aggregate by Monday-start weeks, weighting each group's rate by order count."""
    days = pd.to_datetime(daily.order_date)
    grouped = daily.assign(
        week=days.dt.to_period("W-SUN").dt.start_time,
        late_orders_est=daily.get("over_threshold", daily.total_orders * daily.late_rate),
    ).groupby("week", as_index=False)[["total_orders", "late_orders_est"]].sum()
    return grouped.assign(late_rate=grouped.late_orders_est / grouped.total_orders.where(grouped.total_orders.gt(0)))


def select_order(data, order_id):
    return data.loc[data.order_id.astype(str) == str(order_id).strip()].copy()


def group_members(fact, region, day):
    return fact.loc[fact.region_id.eq(region) & pd.to_datetime(fact.order_date).eq(pd.Timestamp(day)),
                    ["order_id", "courier_id", "delivery_minutes", "accept_hour_key"]].copy()


def trace_order(frame, order_id):
    """Return the matching branch only. Do not infer membership from aggregate values."""
    bronze = select_order(frame("bronze"), order_id)
    if bronze.empty:
        return {}
    if len(bronze) != 1:
        raise ValueError("Duplicate Bronze key")
    trace = {"bronze": bronze}
    rejected = select_order(frame("rejected"), order_id)
    if not rejected.empty:
        return {**trace, "rejected": rejected}
    for name in ("silver", "fact"):
        trace[name] = select_order(frame(name), order_id)
        if len(trace[name]) != 1:
            raise ValueError("Order partition or Fact key mismatch")
    order = trace["fact"].iloc[0]
    for table, column, field in [
        ("dim_courier", "courier_sk", "courier_sk"),
        ("dim_region", "region_sk", "region_sk"),
        ("dim_aoi", "aoi_sk", "aoi_sk"),
        ("dim_date", "date_key", "accept_date_key"),
        ("dim_date", "date_key", "delivery_date_key"),
        ("dim_hour", "hour_key", "accept_hour_key"),
        ("agg_courier_performance", "courier_id", "courier_id"),
        ("agg_region_summary", "region_id", "region_id"),
        ("agg_hourly", "accept_hour", "accept_hour_key"),
        ("agg_daily_balance", "date_key", "accept_date_key"),
        ("agg_daily_balance", "date_key", "delivery_date_key"),
    ]:
        data = frame(table)
        hit = data[data[column] == order[field]].copy()
        if len(hit) != 1:
            raise ValueError("Broken dimension or aggregate key")
        trace[table + "." + field] = hit
    history = trace["dim_courier.courier_sk"].iloc[0]
    if not (history.effective_date <= order.order_date < history.end_date and
            history.courier_id == order.courier_id and history.region_id == order.courier_region_id):
        raise ValueError("SCD2 mismatch")
    daily = frame("agg_region_daily")
    trace["agg_region_daily"] = daily[daily.region_id.eq(order.region_id) &
                                      daily.order_date.eq(order.order_date)].copy()
    for key in ("state", "predictions"):
        trace[key] = select_order(frame(key), order_id)
    return trace


def same_cohort(metrics, predictions, experiment_id):
    """Fail closed on different identifiers, evaluation order sets or labels."""
    if (metrics.empty or metrics.configuration.duplicated().any() or
            not metrics.experiment_id.eq(experiment_id).all() or
            not predictions.experiment_id.eq(experiment_id).all() or
            set(metrics.configuration) != set(predictions.configuration)):
        raise ValueError("Different experiments")
    if predictions.duplicated(["configuration", "order_id"]).any():
        raise ValueError("Duplicate forecast")
    if predictions.groupby("configuration").size().ne(predictions.order_id.nunique()).any():
        raise ValueError("Different candidate cohorts")
    rows = predictions.loc[predictions.evaluation_eligible.eq(True)]
    cohort = None
    for config, n in zip(metrics.configuration, metrics.n):
        labels = rows.loc[rows.configuration.eq(config)].set_index("order_id").actual_minutes.sort_index()
        if len(labels) != n or labels.empty or not labels.index.is_unique or not labels.gt(0).all():
            raise ValueError("Invalid evaluation cohort")
        if cohort is not None and not labels.equals(cohort):
            raise ValueError("Different evaluation cohorts")
        cohort = labels
    return rows


def number(value, decimals=0):
    if pd.isna(value):
        return "—"
    return f"{float(value):,.{decimals}f}".translate(str.maketrans(",.", ".,"))


def clock(start, minutes):
    """Round the displayed local time only, including any change of date."""
    at = pd.Timestamp(start) + pd.Timedelta(minutes=float(minutes))
    return at.round("min").strftime("%H:%M · %d/%m")


def paired_errors(rows, state):
    """Join by order, never by row position. Call after same_cohort."""
    q = rows.loc[rows.configuration.eq("quantile")].set_index("order_id", verify_integrity=True)
    baseline = rows.loc[rows.configuration.eq("median")].set_index("order_id", verify_integrity=True)
    features = state.set_index("order_id", verify_integrity=True).loc[q.index]
    received = pd.to_datetime(q.accept_ts)
    if not received.eq(pd.to_datetime(features.query_ts)).all():
        raise ValueError("Different acceptance times")
    delivered = received + pd.to_timedelta(q.actual_minutes, unit="m")
    return pd.DataFrame({
        "median": (baseline.predicted_minutes - q.actual_minutes).abs(),
        "quantile": (q.predicted_minutes - q.actual_minutes).abs(),
        "actual": q.actual_minutes,
        "overnight": received.dt.date.ne(delivered.dt.date),
        "region": features.candidate_region_id,
        "hour": received.dt.hour,
        "pending": features.pending_order_count,
    })
