from datetime import date

import pandas as pd
import pytest

from dashboard.insights import clock, group_members, paired_errors, same_cohort, trace_order, weekly_activity
from scripts import bench_semantics as ref


def test_rejected_and_missing_do_not_reach_fact():
    data = {"bronze": pd.DataFrame(dict(order_id=["11"])),
            "rejected": pd.DataFrame(dict(order_id=["11"], reject_reason=["non_positive_duration"]))}
    assert set(trace_order(data.__getitem__, " 11 ")) == {"bronze", "rejected"}
    assert not trace_order(data.__getitem__, "unknown")


@pytest.mark.parametrize("second", [["a", "c"], ["b", "b"]])
def test_cannot_compare_different_orders_or_repeated_keys(second):
    metrics = pd.DataFrame(dict(experiment_id="v", configuration=["median", "quantile"], n=2))
    predictions = pd.DataFrame(dict(experiment_id="v", configuration=["median"]*2 + ["quantile"]*2,
        evaluation_eligible=True, order_id=["a", "b"] + second, actual_minutes=[60, 180, 60, 180]))
    with pytest.raises(ValueError):
        same_cohort(metrics, predictions, "v")
    fixed = predictions.assign(order_id=["a", "b"]*2)
    assert len(same_cohort(metrics, fixed, "v")) == 4
    with pytest.raises(ValueError):
        same_cohort(metrics, fixed.assign(actual_minutes=[60, 180, 61, 180]), "v")


def test_reverse_lookup_is_by_region_and_day():
    day = date(2022, 9, 15)
    fact = pd.DataFrame(dict(order_id=[1, 2, 3], region_id=[85, 86, 85], courier_id=7,
                             order_date=[day, day, date(2022, 9, 16)], accept_hour_key=6, delivery_minutes=80))
    assert group_members(fact, 85, day).order_id.tolist() == [1]


def test_weekly_uses_counts():
    days = pd.DataFrame(dict(order_date=["2022-09-15", "2022-09-16"],
                             total_orders=[1, 99], late_rate=[1., 0.], over_threshold=[1, 0]))
    assert weekly_activity(days).late_rate.iloc[0] == .01


def test_scd2_and_two_date_control(tmp_path):
    orders = pd.DataFrame(dict(order_id=[1, 2, 3], courier_id=11, region_id=[2, 1, 2],
        accept_ts=pd.to_datetime(["2022-06-01 12:00", "2022-06-01 19:00", "2022-06-02 13:00"]),
        delivery_ts=pd.to_datetime(["2022-06-02 00:00", "2022-06-01 20:00", "2022-06-02 14:00"])))
    clean = ref.clean(orders)
    activity = ref.activity(clean, tmp_path)
    assert (activity["versions"], activity["reassigned"], activity["changed_tie_orders"]) == (2, 2, 2)
    days = ref.dates(clean, tmp_path)
    assert days["naive"]["errors"] == 1 and days["closing"]["errors"] == 0
    assert ref.grouped(clean, "region_id", 60).over.sum() == 1


def test_delivery_clock_and_error_groups_use_order_keys():
    start = pd.Timestamp("2022-09-13 23:50:00")
    assert clock(start, 20.2) == "00:10 · 14/09"
    assert clock(start, 1453) == "00:03 · 15/09"
    state = pd.DataFrame(dict(order_id=["a", "b"], query_ts=start,
                              candidate_region_id=[111, 146], pending_order_count=[0, 3]))
    rows = pd.DataFrame(dict(configuration=["median", "median", "quantile", "quantile"],
                             order_id=["a", "b", "b", "a"], accept_ts=start,
                             predicted_minutes=[50, 70, 7, 20], actual_minutes=[20, 5, 5, 20]))
    errors = paired_errors(rows, state)
    assert errors.loc["a", "overnight"] and not errors.loc["b", "overnight"]
    assert errors.loc["a", "median"] == 30 and errors.loc["b", "quantile"] == 2
    assert errors.loc["b", "region"] == 146
    with pytest.raises(ValueError, match="acceptance times"):
        paired_errors(rows, state.assign(query_ts=start + pd.Timedelta(minutes=1)))
