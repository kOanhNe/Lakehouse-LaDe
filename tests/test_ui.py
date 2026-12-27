from datetime import date

import pandas as pd
import pytest

from dashboard.insights import group_members, same_cohort, trace_order, weekly_activity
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
