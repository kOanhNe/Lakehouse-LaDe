import numpy as np
import pandas as pd
import pytest

from eta.dataset import TARGET
from eta.splits import query_grid
from scripts.checks.doi_chieu_lr import align_predictions, linear_predictions
from scripts.checks.doi_soat_nghiep_vu import daily_balance


def test_balance_counts_completions_by_event_date_including_empty_days():
    df = pd.DataFrame({"start": pd.to_datetime(["2022-09-01", "2022-09-03"]),
                       "end": pd.to_datetime(["2022-09-03", "2022-09-03"])})
    daily = daily_balance(df)
    assert daily.opening.tolist() == [0, 1, 1]
    assert daily.delivered.tolist() == [0, 0, 2]
    assert daily.closing.tolist() == [1, 1, 0]


@pytest.mark.parametrize("field,value", [
    ("order_id", "1"), ("order_id", "02"), ("query_ts", pd.Timestamp("2022-09-14")),
    (TARGET, 60), ("region_hour_p50_minutes", 61), ("p50_minutes", 62),
])
def test_table48_rejects_changed_ids_labels_times_or_predictions(field, value):
    frame = pd.DataFrame({"order_id": ["01", "02"], "query_ts": pd.to_datetime(["2022-09-13"] * 2),
                          TARGET: [np.nan, 10.], "region_hour_p50_minutes": [4., 4.], "p50_minutes": [5., 5.]})
    copy = frame.astype({"order_id": "string"})
    align_predictions(frame, copy.iloc[::-1])
    copy.loc[0, field] = value
    with pytest.raises((ValueError, AssertionError)):
        align_predictions(frame, copy)


def test_numpy_lr_uses_fit_only_for_intercept_median_and_clipping():
    fit = pd.DataFrame({"x": [1., 2., 3.], TARGET: [3., 5., 7.]})
    rows = pd.DataFrame({"x": [np.nan, -2., 100.], TARGET: [999.] * 3})
    result, rank = linear_predictions(fit, rows, ["x"])
    np.testing.assert_allclose(result, [5., 0., 201.])
    assert rank == 2


def test_protocol_b_cap_per_courier_day():
    frame = pd.DataFrame({"order_id": [str(i) for i in range(40)], "courier_id": [1] * 20 + [2] * 20,
                          "accept_ts": pd.to_datetime(["2022-09-13"] * 40)})
    grid = query_grid(frame, max_per_courier_day=12)
    assert grid.groupby("courier_id").size().to_dict() == {1: 12, 2: 12}
