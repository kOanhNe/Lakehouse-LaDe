from pathlib import Path

import pandas as pd
import pytest

from dashboard import insights


def metrics():
    rows = []
    for model, vals in {"median_train": (28.5, 32.7, 36.6), "speed": (33.6, 40.0, 40.7), "lightgbm": (20.7, 24.9, 59.2)}.items():
        for seed in ([0] if model != "lightgbm" else [42, 43, 44]):
            rows += [(model, seed, "mae", vals[0]), (model, seed, "rmse_paper", vals[1]), (model, seed, "acc20", vals[2])]
    return pd.DataFrame(rows, columns=["model", "seed", "metric", "value"])


def test_paper_summary_averages_replicates_in_its_own_table():
    paper = insights.paper_summary(metrics())
    assert paper.loc["LightGBM", "mae"] == pytest.approx(20.7)
    assert paper.loc["SPEED", "acc20"] == pytest.approx(40.7)


def test_paper_summary_empty_is_safe():
    assert insights.paper_summary(pd.DataFrame(columns=["model", "seed", "metric", "value"])).empty


def test_spark_baseline_excludes_legacy_paper_reference():
    frame = pd.DataFrame({
        "model": ["Linear Regression", "GBT", "GBT", "Legacy paper benchmark"],
        "cohort": ["test (<=24h, GPS hợp lệ)", "test (tất cả)", "test (<=24h)", "theo bài báo"],
        "mae": [109.88, 128.2, 101.4, 20.7],
    })
    assert insights.spark_baseline_metrics(frame).cohort.tolist() == frame.cohort.iloc[:3].tolist()


def test_late_volume_ranking_preserves_rate_and_breaks_ties():
    areas = pd.DataFrame({"region_id": [3, 1, 2, 4], "total_orders": [10, 500, 500, 1000],
                          "late_rate": [.7, .1, .1, None]})
    ranked = insights.rank_late_orders(areas, "region_id")
    assert ranked.region_id.tolist() == [1, 2, 3]
    assert ranked.late_orders_est.tolist() == [50., 50., 7.]
    assert ranked.late_rate.tolist() == [.1, .1, .7]
    assert "late_orders_est" not in areas


def test_weekly_activity_weights_rates_and_places_sunday_in_the_earlier_week():
    daily = pd.DataFrame({
        "order_date": ["2022-09-05", "2022-09-11", "2022-09-12"],
        "total_orders": [100, 900, 50], "late_rate": [.9, .1, .3],
    })
    weekly = insights.weekly_activity(daily)
    assert weekly.week.dt.strftime("%Y-%m-%d").tolist() == ["2022-09-05", "2022-09-12"]
    assert weekly.total_orders.tolist() == [1000, 50]
    assert weekly.late_orders_est.tolist() == [180., 15.]
    assert weekly.late_rate.tolist() == pytest.approx([.18, .3])
    assert insights.weekly_activity(daily.iloc[0:0]).empty


def test_eta_benchmark_reads_pooled_values_and_shows_every_window():
    directory = Path(__file__).resolve().parents[1] / "reports" / "eta"
    summary, windows = insights.eta_benchmark(directory)
    intervals = pd.read_csv(directory / "eta_accept_intervals_rolling.csv")
    pooled = intervals.loc[intervals.variant.eq("protocol_b_queue_history")
                           & intervals.seed.eq(42) & intervals.scope.eq("pooled")].iloc[0]

    assert windows.group.tolist() == ["1", "2", "3"]
    assert summary["n"] == windows["n"].sum() == pooled["n"]
    for name in ("interval_coverage_pct", "promise_coverage_pct", "median_width_min", "median_promise_min",
                 "mean_promise_min", "interval_ci95_low_pct", "promise_ci95_high_pct"):
        assert summary[name] == pooled[name]
    point = pd.read_csv(directory / "eta_accept_benchmark_rolling.csv")
    reference = point.loc[point.variant.eq("median_region_hour") & point.scope.eq("pooled")].iloc[0]
    assert (summary["region_hour_mae"], summary["n"]) == (reference.mae, reference["n"])
    assert (windows.interval_coverage_pct.lt(80) & windows.promise_coverage_pct.lt(90)).tolist() == [False, True, False]


def test_eta_benchmark_rejects_reports_from_different_scoring_cohorts(tmp_path):
    directory = Path(__file__).resolve().parents[1] / "reports" / "eta"
    points = "eta_accept_benchmark_rolling.csv"
    intervals = "eta_accept_intervals_rolling.csv"
    (tmp_path / points).write_bytes((directory / points).read_bytes())
    report = pd.read_csv(directory / intervals)
    match = (report.variant.eq("protocol_b_queue_history") & report.seed.eq(42)
             & report.scope.eq("window") & report.group.eq("2"))
    report.loc[match, "score_start"] = "2022-09-02"
    report.to_csv(tmp_path / intervals, index=False)

    with pytest.raises(ValueError, match="agree on all three windows"):
        insights.eta_benchmark(tmp_path)


def test_point_score_window_keeps_seeds_on_the_same_cohort():
    scores = pd.DataFrame({
        "variant": ["B", "B", "B", "B"],
        "evaluation_scope": ["rolling_validation", "rolling_validation", "rolling_validation", "calibration"],
        "score_start": ["2022-09-01", "2022-09-13", "2022-09-13", "2022-09-13"],
        "score_end_exclusive": ["2022-09-13", "2022-09-25", "2022-09-25", "2022-09-25"],
        "n": [100, 80, 80, 80], "seed": [42, 42, 43, 42], "mae": [57., 61., 62., 10.],
    })
    selected = insights.point_score_window(scores)
    assert selected.seed.tolist() == [42, 43]
    assert selected.mae.tolist() == [61., 62.]
    assert selected.n.iloc[0] == 80
    historical = pd.DataFrame({
        "protocol": ["B", "A-lite", "B", "B"], "split": ["validation", "test", "test", "test"],
        "seed": [42, 42, 42, 43], "n": [10, 15, 15, 15], "mae": [52., 20., 55., 54.],
    })
    pd.testing.assert_frame_equal(insights.point_score_window(historical), historical.iloc[2:])
