import pandas as pd
import pytest

from dashboard.serving import OPTIONAL_TABLES, TABLES, load_snapshot


def run(status="COMPLETED", **overrides):
    return {"run_id": "fresh", "status": status, "owns_lock": False, **overrides}


@pytest.mark.parametrize(("row", "status"), [
    (None, "EMPTY"), (run("RUNNING", owns_lock=True), "RUNNING"),
    (run("RUNNING"), "INTERRUPTED"), (run("FAILED"), "FAILED"),
    (run("INTERRUPTED"), "INTERRUPTED"),
])
def test_unpublished_runs_do_not_read_tables(row, status):
    def unread(_name):
        pytest.fail("An unpublished run must never read serving tables")

    assert load_snapshot(lambda: row, unread) == (status, row, {})


def test_snapshot_requires_every_table_to_belong_to_one_completed_run():
    good = pd.DataFrame({"pipeline_run_id": ["fresh"], "value": [42]})
    status, _, tables = load_snapshot(lambda: run(), lambda name: good if name in TABLES else None)
    assert status == "COMPLETED"
    assert set(tables) == set(TABLES)
    assert list(tables["agg_overview"]) == ["value"]
    for invalid in (good.iloc[0:0], good.drop(columns="pipeline_run_id"),
                    pd.concat([good, good.assign(pipeline_run_id="old")])):
        for required in TABLES:
            status, _, tables = load_snapshot(
                lambda: run(), lambda name: invalid if name == required else good,
            )
            assert (status, tables) == ("INCOMPLETE", {})
    assert "eta_paper_metrics" not in TABLES + OPTIONAL_TABLES


def test_intervals_are_optional_and_must_belong_to_the_current_run():
    required = pd.DataFrame({"pipeline_run_id": ["fresh"], "value": [42]})
    intervals = pd.DataFrame({"pipeline_run_id": ["fresh"], "interval_coverage_pct": [84.]})
    status, _, tables = load_snapshot(lambda: run(), lambda name: intervals if name in OPTIONAL_TABLES else required)
    assert status == "COMPLETED"
    assert tables["eta_interval_metrics"].interval_coverage_pct.iloc[0] == 84.

    for stale in (intervals.assign(pipeline_run_id="old"), intervals.assign(pipeline_run_id=None)):
        status, _, tables = load_snapshot(lambda: run(), lambda name: stale if name in OPTIONAL_TABLES else required)
        assert status == "COMPLETED" and set(tables) == set(TABLES)


def test_snapshot_is_discarded_if_another_run_starts_while_reading():
    next_run = run("RUNNING", run_id="next", owns_lock=True)
    statuses = iter([run(), next_run])
    assert load_snapshot(lambda: next(statuses),
                         lambda _: pd.DataFrame({"pipeline_run_id": ["fresh"]})) == ("CHANGED", next_run, {})
