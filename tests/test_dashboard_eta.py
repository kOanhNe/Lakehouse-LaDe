"""Unit tests run without demo files. Acceptance tests require the local snapshot."""
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

from dashboard import history


ROOT = Path(__file__).resolve().parents[1]
FOLDER = ROOT / "reports/tlcn/dashboard-v2/data"
P50 = ROOT / "reports/tlcn-runs/p50"


def test_missing_or_modified(tmp_path):
    with pytest.raises(FileNotFoundError):
        history.manifest(tmp_path)
    (tmp_path / "manifest.json").write_text("{}")
    (tmp_path / "manifest.sha256").write_text("wrong")
    with pytest.raises(history.InvalidData):
        history.manifest(tmp_path)
    with pytest.raises(history.InvalidData):
        history.read_model(tmp_path / "manifest.json", [])


def test_round_only_for_display():
    t = pd.Timestamp("2022-09-30 23:45")
    assert history.clock(t, 14.5) == "00:00 · 01/10"
    assert history.metrics(pd.Series([60,60.1]), pd.Series([30,30])) == pytest.approx((30.05,50))


def test_only_model_inputs():
    class Spy:
        available_from = pd.Timestamp("2022-09-13")
        medians = pd.Series([1,2], index=["second","first"])

        def predict(self, x):
            assert list(x.columns) == ["second","first"]
            assert x.iloc[0].tolist() == [5,3]
            return pd.DataFrame({"p50_minutes":[17.]})

    row = pd.DataFrame(dict(first=[3], second=[5], saved=[80], actual=[99],
                             query_ts=[pd.Timestamp("2022-09-14")]))
    assert history.infer(Spy(),row).item() == 17
    row["query_ts"] = pd.Timestamp("2022-09-10")
    with pytest.raises(history.InvalidData):
        history.infer(Spy(),row)


@pytest.fixture
def snapshot():
    if not FOLDER.is_dir():
        pytest.skip("Local Yantai demo not installed")
    meta = history.manifest(FOLDER)
    return meta, history.read_frame(FOLDER,"state.csv",meta), history.read_frame(FOLDER,"answers.csv",meta)


def test_all_scored(snapshot):
    info, state, answers = snapshot
    original = pd.read_csv(P50 / "predictions.csv",dtype={"order_id":str},parse_dates=["query_ts"],
                           float_precision="round_trip").dropna(subset=["target_remaining_minutes"])
    original = original.set_index("order_id",verify_integrity=True).sort_index()
    assert state.index.equals(original.index) and answers.index.equals(original.index)
    assert state.query_ts.eq(original.query_ts).all()
    assert answers.saved.eq(original.p50_minutes).all()
    assert answers.actual.eq(original.target_remaining_minutes).all()
    assert state.baseline.eq(original.region_hour_p50_minutes).all()
    assert state.fallback.eq(state.group_n.lt(30)).all() and state.fallback.any()
    assert state.loc[state.fallback,"baseline"].nunique()==1
    assert len(state) == info["n"] == 12504
    for x, expected in [(state.baseline,(136.67,16.26)),(answers.saved,(94.85,32.56))]:
        assert tuple(round(n,2) for n in history.metrics(x,answers.actual))==expected


def test_all_boosters(snapshot,monkeypatch):
    info,state,answers = snapshot
    model = history.read_model(P50 / "eta_model.json",info["features"])
    assert not {"saved","actual","target_remaining_minutes"} & set(state)
    calls = []
    real = type(model).predict

    def traced(self, x):
        calls.append(list(x))
        return real(self,x)

    monkeypatch.setattr(type(model),"predict",traced)
    # No CSV access at prediction time.
    def forbidden(*args,**kwargs):
        raise AssertionError("Inference opened a CSV")

    monkeypatch.setattr(pd,"read_csv",forbidden)
    result = history.infer(model,state)
    assert calls == [info["features"]]
    np.testing.assert_allclose(result,answers.saved,atol=1e-8,rtol=0)
    for key in ("1213589","1204578","2627821","2707255","29441"):
        assert history.infer(model,state.loc[[key]])[0] == pytest.approx(answers.at[key,"saved"],abs=1e-8)
    assert state.at["2627821","pending_order_count"] == 2
    assert history.clock(state.at["29441","query_ts"],answers.at["29441","actual"])=="18:11 · 06/10"
    assert history.clock(state.at["2707255","query_ts"],answers.at["2707255","actual"])=="18:17 · 14/09"


def test_invalid_frame(tmp_path):
    info = {"files":{"answers.csv":"not valid"},"n":1}
    data = tmp_path / "answers.csv"
    data.write_text("order_id,saved,actual\n1,40,\n")
    with pytest.raises(history.InvalidData,match="SHA"):
        history.read_frame(tmp_path,data.name,info)
    info["files"][data.name] = history.digest(data)
    with pytest.raises(history.InvalidData):
        history.read_frame(tmp_path,data.name,info)

