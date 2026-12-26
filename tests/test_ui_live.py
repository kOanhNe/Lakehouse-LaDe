"""Browser-free Streamlit checks against the latest published Delta snapshot."""
import os
from pathlib import Path

import numpy as np
import pytest

from dashboard.insights import trace_order

pytestmark = [pytest.mark.integration,
              pytest.mark.skipif(os.getenv("TLCN_UI_LIVE") != "1", reason="requires a completed local batch")]


def test_real_order_paths_and_predictions():
    from dashboard import delta_reader as dr
    from dashboard.eta_delta import recompute

    s3 = dr.client()
    m, digest = dr.discover(s3)
    print("UI snapshot", m["run_id"], digest)
    tables = {}

    def read(name):
        return dr.load(s3, m["tables"][name])

    fact, state = read("fact"), read("state")
    eligible = fact.order_id.isin(state.order_id)
    keys = {}
    for name, mask in [
        ("valid", eligible & ~fact.q_cross_day),
        ("overnight", eligible & fact.q_cross_day & ~fact.q_duration_gt24h),
        ("long", eligible & fact.q_duration_gt24h),
        ("unknown_gps", eligible & fact.q_accept_gps_invalid),
        ("no_prediction", ~eligible),
    ]:
        keys[name] = fact.loc[mask, "order_id"].iloc[0]
    keys["rejected"] = read("rejected").order_id.iloc[0]
    keys["unknown"] = "unknown-order"
    print("UI cases", keys)
    # Restrict wide detail frames to the test orders. The UI itself loads validated, unfiltered data.
    tables["fact"] = fact[fact.order_id.isin(keys.values())].copy()
    del fact

    def frame(name):
        if name not in tables:
            data = read(name)
            if "order_id" in data:
                data = data[data.order_id.isin(keys.values())].copy()
            tables[name] = data
        return tables[name]

    for case, identifier in keys.items():
        trace = trace_order(frame, identifier)
        if case == "unknown":
            assert not trace
        elif case == "rejected":
            assert set(trace) == {"bronze", "rejected"}
        elif case == "no_prediction":
            assert trace["state"].empty and trace["predictions"].empty
        else:
            assert trace["agg_region_daily"].shape[0] == 1
            assert len(trace["state"]) == 1
            predicted = recompute(m, trace["state"])
            saved = trace["predictions"].set_index("configuration")
            np.testing.assert_allclose(saved.predicted_minutes, predicted[saved.index], atol=1e-7, rtol=0)
            np.testing.assert_allclose(saved.loc["quantile", ["lower", "upper"]].astype(float),
                                       predicted[["lower", "upper"]], atol=1e-7, rtol=0)


def test_streamlit_pages(monkeypatch):
    import streamlit as st
    from streamlit.testing.v1 import AppTest

    app = Path(__file__).resolve().parents[1] / "dashboard" / "app.py"
    for page in ("Tổng quan", "Phân tích", "Chất lượng", "Truy vết", "Mô hình", "Dự đoán"):
        # Segment controls lack a portable interaction API across Streamlit releases.
        def choose(label, options, **kwargs):
            assert page in options
            return page
        monkeypatch.setattr(st, "segmented_control", choose)
        view = AppTest.from_file(str(app), default_timeout=180).run()
        assert not view.exception and not view.error, page
        assert view.subheader, page
        print("Rendered", page)
        if page == "Dự đoán":
            assert not view.checkbox
            view.button[0].click().run()
            assert not view.exception and not view.error and len(view.metric) >= 2
            view.checkbox[0].check().run()
            assert any("Sai số tuyệt đối" in obj.value for obj in view.markdown)
            view.text_input[0].set_value("unknown-order").run()
            assert view.warning and not view.metric
        elif page == "Phân tích":
            for angle in ("Giờ nhận", "Trên 24 giờ", "Nhân viên"):
                view.radio[0].set_value(angle).run()
                assert not view.error and not view.exception, angle
        elif page == "Truy vết":
            view.radio[0].set_value("Từ vùng và ngày nhận").run()
            assert not view.error and not view.exception
