"""Regression tests for event-time features, split cutoffs, training and serving."""
import json

import numpy as np
import pandas as pd
import pytest

from eta.dataset import FEATURES, TARGET, build_acceptance_spine, observed_order_features
from eta.experiment import infer, partition, priority, run_fold, settings, train
from eta.features import role_columns
from scripts.ml_verify import audit


def events():
    # At 10:00, A is known, B is closed but excluded from averages, C is still pending,
    # D completes at the exact query time and E/F are simultaneous candidates.
    rows = pd.DataFrame({
        "order_id": list("ABCDEFG"),
        "accept_ts": pd.to_datetime([f"2022-09-15 {h}" for h in
                                     ["07:00", "08:00", "08:30", "09:30", "10:00", "10:00", "11:00"]]),
        "delivery_ts": pd.to_datetime([f"2022-09-15 {h}" for h in
                                       ["07:30", "08:00", "11:00", "10:00", "12:00", "12:15", "13:00"]]),
        "courier_id": 15, "aoi_id": 1, "region_id": 3, "aoi_type": 4,
        "lat": 37., "lng": 121., "accept_gps_lat": 37.2, "accept_gps_lng": 121.5,
    })
    rows["accept_gps_ts"] = rows.accept_ts
    rows.loc[4, "accept_gps_ts"] += pd.Timedelta("1min")
    return rows


def test_no_target_future_peer_or_unavailable_gps():
    source = events()
    queries, labels = build_acceptance_spine(source)
    assert "B" not in labels.index
    assert list(queries.columns[-21:]) == FEATURES == settings()["features"]
    assert not {TARGET, "delivery_ts", "delivery_minutes", "batch_size"} & set(FEATURES)
    candidate = queries.iloc[4]
    assert candidate.pending_order_count == 2
    assert candidate.courier_accepted_today == 4
    assert candidate.completed_order_count == candidate.aoi_past_count == 1
    assert candidate.courier_avg_min == candidate.aoi_past_avg_min == 30
    assert np.isnan(candidate.accept_to_stop_km)
    changed = source.copy()
    changed.loc[2:, "delivery_ts"] = pd.NaT
    changed.loc[5:, "lat"] = 0
    other, _ = build_acceptance_spine(changed)
    pd.testing.assert_series_equal(candidate, other.iloc[4])
    online = observed_order_features(source.loc[4, role_columns("candidate")].to_dict(), source.drop(4))
    np.testing.assert_allclose(online.iloc[0].to_numpy(float), candidate[FEATURES].to_numpy(float), equal_nan=True)


def test_excludes_late_labels_and_scores_all_acceptances():
    days = ["08-29", "08-29", "08-30", "09-05", "09-06", "09-12", "09-13", "09-24", "09-25"]
    q = pd.DataFrame({"order_id": list("abcdefghi"),
                      "query_ts": pd.to_datetime(["2022-" + d for d in days])})
    l = q.set_index("order_id").rename(columns={"query_ts": "delivery_ts"})
    l.delivery_ts += pd.Timedelta(minutes=5)
    for key in "bdf":
        l.loc[key, "delivery_ts"] += pd.Timedelta(days=1)
    l[TARGET] = (l.delivery_ts - q.set_index("order_id").query_ts).dt.total_seconds() / 60
    frames, _ = partition(q, l.drop("g"), "2022-09-13")
    assert ["".join(f.order_id) for f in frames] == ["a", "c", "e", "gh"]
    assert TARGET not in frames[-1]


def test_rejects_unverified_bronze_and_nonempty_output(tmp_path):
    with pytest.raises(ValueError, match="SHA256"):
        train(pd.DataFrame(), tmp_path)
    (tmp_path / "prior").touch()
    with pytest.raises(FileExistsError):
        run_fold(None, None, tmp_path, {}, "F3")


def test_training_tiny_fixture_and_safe_reload(tmp_path, monkeypatch):
    config = settings()
    config["forest"] = {"trials": 1, "space": {"n_estimators": [3], "max_depth": [3]}}
    config["lightgbm"] = {"trials": 1, "space": {"n_estimators": [4]}}
    config["quantile"]["n_estimators"] = 4
    accepted = pd.date_range("2022-08-01", "2022-09-16", freq="4h")
    q = pd.DataFrame(np.random.default_rng(8).normal(size=(len(accepted), 21)), columns=FEATURES)
    q.loc[::5, "courier_avg_min"] = np.nan
    q["order_id"] = pd.Series(["id" + str(i) for i in range(len(q))], dtype="string")
    q["courier_id"] = 1
    q["query_ts"] = accepted
    q["accept_hour"] = accepted.hour
    q["candidate_region_id"] = 1
    l = q.set_index("order_id")[["query_ts"]].copy()
    l[TARGET] = np.arange(len(q)) % 27 + 10.
    l["delivery_ts"] = l.query_ts + pd.to_timedelta(l[TARGET], unit="min")
    meta = run_fold(q, l.iloc[:-1], tmp_path, config, "F3")
    assert set(meta["validation"]) == {"median", "forest", "linear", "lightgbm", "quantile", "quantile_raw"}
    assert min(meta["validation"], key=lambda k: priority(meta["validation"][k], k)) == meta["winner"]
    assert len(json.loads((tmp_path / "trials.json").read_text())) == 2
    raw = q.rename(columns={"query_ts": "accept_ts"}).copy()
    raw["actual_minutes"] = raw.order_id.map(l.iloc[:-1][TARGET])
    assert len(audit(tmp_path, raw, config)) == meta["rows"]["evaluation"]
    import lightgbm
    from sklearn.ensemble import RandomForestRegressor

    def forbidden(*args, **kwargs):
        raise AssertionError("No training during inference")

    monkeypatch.setattr(lightgbm, "train", forbidden)
    monkeypatch.setattr(lightgbm.LGBMModel, "fit", forbidden)
    monkeypatch.setattr(RandomForestRegressor, "fit", forbidden)
    one = events().iloc[[4]]
    peer = one.assign(order_id="peer", region_id=146)
    future = one.assign(order_id="future", accept_ts=one.accept_ts + pd.Timedelta(hours=3))

    def observe(rows):
        features, _ = build_acceptance_spine(pd.concat(rows, ignore_index=True))
        inputs = features.set_index("order_id").loc[["E"], FEATURES]
        return inputs, infer(tmp_path, inputs)

    before = observe([one])
    after = observe([future, peer, one.assign(delivery_ts=pd.NaT)])
    for left, right in zip(before, after):
        pd.testing.assert_frame_equal(left, right, check_exact=True)
    scored = infer(tmp_path, q.tail(2)[FEATURES[::-1]])
    assert scored.index.equals(q.tail(2).index)
    assert (scored.lower <= scored["quantile"]).all() and (scored["quantile"] <= scored.upper).all()
    (tmp_path / "forest.npz").write_bytes(b"unexpected")
    with pytest.raises(ValueError, match="checksum"):
        infer(tmp_path, q.tail(1))
