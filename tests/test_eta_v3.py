import hashlib

import pandas as pd
import pytest
import yaml

from eta.dataset import TARGET, build_acceptance_spine, fixed_acceptance_windows, read_lade_csv
from eta.features import build_observed_accept_features
from scripts.experiments import run_eta_v3
from tests import legacy_split as run_eta_experiment


def test_acceptance_spine_keeps_queries_when_future_labels_are_hidden(write_lade_csv, tmp_path):
    rows = [
        {"order_id": "past", "accept_time": "06-03 08:00:00", "delivery_time": "06-03 08:00:00"},
        {"order_id": "pending", "accept_time": "06-04 06:00:00", "delivery_time": "06-04 10:00:00"},
        {"order_id": "query"},
        {"order_id": "next", "accept_time": "06-05 08:00:00", "delivery_time": "06-05 10:00:00"},
    ]
    events = read_lade_csv(write_lade_csv(tmp_path / "orders.csv", rows))
    original, labels = build_acceptance_spine(events)
    assert len(original) == 4 and len(labels) == 3
    assert TARGET not in original
    assert original.set_index("order_id").loc["query", "pending_order_count"] == 1
    assert build_observed_accept_features(events).loc["query", "pending_order_count"] == 2
    assert original.set_index("order_id").loc["query", "completed_order_count"] == 0
    hidden = events.copy()
    cutoff = pd.Timestamp("2022-06-04 08:00")
    unseen = hidden.delivery_ts.ge(cutoff)
    hidden.loc[unseen, "delivery_ts"] = pd.NaT
    hidden.loc[unseen, "delivery_minutes"] = float("nan")
    changed, observed = build_acceptance_spine(hidden)
    assert observed.empty
    pd.testing.assert_frame_equal(original.loc[original.query_ts.le(cutoff)], changed.loc[changed.query_ts.le(cutoff)])
    pd.testing.assert_frame_equal(original[["order_id", "query_ts"]], changed[["order_id", "query_ts"]])
    lone_query, no_labels = build_acceptance_spine(hidden.loc[hidden.order_id.eq("query")])
    assert lone_query.order_id.tolist() == ["query"] and no_labels.empty


def test_frozen_v3_run_scores_without_labels_and_records_coverage(write_lade_csv, tmp_path, monkeypatch):
    hours = [
        ("fit", "06-01", "06-01 09:00:00"), ("fit-late", "06-01", "06-02 00:00:00"),
        ("tune", "06-02", "06-02 09:00:00"), ("tune-late", "06-02", "06-03 00:00:00"),
        ("conformal", "06-03", "06-03 09:00:00"), ("conformal-late", "06-03", "06-04 00:00:00"),
        ("evaluation", "06-04", ""), ("later", "06-05", "06-05 09:00:00"),
    ]
    source = write_lade_csv(tmp_path / "window.csv", [
        {"order_id": key, "accept_time": f"{day} 08:00:00", "delivery_time": delivery}
        for key, day, delivery in hours
    ])
    study = yaml.safe_load(run_eta_v3.STUDY_PATH.read_text(encoding="utf-8"))
    study["data"]["sha256"] = hashlib.sha256(source.read_bytes()).hexdigest()
    study["windows"] = {
        "fit_end": "2022-06-02", "tuning_end": "2022-06-03",
        "score_start": "2022-06-04", "score_end_exclusive": "2022-06-05",
    }
    settings_path = tmp_path / "study.yaml"
    settings_path.write_text(yaml.safe_dump(study), encoding="utf-8")
    monkeypatch.setattr(run_eta_v3, "STUDY_PATH", settings_path)

    class StubModel:
        available_from = pd.Timestamp("2022-06-04")

        def predict(self, features):
            assert features.columns.tolist() == study["features"]
            return pd.DataFrame({"p50_minutes": [45.]})

        def save(self, path):
            path.write_text("test stub", encoding="utf-8")

    def fit(train, early, conformal, *, available_from, seed, close_zero_duration, params, early_stopping_rounds):
        assert (train.order_id.tolist(), early.order_id.tolist(), conformal.order_id.tolist()) == (
            ["fit"], ["tune"], ["conformal"],
        )
        assert available_from == StubModel.available_from and seed == study["model"]["seed"]
        assert close_zero_duration and params == study["model"]["params"]
        assert early_stopping_rounds == study["model"]["early_stopping_rounds"]
        return StubModel()

    monkeypatch.setattr(run_eta_v3, "fit_interval_partitions", fit)
    output = tmp_path / "output"
    result = run_eta_v3.run(source, output)
    assert (result["score_queries"], result["predicted_queries"], result["scored_labels"]) == (1, 1, 0)
    assert result["label_coverage_pct"] == 0 and result["quantile_p50"] is None
    prediction = pd.read_csv(output / "predictions.csv").iloc[0]
    assert prediction.order_id == "evaluation" and pd.isna(prediction[TARGET])
    assert prediction.p50_minutes == 45.

    queries, labels = build_acceptance_spine(read_lade_csv(source))
    cutoffs = {name: pd.Timestamp(date) for name, date in study["windows"].items()}
    expected = fixed_acceptance_windows(queries, labels, **cutoffs)
    earlier = queries.loc[queries.query_ts.lt(cutoffs["score_end_exclusive"])]
    for reference, part in zip(expected, fixed_acceptance_windows(earlier, labels, **cutoffs)):
        pd.testing.assert_frame_equal(reference, part)


def test_legacy_comparison_uses_labels_known_at_both_cutoffs(write_lade_csv, tmp_path, monkeypatch):
    rows = [
        {"order_id": f"day-{day}", "accept_time": f"06-0{day} 08:00:00", "delivery_time": f"06-0{day} 09:00:00"}
        for day in range(1, 6)
    ]
    rows.extend([
        {"order_id": "late-fit", "accept_time": "06-03 08:00:00", "delivery_time": "06-04 00:00:00"},
        {"order_id": "late-tuning", "accept_time": "06-04 08:00:00", "delivery_time": "06-05 00:00:00"},
    ])
    source = write_lade_csv(tmp_path / "orders.csv", rows)

    class ConstantModel:
        def predict(self, inputs):
            return [60.0] * len(inputs)

    def fit(train, validation, _features, *, seed):
        assert train.order_id.tolist() == ["day-1", "day-2", "day-3"]
        assert validation.order_id.tolist() == ["day-4"]
        return ConstantModel()

    monkeypatch.setattr(run_eta_experiment, "fit_lightgbm", fit)
    output = tmp_path / "predictions.csv"
    result = run_eta_experiment.run(source, "B", output)
    assert result["scope"] == "historical_replay"
    assert pd.read_csv(output).order_id.tolist() == ["day-5"]
    with pytest.raises(FileExistsError):
        run_eta_experiment.run(source, "B", output)


def test_v3_evaluation_checks_source_before_creating_artifacts(tmp_path):
    source = tmp_path / "unregistered.csv"
    source.write_text("different", encoding="utf-8")
    output = tmp_path / "artifacts"
    with pytest.raises(ValueError, match="checksum"):
        run_eta_v3.run(source, output)
    assert not output.exists()
