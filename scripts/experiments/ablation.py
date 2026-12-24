"""Reproduce the supplementary 4/6/21 study from Bang_chung_TLCN_LaDe.zip."""
import argparse
import hashlib
import json
from pathlib import Path

import numpy as np
import pandas as pd
import yaml

from eta.dataset import TARGET, build_acceptance_spine, fixed_acceptance_windows, read_lade_csv
from eta.intervals import EtaIntervalCalibration, fit_interval_quantiles

BASIC = ["accept_hour", "candidate_region_id", "candidate_aoi_type", "accept_to_stop_km"]
SIX = BASIC + ["pending_order_count", "courier_avg_min"]


def evaluate(features, partitions, labels, settings):
    train, early, calibration, window = partitions
    models = fit_interval_quantiles(
        train, early, features, settings["seed"], params=settings["params"],
        early_stopping_rounds=settings["early_stopping_rounds"],
    )

    def raw(frame):
        return np.column_stack([model.predict(frame[features]) for model in models])

    correction = EtaIntervalCalibration.fit(calibration[TARGET].to_numpy(), raw(calibration))

    def predict(frame):
        return correction.predict(raw(frame)).p50_minutes.to_numpy()

    scores = window[["order_id", "query_ts"]].assign(yhat=predict(window))
    scores = scores.join(labels[TARGET], on="order_id", validate="one_to_one").dropna(subset=[TARGET])
    errors = (scores.yhat - scores[TARGET]).abs()
    result = {
        "features": features, "n": len(scores),
        "trees": [model.estimator.booster_.num_trees() for model in models],
        "fit_mae": float(np.mean(abs(predict(train) - train[TARGET].to_numpy()))),
        "dev_mae": float(errors.mean()), "acc30": float(100 * (errors <= 30).mean()),
        "daily": errors.groupby(scores.query_ts.dt.strftime("%m-%d")).mean().to_dict(),
    }
    return result, scores


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    config = Path("config/eta-phase1-v3.yaml").read_bytes()
    study = yaml.safe_load(config)
    source = Path(study["data"]["source"])
    if hashlib.sha256(source.read_bytes()).hexdigest() != study["data"]["sha256"]:
        raise ValueError("Unexpected source hash")
    if study["model"]["seed"] != 42 or len(study["features"]) != 21:
        raise ValueError("Expected the registered 21 features and seed 42")
    args.output.mkdir(parents=True, exist_ok=False)
    queries, labels = build_acceptance_spine(read_lade_csv(source, year=study["data"]["year"]))
    cuts = {key: pd.Timestamp(value) for key, value in study["windows"].items()}
    partitions = fixed_acceptance_windows(queries, labels, **cuts)
    print("study_sha256", hashlib.sha256(config).hexdigest(), "seed", study["model"]["seed"])
    for name, frame in zip(("fit", "early", "conformal", "candidates"), partitions):
        fields = ["order_id", "query_ts"] + ([TARGET] if TARGET in frame else [])
        data = frame[fields].sort_values("order_id").to_csv(index=False, lineterminator="\n")
        print(name, len(frame), hashlib.sha256(data.encode()).hexdigest(), flush=True)
    results = []
    reference = None
    for features in (SIX, BASIC, study["features"]):
        result, scores = evaluate(features, partitions, labels, study["model"])
        keys = scores[["order_id", "query_ts", TARGET]]
        if len(keys) != 12504 or not keys.order_id.is_unique or not np.isfinite(scores.yhat).all():
            raise ValueError("Unexpected evaluation cohort or invalid prediction")
        if reference is None:
            reference = keys
        pd.testing.assert_frame_equal(reference, keys, check_exact=True)
        print(json.dumps(result), flush=True)
        results.append(result)
    results.sort(key=lambda row: len(row["features"]))
    with (args.output / "results.json").open("x", encoding="utf-8") as output:
        json.dump(results, output, indent=2, allow_nan=False)


if __name__ == "__main__":
    main()
