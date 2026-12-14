"""Evaluate V3 acceptance-time ETA on the frozen Yantai development window."""
from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path

import numpy as np
import pandas as pd
import yaml

from eta.dataset import (
    ACCEPT_VARIANTS, QUEUE_HISTORY_VARIANT, TARGET, build_acceptance_spine, fixed_acceptance_windows, read_lade_csv,
)
from eta.intervals import QUANTILE_LEVELS, fit_interval_partitions, interval_metrics
from eta.metrics import accept_eta_metrics
from lakehouse import PROJECT_ROOT


STUDY_PATH = PROJECT_ROOT / "config" / "eta-phase1-v3.yaml"


def region_hour_median(train: pd.DataFrame, scored: pd.DataFrame) -> np.ndarray:
    """Median by region and four-hour bucket, with a pooled train fallback."""
    group = ["candidate_region_id", "hour_bucket"]
    train_groups = train.assign(hour_bucket=train.accept_hour.floordiv(4))
    stats = train_groups.groupby(group)[TARGET].agg(["median", "size"])
    medians = stats.loc[stats["size"].ge(30), "median"].rename("region_hour_median")
    scored_groups = scored.assign(hour_bucket=scored.accept_hour.floordiv(4))
    return scored_groups.join(medians, on=group)["region_hour_median"].fillna(train[TARGET].median()).to_numpy()


def run(source: Path, output: Path, *, seed: int | None = None) -> dict:
    study_bytes = STUDY_PATH.read_bytes()
    study = yaml.safe_load(study_bytes)
    settings = study["model"]
    features = study["features"]
    if (features != ACCEPT_VARIANTS[QUEUE_HISTORY_VARIANT] or tuple(settings["quantiles"]) != QUANTILE_LEVELS
            or study["candidate_policy"] != "all_valid_acceptances"):
        raise ValueError("The frozen study must match the V3 feature and candidate contracts")
    if seed is not None and seed != settings["seed"]:
        raise ValueError(f"The frozen study fixes the seed at {settings['seed']}")
    seed = settings["seed"]
    with source.open("rb") as binary:
        checksum = hashlib.file_digest(binary, "sha256").hexdigest()
    if checksum != study["data"]["sha256"]:
        raise ValueError("Expected the registered Yantai source checksum")
    output.mkdir(parents=True, exist_ok=False)

    events = read_lade_csv(source, year=study["data"]["year"])
    queries, labels = build_acceptance_spine(events)
    windows = {name: pd.Timestamp(value) for name, value in study["windows"].items()}
    train, early, conformal, window = fixed_acceptance_windows(queries, labels, **windows)
    model = fit_interval_partitions(train, early, conformal, seed=seed, close_zero_duration=True,
                                    available_from=windows["score_start"], params=settings["params"],
                                    early_stopping_rounds=settings["early_stopping_rounds"])
    predicted = model.predict(window[features]).set_axis(window.index)
    scores = window[["order_id", "query_ts"]].join(predicted)
    scores["region_hour_p50_minutes"] = region_hour_median(train, window)
    scores = scores.join(labels[TARGET], on="order_id", validate="one_to_one")
    scores = scores[["order_id", "query_ts", TARGET, *predicted.columns, "region_hour_p50_minutes"]]
    evaluated = scores.dropna(subset=[TARGET])
    point_metrics = study["metrics"]["point"]
    interval_keys = study["metrics"]["interval"]
    baseline = point = intervals = None
    if not evaluated.empty:
        baseline_metrics = accept_eta_metrics(evaluated[TARGET], evaluated.region_hour_p50_minutes)
        point_values = accept_eta_metrics(evaluated[TARGET], evaluated.p50_minutes)
        interval_values = interval_metrics(evaluated)
        baseline = {key: baseline_metrics[key] for key in point_metrics}
        point = {key: point_values[key] for key in point_metrics}
        intervals = {key: interval_values[key] for key in interval_keys}
    summary = {
        "scope": study["scope"],
        "study": study["version"],
        "study_sha256": hashlib.sha256(study_bytes).hexdigest(),
        "source_sha256": checksum,
        "seed": seed,
        "queries": len(queries),
        "valid_labels": len(labels),
        "fit": len(train),
        "early_stopping": len(early),
        "conformal": len(conformal),
        "fit_end": windows["fit_end"].isoformat(),
        "tuning_end": windows["tuning_end"].isoformat(),
        "score_start": model.available_from.isoformat(),
        "score_end_exclusive": windows["score_end_exclusive"].isoformat(),
        "score_last_query": scores.query_ts.max().isoformat(),
        "score_queries": len(window),
        "predicted_queries": len(predicted),
        "scored_labels": len(evaluated),
        "label_coverage_pct": 100 * len(evaluated) / len(window),
        "unscored_queries": len(scores) - len(evaluated),
        "region_hour": baseline,
        "quantile_p50": point,
        "interval": intervals,
    }
    model.save(output / "eta_model.json")
    scores.sort_values(["query_ts", "order_id"]).to_csv(output / "predictions.csv", index=False, mode="x")
    report = json.dumps(summary, indent=2, allow_nan=False) + "\n"
    (output / "summary.json").write_text(report, encoding="utf-8")
    print(report, end="")
    return summary


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, default=PROJECT_ROOT / "data/delivery_yt.csv")
    parser.add_argument("--output", type=Path, required=True, help="New directory for the report and model")
    parser.add_argument("--seed", type=int, help="Optional confirmation of the seed fixed in the study")
    args = parser.parse_args()
    run(args.source, args.output, seed=args.seed)


if __name__ == "__main__":
    main()
