"""Re-run the historical A-lite/B comparison on the registered labelled cohort."""
import argparse
from pathlib import Path
import json

import pandas as pd

from lakehouse import PROJECT_ROOT as ROOT

from eta.dataset import B_FEATURES as FEATURES, build_eta_samples, labels_available_before, read_lade_csv, validation_rows
from eta.model import evaluate, fit_lightgbm
from eta.splits import time_boundaries


def run(source: Path, protocol: str, output: Path, seed: int = 42):
    if output.exists() or source.resolve() == output.resolve():
        raise FileExistsError(output)
    events = read_lade_csv(source)
    samples = build_eta_samples(events, protocol)
    orders = events.set_index("order_id", verify_integrity=True)
    train, validation = validation_rows(samples, orders)
    score_start = time_boundaries(samples, "query_ts").validation_end
    val = labels_available_before(validation, orders, score_start).copy()
    train = train.copy()
    test = samples.loc[samples.split.eq("test")].copy()
    if train.empty or val.empty or test.empty:
        raise ValueError("The comparison requires observed training and tuning labels and a scoring partition")
    medians = train[FEATURES].median(numeric_only=True)
    train[FEATURES] = train[FEATURES].fillna(medians)
    val[FEATURES] = val[FEATURES].fillna(medians)
    test[FEATURES] = test[FEATURES].fillna(medians)
    model = fit_lightgbm(train, val, FEATURES, seed=seed)
    val_result = evaluate(model, val, FEATURES)
    val_result.pop("predictions")
    test_result = evaluate(model, test, FEATURES)
    output.parent.mkdir(parents=True, exist_ok=True)
    pd.DataFrame({"order_id": test.order_id, "courier_day": test.courier_day,
                  "truth": test.target_remaining_minutes, "prediction": test_result.pop("predictions")}).to_csv(
        output, index=False, mode="x",
    )
    result = {"protocol": protocol, "scope": "historical_replay", "train_rows": len(train), "validation_rows": len(val),
              "test_rows": len(test), "validation": val_result, "test": test_result}
    print(json.dumps(result, indent=2, default=float))
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--source", type=Path, default=ROOT / "data" / "delivery_yt.csv")
    parser.add_argument("--protocol", choices=["A-lite", "B"], default="B")
    parser.add_argument("--output", type=Path, default=ROOT / "reports" / "eta" / "eta_predictions.csv")
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()
    run(args.source, args.protocol, args.output, args.seed)
