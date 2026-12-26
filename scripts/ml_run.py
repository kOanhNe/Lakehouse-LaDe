"""Rebuild the historical folds from the registered CSV into a new directory."""
import argparse
from pathlib import Path

from eta.dataset import TARGET, build_acceptance_spine, read_lade_csv
from eta.experiment import ROOT, digest, run_fold, settings


def run(source, output, folds, ablate=False):
    config = settings()
    if digest(source) != config["source_sha256"]:
        raise ValueError("Expected registered delivery_yt.csv")
    q, labels = build_acceptance_spine(read_lade_csv(source))
    output.mkdir(parents=True, exist_ok=True)
    feature_path = output / "features.parquet"
    if not feature_path.exists():
        q.join(labels[TARGET], on="order_id").rename(columns={TARGET: "actual_minutes"}).to_parquet(
            feature_path, index=False)
    for fold in folds:
        run_fold(q, labels, output / fold, config, fold)
    if ablate:
        for subset in ["q4", "q6"]:
            run_fold(q, labels, output / subset, config, "F3", ablation=subset)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, default=ROOT / "data/delivery_yt.csv")
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--folds", nargs="*", choices=["F1", "F2", "F3", "F4"], default=["F3", "F1", "F2", "F4"])
    parser.add_argument("--ablate", action="store_true")
    args = parser.parse_args()
    run(args.source, args.output, args.folds, args.ablate)
