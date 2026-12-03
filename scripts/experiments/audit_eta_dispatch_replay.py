"""Verify the Chongqing dispatch report from counts at each decision time."""
from __future__ import annotations

import argparse
import hashlib
from fractions import Fraction
from pathlib import Path

import numpy as np
import pandas as pd
import yaml

from eta.dataset import load_accept_prereg
from lakehouse import PROJECT_ROOT as ROOT
from scripts.experiments.run_eta_dispatch_replay import (
    FOLDS, decision_counts, paired_intervals, selection, summarize_counts,
)


REPORT = ROOT / "reports/eta/eta_dispatch_replay_chongqing.csv"
KEYS = ["window", "decision_ts"]
TIE_COLUMNS = ["aoi_tied", "aoi_tied_late", "aoi_tied_reviewed", "aoi_tied_hits"]


def collect_counts(directory: Path, review_fraction: float, signature: str) -> pd.DataFrame:
    if (directory / "study.sha256").read_text(encoding="ascii") != signature:
        raise ValueError("Replay checkpoint does not match the locked protocol")

    orders = pd.concat([pd.read_parquet(directory / f"predictions-{window}.parquet") for window in FOLDS],
                       ignore_index=True)
    counts = decision_counts(orders, review_fraction).set_index(KEYS)
    ties = []
    for key, frame in orders.groupby(KEYS, sort=True):
        budget = counts.loc[key, "reviewed_n"]
        ranked = frame.sort_values(["aoi", "query_ts", "order_id"], ascending=[False, True, True])
        cutoff = ranked.aoi.iloc[budget - 1]
        tied = ranked.loc[ranked.aoi.eq(cutoff), "late"]
        seats = int(budget - ranked.aoi.gt(cutoff).sum())
        ties.append((*key, len(tied), int(tied.sum()), seats, int(tied.iloc[:seats].sum())))
    return counts.join(pd.DataFrame(ties, columns=[*KEYS, *TIE_COLUMNS]).set_index(KEYS),
                       validate="one_to_one").reset_index()


def verify_report(counts: pd.DataFrame, study: dict, seed: int, bootstrap: dict) -> dict:
    fraction = Fraction(str(study["review_fraction"]))
    hours = counts.decision_ts.dt.hour
    expected_budget = (counts.n * fraction.numerator + fraction.denominator - 1) // fraction.denominator
    if (counts[KEYS].isna().any().any() or counts.duplicated(KEYS).any()
            or not counts.reviewed_n.equals(expected_budget)
            or set(counts.window) != set(FOLDS) or set(hours) != set(study["decision_hours"])):
        raise ValueError("Invalid decision keys, times or review budgets")

    windows = [{"scope": "window", "group": str(window), "seed": seed, **summarize_counts(group)}
               for window, group in counts.groupby("window")]
    by_hour = [{"scope": "decision_hour", "group": f"{hour:02d}:00", "seed": seed, **summarize_counts(group)}
               for hour, group in counts.groupby(hours)]
    pooled = {"scope": "pooled", "group": "all", "seed": seed, **summarize_counts(counts),
              **paired_intervals(counts, n_boot=bootstrap["n_resamples"], seed=bootstrap["seed"])}
    pooled["selected"] = selection(pooled, windows, study["minimum_precision_gain_pp"])
    published = pd.read_csv(REPORT, dtype={"group": str}).fillna({"selected": ""})
    computed = pd.DataFrame([*windows, *by_hour, pooled]).fillna({"selected": ""})
    pd.testing.assert_frame_equal(computed, published, check_dtype=False, check_exact=False, rtol=0, atol=5.1e-9)
    return pooled


def circular_block_interval(daily: pd.DataFrame, length: int, n_boot: int, seed: int) -> np.ndarray:
    rng = np.random.default_rng(seed)
    totals = np.zeros((n_boot, 3), dtype=np.int64)
    for _, window in daily.groupby(level="window", sort=True):
        n = len(window)
        starts = rng.integers(n, size=(n_boot, (n + length - 1) // length))
        indices = ((starts[..., None] + np.arange(length)) % n).reshape(n_boot, -1)[:, :n]
        totals += window.to_numpy(dtype=np.int64)[indices].sum(axis=1)
    budget, p90_hits, aoi_hits = totals.T
    return np.quantile(100 * (p90_hits - aoi_hits) / budget, [.025, .975])


def print_sensitivity(counts: pd.DataFrame, bootstrap: dict) -> None:
    split_tie = counts.aoi_tied_reviewed.lt(counts.aoi_tied)
    tied = counts.loc[split_tie]
    expected_hits = (tied.aoi_tied_reviewed * tied.aoi_tied_late / tied.aoi_tied).sum()
    budget = counts.reviewed_n.sum()
    aoi_precision = 100 * counts.aoi_hits.sum() / budget
    random_precision = aoi_precision + 100 * (expected_hits - tied.aoi_tied_hits.sum()) / budget
    print(f"AOI split ties at {len(tied)} decisions, {tied.aoi_tied.sum()} orders in cutoff ties.")
    print(f"AOI precision {aoi_precision:.6f}% | expected with uniform cutoff ties {random_precision:.6f}%")

    daily = counts.groupby(["window", counts.decision_ts.dt.normalize()])[
        ["reviewed_n", "p90_hits", "aoi_hits"]
    ].sum()
    remaining = daily.sum() - daily
    jackknife = 100 * (remaining.p90_hits - remaining.aoi_hits) / remaining.reviewed_n
    se = np.sqrt((len(daily) - 1) * np.mean((jackknife - jackknife.mean()) ** 2))
    print(f"P90 - AOI after removing one day: [{jackknife.min():.3f}, {jackknife.max():.3f}] pp | SE {se:.3f} pp")
    for length in (3, 7):
        low, high = circular_block_interval(daily, length, bootstrap["n_resamples"], bootstrap["seed"])
        print(f"P90 - AOI, circular blocks of {length} days: [{low:.3f}, {high:.3f}] pp")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--decisions", type=Path, default=REPORT.with_name(f"{REPORT.stem}_decisions.csv"))
    parser.add_argument("--work-dir", type=Path, help="Export aggregate counts from the replay checkpoints")
    args = parser.parse_args()

    procedure = (ROOT / "config/prereg-addendum-dispatch-cq.yaml").read_bytes()
    study = yaml.safe_load(procedure)
    calibration = (ROOT / study["calibration_study"]).read_bytes()
    bootstrap = load_accept_prereg()["bootstrap"]
    if args.work_dir:
        prereg = (ROOT / "config/prereg.yaml").read_bytes()
        signature = hashlib.sha256(procedure + calibration + prereg).hexdigest()
        counts = collect_counts(args.work_dir, study["review_fraction"], signature)
    else:
        counts = pd.read_csv(args.decisions, parse_dates=["decision_ts"])
    seed = yaml.safe_load(calibration)["calibration"]["model_seed"]
    pooled = verify_report(counts, study, seed, bootstrap)
    print(f"Published report matched | {len(counts)} decisions | {pooled['days']} days | selected {pooled['selected']}")
    print_sensitivity(counts, bootstrap)

    if args.work_dir:
        with args.decisions.open("x", encoding="utf-8", newline="") as output:
            counts.to_csv(output, index=False, lineterminator="\n")


if __name__ == "__main__":
    main()
