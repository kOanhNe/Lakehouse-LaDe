"""Independent checker. Never imports the training package or loads its models."""
import argparse
import hashlib
import json
from pathlib import Path

import numpy as np
import pandas as pd
import yaml

ROOT = Path(__file__).resolve().parents[1]
NAMES = {"median", "linear", "forest", "lightgbm", "quantile_raw", "quantile"}


def require(condition, message):
    if not condition:
        raise ValueError(message)


def recompute(errors):
    return dict(n=len(errors), mae=errors.sum() / len(errors),
                rmse=(errors.pow(2).sum() / len(errors)) ** .5, medae=errors.median(),
                acc30_pct=100 * errors.le(30).sum() / len(errors),
                acc60_pct=100 * errors.le(60).sum() / len(errors))


def sha(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def expected_rows(raw, start):
    start = pd.Timestamp(start)
    use = raw["accept_ts"].ge(start) & raw["accept_ts"].lt(start + pd.Timedelta(days=12))
    return raw.loc[use & raw.courier_id.notna()].set_index("order_id", verify_integrity=True).sort_index()


def audit(folder, raw, cfg):
    meta = json.loads((folder / "summary.json").read_text(encoding="utf-8"))
    fold = meta["fold"]
    require(meta["source_sha256"] == cfg["source_sha256"] and meta["seed"] == cfg["seed"], "Source/seed")
    expected = expected_rows(raw, cfg["starts"][fold])
    keys = ["experiment_id", "fold", "seed", "configuration", "order_id"]
    data = pd.read_csv(folder / "predictions.csv", parse_dates=["accept_ts"], dtype={"order_id": "string"},
                       float_precision="round_trip")
    require(not data.duplicated(keys).any() and not data[keys].isna().any().any(), "Duplicate or null key")
    require(data.experiment_id.eq(meta["experiment_id"]).all() and data.fold.eq(fold).all()
            and data.seed.eq(cfg["seed"]).all(), "Run keys")
    methods = NAMES if meta["configuration"] == "full" else {"quantile"}
    require(set(data.configuration) == methods, "Unexpected configurations")
    metrics = pd.read_csv(folder / "metrics.csv").set_index("configuration", verify_integrity=True)
    require(set(metrics.index) == methods, "Missing metrics")
    positive = expected.actual_minutes.gt(0)
    by_method = {}
    for method, group in data.groupby("configuration"):
        g = group.set_index("order_id").sort_index()
        require(g.index.equals(expected.index) and g.accept_ts.eq(expected.accept_ts).all(), "Candidate mismatch")
        require(g.evaluation_eligible.eq(positive).all(), "Inconsistent eligibility")
        require(g.predicted_minutes.ge(0).all() and np.isfinite(g.predicted_minutes).all(), "Invalid prediction")
        np.testing.assert_allclose(g.actual_minutes, expected.actual_minutes.where(positive), atol=1e-10, rtol=0)
        errors = g.predicted_minutes.sub(expected.actual_minutes.where(positive)).abs()
        np.testing.assert_allclose(g.absolute_error, errors, atol=1e-10, rtol=0)
        by_method[method] = errors[positive]
        for key, value in recompute(errors[positive]).items():
            np.testing.assert_allclose(metrics.at[method, key], value, atol=1e-9, rtol=0)
        if method == "quantile":
            q = pd.read_csv(folder / "quantiles.csv", dtype={"order_id": "string"},
                            float_precision="round_trip").set_index("order_id").sort_index()
            require(q.index.equals(g.index) and (g.lower <= g.predicted_minutes).all()
                    and (g.predicted_minutes <= g.upper).all(), "Interval keys or ordering")
            np.testing.assert_allclose(g.predicted_minutes, q.clip(lower=0).median(axis=1), atol=1e-9, rtol=0)
            crossed = (q.raw_p10 > q.raw_p50) | (q.raw_p50 > q.raw_p90)
            check = {"crossing_raw_pct": 100 * crossed[positive].mean(), "crossing_ordered_pct": 0.,
                     "coverage_pct": 100 * expected.actual_minutes.between(g.lower, g.upper)[positive].mean(),
                     "width_min": (g.upper - g.lower)[positive].mean()}
            for key, value in check.items():
                np.testing.assert_allclose(meta["interval"][key], value, atol=1e-9, rtol=0)
    print(folder.name, len(expected), int(positive.sum()), "PASS")
    return pd.DataFrame(by_method)


def check(output, source, folders):
    cfg = yaml.safe_load((ROOT / "config/eta.yaml").read_text(encoding="utf-8"))
    require(sha(source) == cfg["source_sha256"], "Unexpected CSV")
    use = ["order_id", "accept_time", "delivery_time", "courier_id"]
    raw = pd.read_csv(source, usecols=use, dtype={"order_id": "string"})
    for stage in ("accept", "delivery"):
        raw[f"{stage}_ts"] = pd.to_datetime("2022-" + raw[f"{stage}_time"], format="%Y-%m-%d %H:%M:%S")
    raw["actual_minutes"] = (raw.delivery_ts - raw.accept_ts) / pd.Timedelta(minutes=1)
    parts = {fold: audit(output / fold, raw, cfg) for fold in folders}
    if set(cfg["starts"]) <= parts.keys():
        pooled = pd.concat([parts[k] for k in cfg["starts"]], verify_integrity=True)
        summary = pd.DataFrame([dict(configuration=k, **recompute(pooled[k])) for k in pooled])
        summary.to_csv(output / "pooled.csv", index=False, mode="x")
        print(summary.to_string(index=False))
    if {"q4", "q6", "F3"} <= parts.keys():
        rows = []
        for key, n in (("q4", 4), ("q6", 6), ("F3", 21)):
            require(parts[key].index.equals(parts["F3"].index), "Ablation IDs")
            rows.append(dict(features=n, **recompute(parts[key]["quantile"])))
        pd.DataFrame(rows).to_csv(output / "ablation.csv", index=False, mode="x")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, default=ROOT / "data/delivery_yt.csv")
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--folders", nargs="+", default=["F1", "F2", "F3", "F4", "q4", "q6"])
    args = parser.parse_args()
    check(args.output, args.source, args.folders)
