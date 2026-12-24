"""Build the local, read-only ETA teaching snapshot. Run as a module from the repo root."""
import argparse
import hashlib
import json
from pathlib import Path

import numpy as np
import pandas as pd
import yaml

from dashboard.history import digest, metrics, read_model, RELEASE
from eta.dataset import TARGET, build_acceptance_spine, fixed_acceptance_windows, read_lade_csv
from scripts.experiments.run_eta_v3 import STUDY_PATH, region_hour_median

ROOT = Path(__file__).resolve().parents[2]
REPORT = ROOT / "reports/tlcn"
P50 = ROOT / "reports/tlcn-runs/p50"
EDIT = REPORT / "chinh-ly-20261218"


def require(condition, message):
    if not condition:
        raise ValueError(message)


def build(destination):
    paths = [ROOT / "data/delivery_yt.csv", STUDY_PATH, P50 / "eta_model.json",
             P50 / "predictions.csv", P50 / "summary.json", EDIT / "ablation/results.json",
             EDIT / "table48.json"]
    hashes = {p.name: digest(p) for p in paths}
    require(hashes == RELEASE, "Input differs from the audited TLCN release")
    source, config, model_file, predictions, summary, ablation, comparison = paths
    cfg = yaml.safe_load(config.read_bytes())
    s, ab, lr = [json.loads(p.read_bytes()) for p in (summary, ablation, comparison)]
    require(s["source_sha256"] == cfg["data"]["sha256"] == hashes[source.name] == lr["source_sha256"]
            and s["study_sha256"] == hashes[config.name] and lr["windows"] == cfg["windows"]
            and lr["model_sha256"] == hashes[model_file.name]
            and lr["predictions_sha256"] == hashes[predictions.name], "Version mismatch")
    cuts = {k: pd.Timestamp(v) for k, v in cfg["windows"].items()}
    features = cfg["features"]
    model = read_model(model_file, features)
    require(model.available_from == cuts["score_start"] and model.seed == s["seed"] == cfg["model"]["seed"],
            "Model window or seed mismatch")
    events = read_lade_csv(source, year=cfg["data"]["year"])
    queries, labels = build_acceptance_spine(events)
    parts = fixed_acceptance_windows(queries, labels, **cuts)
    train, early, cal, candidates = parts
    require([len(x) for x in parts] == [s[k] for k in ("fit","early_stopping","conformal","score_queries")],
            "Partition size mismatch")
    for frame, key in zip(parts, ("fit_end", "tuning_end", "score_start")):
        require(frame.order_id.map(labels.delivery_ts).lt(cuts[key]).all(), "Late training label")
    np.testing.assert_allclose(model.medians.to_numpy(float), train[features].median().to_numpy(float))
    v = candidates.set_index("order_id", verify_integrity=True).sort_index()
    p = pd.read_csv(predictions, dtype={"order_id": str}, parse_dates=["query_ts"],
                    float_precision="round_trip").set_index("order_id", verify_integrity=True).sort_index()
    require(v.index.equals(p.index) and v.query_ts.eq(p.query_ts).all(), "ID or timestamp mismatch")
    raw = events.set_index("order_id", verify_integrity=True).loc[v.index]
    y = (raw.delivery_ts - raw.accept_ts).dt.total_seconds() / 60
    np.testing.assert_array_equal(y.where(y > 0).to_numpy(float), p[TARGET].to_numpy(float))
    require(raw.accept_ts.eq(v.query_ts).all(), "Source time mismatch")
    base = region_hour_median(train, v)
    np.testing.assert_array_equal(base, p.region_hour_p50_minutes)
    counts = train.groupby(["candidate_region_id", train.accept_hour // 4]).size()
    groups = pd.MultiIndex.from_arrays([raw.region_id, raw.accept_ts.dt.hour // 4])
    state = v[["query_ts", "courier_id", *features]].copy()
    state["group_n"] = counts.reindex(groups, fill_value=0).to_numpy()
    state["baseline"] = base
    state["fallback"] = state.group_n < 30
    scored = p.index[p[TARGET].notna()]
    require(len(scored) == s["scored_labels"] == lr["scored"] and
            hashlib.sha256("\n".join(scored).encode()).hexdigest() == lr["scored_keys_sha256"], "Cohort mismatch")
    state = state.loc[scored]
    answers = pd.DataFrame({"saved": p.p50_minutes, "actual": p[TARGET]}).loc[scored]
    require([len(x["features"]) for x in ab] == [4,6,len(features)] and ab[-1]["features"] == features
            and all(x["n"] == len(scored) for x in ab), "Ablation mismatch")
    for values,key in [(state.baseline,"region_hour"), (answers.saved,"quantile_p50")]:
        mae, acc = metrics(values, answers.actual)
        np.testing.assert_allclose([mae,acc],[s[key]["mae"],s[key]["acc30_pct"]],rtol=0,atol=1e-8)
    np.testing.assert_allclose([mae,acc],[ab[-1]["dev_mae"],ab[-1]["acc30"]],rtol=0,atol=1e-8)
    metadata = dict(inputs=hashes, features=features, medians=model.medians.to_dict(),
                    seed=model.seed, windows=cfg["windows"], n=len(scored), candidates=len(p),
                    lr=lr["methods"]["lr_minutes"], ablation=ab, max_trees=cfg["model"]["params"]["n_estimators"],
                    fit=len(train), zero=int(y.eq(0).sum()), source_n=len(events), source_zero=int(events.delivery_ts.eq(events.accept_ts).sum()))
    destination.mkdir(parents=True, exist_ok=False)
    state.to_csv(destination / "state.csv", lineterminator="\n")
    answers.to_csv(destination / "answers.csv", lineterminator="\n")
    metadata["files"] = {name:digest(destination / name) for name in ("state.csv","answers.csv")}
    meta = destination / "manifest.json"
    meta.write_text(json.dumps(metadata,indent=2,allow_nan=False),encoding="utf8")
    (destination / "manifest.sha256").write_text(digest(meta),encoding="ascii")
    for file in ("state.csv", "answers.csv", "manifest.json", "manifest.sha256"):
        (destination / file).chmod(0o444)
    print(json.dumps(dict(n=len(state), fallback=int(state.fallback.sum()), candidates=len(p),
                          files=metadata["files"], manifest=digest(meta), p50=[mae,acc])))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=REPORT / "dashboard-v2/data")
    build(parser.parse_args().output)

