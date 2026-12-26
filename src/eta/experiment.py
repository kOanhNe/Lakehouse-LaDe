"""Train and compare ETA on observed events, with fixed time boundaries and no historical model input."""
from __future__ import annotations

import hashlib
import importlib.metadata
import os
import platform
import threading
import time
from dataclasses import asdict
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

import lightgbm as lgb
import numpy as np
import pandas as pd
import psutil
import yaml
from sklearn.ensemble import RandomForestRegressor
from sklearn.model_selection import ParameterSampler
from threadpoolctl import threadpool_limits

from .artifacts import (
    design, digest, fit_linear, fit_median, forecast_interval, infer, inputs, predict_median,
    save_forest, write_json,
)
from .dataset import FEATURES, TARGET, build_acceptance_spine, fixed_acceptance_windows, parse_lade_frame
from .intervals import QUANTILE_LEVELS, EtaIntervalCalibration

ROOT = Path(__file__).resolve().parents[2]
CONFIG = ROOT / "config/eta.yaml"
METHODS = {"median": "Historical Median", "linear": "Linear Regression", "forest": "Random Forest",
           "lightgbm": "LightGBM", "quantile_raw": "LightGBM", "quantile": "LightGBM"}
BASE = ["accept_hour", "candidate_region_id", "candidate_aoi_type", "accept_to_stop_km"]
ABLATION = {"q4": BASE, "q6": BASE + ["pending_order_count", "courier_avg_min"]}


class Measure:
    """Wall time and sampled total process RSS in MiB, including shared inputs."""

    def __enter__(self):
        self.process = psutil.Process()
        self.peak = 0
        self.stop = threading.Event()
        self.worker = threading.Thread(target=self.sample, daemon=True)
        self.worker.start()
        self.t0 = time.perf_counter()
        return self

    def sample(self):
        while True:
            self.peak = max(self.peak, self.process.memory_info().rss / (1 << 20))
            if self.stop.wait(.025):
                break

    def __exit__(self, *args):
        self.seconds = time.perf_counter() - self.t0
        self.stop.set()
        self.worker.join()
        self.peak = max(self.peak, self.process.memory_info().rss / (1 << 20))


def scores(actual, predicted):
    err = np.abs(np.asarray(actual, float) - np.asarray(predicted, float))
    if not len(err) or not np.isfinite(err).all():
        raise ValueError("Expected finite evaluation rows")
    return {"n": len(err), "mae": float(err.mean()), "rmse": float(np.sqrt(np.mean(err**2))),
            "medae": float(np.median(err)), "acc30_pct": float(100 * np.mean(err <= 30)),
            "acc60_pct": float(100 * np.mean(err <= 60))}


def partition(queries, labels, start):
    t = pd.Timestamp(start)
    dates = dict(fit_end=t-pd.Timedelta(days=14), tuning_end=t-pd.Timedelta(days=7),
                 score_start=t, score_end_exclusive=t+pd.Timedelta(days=12))
    frames = fixed_acceptance_windows(queries, labels, **dates)
    for part, cutoff in zip(frames, list(dates.values())[:3]):
        if not (part.order_id.map(labels.delivery_ts).lt(cutoff) & part.query_ts.lt(cutoff)).all():
            raise ValueError("Label or acceptance outside its partition")
    return frames, {k: v.date().isoformat() for k, v in dates.items()}


def priority(stats, name):
    return stats["mae"], -stats["acc30_pct"], name


def train_booster(x, y, vx, vy, seed, params, quantile=None):
    custom = dict(objective="regression", metric="l1", deterministic=True, force_row_wise=True,
                  n_jobs=1, verbosity=-1)
    if quantile is not None:
        custom.update(objective="quantile", alpha=quantile)
    custom.update(params)
    learner = lgb.LGBMRegressor(random_state=seed, bagging_seed=seed, feature_fraction_seed=seed,
                                data_random_seed=seed, **custom)
    learner.fit(x, y, eval_set=[(vx, vy)], callbacks=[lgb.early_stopping(100, verbose=False)])
    return learner.booster_


def tune(name, x, y, vx, vy, config, jobs, record):
    spec = config[name]
    seed = config["seed"]
    trials = ParameterSampler(spec["space"], n_iter=spec["trials"], random_state=seed)
    best = None
    for i, params in enumerate(trials):
        with Measure() as timer:
            if name == "forest":
                estimator = RandomForestRegressor(random_state=seed, n_jobs=jobs, **params).fit(x, y)
            else:
                estimator = train_booster(x, y, vx, vy, seed, params)
        prediction = estimator.predict(vx) if name == "forest" else estimator.predict(vx, num_threads=1)
        metrics = scores(vy, np.maximum(0, prediction))
        stats = dict(configuration=name, trial=i, seed=seed, parameters=params,
                     trees=len(estimator.estimators_) if name == "forest" else estimator.num_trees(),
                     train_s=timer.seconds, peak_rss_mb=timer.peak, **metrics)
        record.append(stats)
        if best is None or priority(metrics, i) < priority(best[1], best[1]["trial"]):
            best = estimator, stats
        print(name, i + 1, "validation MAE", round(metrics["mae"], 5), flush=True)
    return best


def fit_quantiles(x, y, vx, vy, config, dest):
    models, timings = [], {}
    for level, name in zip(QUANTILE_LEVELS, ("p10", "p50", "p90")):
        with Measure() as timer:
            model = train_booster(x, y, vx, vy, config["seed"], config["quantile"], level)
        model.save_model(str(dest / f"{name}.txt"))
        timings[name] = dict(trees=model.num_trees(), train_s=timer.seconds, peak_rss_mb=timer.peak)
        models.append(model)
        print(name, timings[name], flush=True)
    return models, timings


def quantiles(models, x):
    return np.column_stack([model.predict(x, num_threads=1) for model in models])


def fingerprint(frame):
    hashed = pd.util.hash_pandas_object(frame, index=False).to_numpy()
    return hashlib.sha256(hashed.tobytes()).hexdigest()


def settings():
    config = yaml.safe_load(CONFIG.read_text(encoding="utf-8"))
    if config["features"] != FEATURES:
        raise ValueError("Feature order differs from contract")
    if config["selection"] != ["validation_mae", "negative_validation_acc30_pct", "configuration"]:
        raise ValueError("Unknown selection rule")
    return config


def train(raw: pd.DataFrame, output: Path):
    """Batch F3. Source checksum is supplied by the validated Bronze reader."""
    config = settings()
    if raw.attrs.get("source_sha256") != config["source_sha256"]:
        raise ValueError("Missing or unexpected verified source SHA256")
    q, labels = build_acceptance_spine(parse_lade_frame(raw))
    return run_fold(q, labels, output, config, "F3")


def run_fold(queries, labels, output, config, fold, *, ablation=None):
    output = Path(output)
    output.mkdir(parents=True, exist_ok=True)
    if any(output.iterdir()):
        raise FileExistsError("Choose an empty output directory")
    physical = psutil.virtual_memory()
    cpu = len(os.sched_getaffinity(0)) if hasattr(os, "sched_getaffinity") else os.cpu_count() or 1
    jobs = min(cpu, 2 if physical.available > (2 << 30) else 1)
    features = ABLATION[ablation] if ablation else config["features"]
    (fit, val, cal, candidates), cuts = partition(queries, labels, config["starts"][fold])
    metadata = {
        "experiment_id": f"{fold}-{uuid4().hex}", "configuration": ablation or "full",
        "started": datetime.now(timezone.utc).isoformat(), "fold": fold, "windows": cuts,
        "settings": config, "seed": config["seed"], "source_sha256": config["source_sha256"],
        "features": features, "dtype": "float64", "medians": fit[features].astype(float).median().to_dict(),
        "rows": {"fit": len(fit), "validation": len(val), "calibration": len(cal), "candidates": len(candidates)},
        "training_fingerprint": fingerprint(fit[["order_id", "query_ts", *features, TARGET]]),
        "code_sha256": {f.name: digest(f) for f in [CONFIG, ROOT / "config/schema.yaml",
                        *sorted(Path(__file__).parent.glob("*.py"))]},
        "environment": {"platform": platform.platform(), "python": platform.python_version(),
                        **{p: importlib.metadata.version(p) for p in
                           ("numpy", "pandas", "scipy", "lightgbm", "scikit-learn", "psutil", "PyYAML")}},
        "resources": {"cpus": cpu, "total_bytes": physical.total, "available_bytes": physical.available,
                      "forest_jobs": jobs},
    }
    print(fold, ablation, metadata["rows"], metadata["resources"], flush=True)
    with threadpool_limits(limits=1):
        return fit_compare(fit, val, cal, candidates, labels, metadata, output, ablation)


def fit_compare(fit, val, cal, candidates, labels, meta, dest, ablation):
    features = meta["features"]
    config = meta["settings"]
    x, vx, cx, sx = (inputs(part, features, meta["medians"]) for part in (fit, val, cal, candidates))
    y, vy = fit[TARGET], val[TARGET]
    val_predictions, predictions, costs, importance, trials = {}, {}, {}, [], []

    def register(name, validation, predict, train_s, peak, files):
        val_predictions[name] = np.maximum(0, validation)
        with Measure() as timer:
            predictions[name] = np.maximum(0, predict())
        costs[name] = dict(train_s=train_s, infer_s=timer.seconds, peak_rss_mb=max(timer.peak, peak),
                           model_bytes=sum((dest / f).stat().st_size for f in files))

    if not ablation:
        with Measure() as timer:
            median = fit_median(x, y)
        write_json(dest / "median.json", median)
        register("median", predict_median(vx, median), lambda: predict_median(sx, median),
                 timer.seconds, timer.peak, ["median.json"])
        with Measure() as timer:
            linear = fit_linear(x, y)
        write_json(dest / "linear.json", linear)
        meta["linear"] = linear
        coef = np.asarray(linear["coef"])
        register("linear", design(vx) @ coef, lambda: design(sx) @ coef,
                 timer.seconds, timer.peak, ["linear.json"])
        rf, meta["forest"] = tune("forest", x, y, vx, vy, config, meta["resources"]["forest_jobs"], trials)
        save_forest(rf, dest / "forest.npz")
        register("forest", rf.predict(vx), lambda: rf.predict(sx),
                 meta["forest"]["train_s"], meta["forest"]["peak_rss_mb"], ["forest.npz"])
        importance.extend(dict(configuration="forest", feature=f, importance=float(v))
                          for f, v in zip(features, rf.feature_importances_))
        del rf
        l2, meta["lightgbm"] = tune("lightgbm", x, y, vx, vy, config, 1, trials)
        l2.save_model(str(dest / "lightgbm.txt"))
        register("lightgbm", l2.predict(vx, num_threads=1), lambda: l2.predict(sx, num_threads=1),
                 meta["lightgbm"]["train_s"], meta["lightgbm"]["peak_rss_mb"], ["lightgbm.txt"])
        importance.extend(dict(configuration="lightgbm", feature=f, importance=float(v))
                          for f, v in zip(features, l2.feature_importance(importance_type="gain")))
        write_json(dest / "trials.json", trials)

    boosters, times = fit_quantiles(x, y, vx, vy, config, dest)
    meta["quantiles"] = times
    vq = quantiles(boosters, vx)
    val_predictions["quantile"] = np.median(np.maximum(vq, 0), axis=1)
    if not ablation:
        register("quantile_raw", vq[:, 1], lambda: boosters[1].predict(sx, num_threads=1),
                 times["p50"]["train_s"], times["p50"]["peak_rss_mb"], ["p50.txt"])

    # Freeze the point winner before any calibration or evaluation labels are read.
    validation = {name: scores(vy, pred) for name, pred in val_predictions.items()}
    meta["validation"] = validation
    meta["winner"] = min(validation, key=lambda k: priority(validation[k], k))
    with Measure() as fit_timer:
        meta["calibration"] = asdict(EtaIntervalCalibration.fit(cal[TARGET].to_numpy(), quantiles(boosters, cx)))
    with Measure() as timer:
        q = quantiles(boosters, sx)
        interval = forecast_interval(q, meta["calibration"])
        predictions["quantile"] = interval["quantile"]
    costs["quantile"] = dict(train_s=sum(t["train_s"] for t in times.values()) + fit_timer.seconds,
                             infer_s=timer.seconds,
                             peak_rss_mb=max(timer.peak, fit_timer.peak, *(t["peak_rss_mb"] for t in times.values())),
                             model_bytes=sum((dest / f"{key}.txt").stat().st_size for key in times))
    importance.extend(dict(configuration="quantile", feature=f, importance=float(v))
                      for f, v in zip(features, boosters[1].feature_importance(importance_type="gain")))
    pd.DataFrame(importance).to_csv(dest / "importance.csv", index=False)
    meta["models"] = {f.name: digest(f) for f in sorted(dest.iterdir())
                      if f.suffix in (".txt", ".npz") or f.name in ("median.json", "linear.json")}
    state = candidates[["order_id", "query_ts", "courier_id", *features]]
    state.to_csv(dest / "state.csv", index=False)
    record_scores(state, labels, predictions, interval, q, meta, dest, costs)
    meta["finished"] = datetime.now(timezone.utc).isoformat()
    write_json(dest / "summary.json", meta)
    if not ablation:
        restored = infer(dest, pd.read_csv(dest / "state.csv", float_precision="round_trip"))
        for name, expected in {**predictions, **interval}.items():
            np.testing.assert_allclose(restored[name], expected, atol=1e-8, rtol=0, err_msg=name)
    return meta


def record_scores(state, labels, predictions, interval, q, meta, dest, costs):
    actual = state.order_id.map(labels[TARGET]).to_numpy(float)
    keep = np.isfinite(actual) & (actual > 0)
    meta["rows"]["evaluation"] = int(keep.sum())
    y = actual[keep]
    low, high = interval["lower"][keep], interval["upper"][keep]
    meta["interval"] = {
        "coverage_pct": float(100 * np.mean((y >= low) & (y <= high))),
        "width_min": float(np.mean(high - low)),
        "crossing_raw_pct": float(100 * np.mean((np.diff(q[keep], axis=1) < 0).any(axis=1))),
        "crossing_ordered_pct": float(100 * np.mean((np.diff(np.sort(np.maximum(q[keep], 0)), axis=1) < 0).any(axis=1))),
    }
    pd.DataFrame(q, columns=["raw_p10", "raw_p50", "raw_p90"]).assign(
        order_id=state.order_id.to_numpy()).to_csv(dest / "quantiles.csv", index=False)
    groups = {
        "region": state.candidate_region_id.to_numpy(),
        "accept_hour": state.query_ts.dt.hour.to_numpy(),
        "cross_day": state.query_ts.dt.date.ne(state.order_id.map(labels.delivery_ts).dt.date).to_numpy(),
        "over_24h": actual > 1440,
    }
    metrics, slices = [], []
    for i, (name, pred) in enumerate(predictions.items()):
        if not np.isfinite(pred).all() or (pred < 0).any():
            raise ValueError(f"Invalid {name} predictions")
        tag = dict(experiment_id=meta["experiment_id"], algorithm=METHODS[name], configuration=name,
                   fold=meta["fold"], seed=meta["seed"])
        frame = pd.DataFrame(dict(**tag, order_id=state.order_id, accept_ts=state.query_ts,
                                  actual_minutes=actual, predicted_minutes=pred,
                                  absolute_error=np.abs(pred - actual), evaluation_eligible=keep,
                                  lower=interval["lower"] if name == "quantile" else np.nan,
                                  upper=interval["upper"] if name == "quantile" else np.nan))
        frame.to_csv(dest / "predictions.csv", mode="a", header=i == 0, index=False)
        metrics.append({**tag, **scores(y, pred[keep]), **costs[name]})
        for key, values in groups.items():
            for label in np.unique(values[keep]):
                rows = keep & (values == label)
                slices.append({"configuration": name, "slice": key, "group": label,
                               **scores(actual[rows], pred[rows]), "total_absolute_error": np.abs(
                                   actual[rows] - pred[rows]).sum()})
    meta["metrics"] = metrics
    pd.DataFrame(metrics).to_csv(dest / "metrics.csv", index=False)
    pd.DataFrame(slices).to_csv(dest / "slices.csv", index=False)
