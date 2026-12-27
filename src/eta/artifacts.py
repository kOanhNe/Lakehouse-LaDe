"""ETA model persistence. Only numeric arrays, JSON and native LightGBM files."""
from __future__ import annotations

import hashlib
import json
from pathlib import Path

import lightgbm as lgb
import numpy as np
import pandas as pd

from .intervals import EtaIntervalCalibration


def digest(path: Path) -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def write_json(path, payload):
    path.write_text(json.dumps(payload, indent=2, ensure_ascii=False, allow_nan=False) + "\n", encoding="utf-8")


def inputs(frame, features, medians):
    if not frame.columns.is_unique or list(medians) != features:
        raise ValueError("Unexpected feature schema")
    out = frame.loc[:, features].astype(float).fillna(medians)
    if not np.isfinite(out.to_numpy()).all():
        raise ValueError("Invalid input or missing fit median")
    return out


def fit_median(x, y):
    by = [x.candidate_region_id, x.accept_hour.floordiv(4)]
    stats = y.groupby(by).agg(["median", "size"])
    return {"global": float(y.median()), "groups": [
        [float(r), float(h), float(m)] for (r, h), m in stats.loc[stats["size"] >= 30, "median"].items()
    ]}


def predict_median(x, model):
    table = {(r, h): m for r, h, m in model["groups"]}
    return np.array([table.get(key, model["global"]) for key in zip(x.candidate_region_id, x.accept_hour // 4)])


def forecast_interval(q, correction):
    p = EtaIntervalCalibration(**correction).predict(q)
    return {"quantile": p.p50_minutes.to_numpy(),
            "lower": p.lower_80_minutes.to_numpy(), "upper": p.upper_80_minutes.to_numpy()}


def infer(model_dir: Path, features: pd.DataFrame) -> pd.DataFrame:
    """Read only a trusted local publication. Return predictions with the caller's index."""
    root = Path(model_dir)
    meta = json.loads((root / "summary.json").read_text(encoding="utf-8"))
    files = {"median.json", "p10.txt", "p50.txt", "p90.txt"}
    legacy = meta["settings"]["version"] == "tlcn-eta-1"
    if legacy:
        files.update({"forest.npz", "lightgbm.txt", "linear.json"})
    if set(meta["models"]) != files:
        raise ValueError("Unexpected model set")
    for file in files:
        if digest(root / file) != meta["models"][file]:
            raise ValueError(f"Model checksum mismatch for {file}")
    x = inputs(features, meta["features"], meta["medians"])
    median = json.loads((root / "median.json").read_text(encoding="utf-8"))

    def predict(name):
        model = lgb.Booster(model_file=str(root / f"{name}.txt"))
        if model.feature_name() != list(x):
            raise ValueError("LightGBM feature order mismatch")
        return model.predict(x, num_threads=1)

    q = np.column_stack([predict(name) for name in ("p10", "p50", "p90")])
    extra = {}
    if legacy:
        from .legacy import extra_predictions
        extra = extra_predictions(root, x, q, predict)
    return pd.DataFrame({
        "median": predict_median(x, median),
        **extra,
        **forecast_interval(q, meta["calibration"]),
    }, index=features.index)
