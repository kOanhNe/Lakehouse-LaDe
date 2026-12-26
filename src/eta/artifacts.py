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


def design(x):
    return np.column_stack((np.ones(len(x)), x.to_numpy(dtype=float)))


def fit_linear(x, y):
    coef, _, rank, singular = np.linalg.lstsq(design(x), np.asarray(y, float), rcond=None)
    return {"coef": coef.tolist(), "rank": int(rank), "columns": len(coef),
            "condition": float(singular[0] / singular[-1]) if singular[-1] > 0 else None}


def save_forest(model, path):
    # No pickle. Each tree stores local indices into five parallel arrays.
    arrays = {}
    for i, estimator in enumerate(model.estimators_):
        tree = estimator.tree_
        for attr in ("children_left", "children_right", "feature", "threshold"):
            arrays[f"{attr}_{i}"] = getattr(tree, attr)
        arrays[f"value_{i}"] = tree.value[:, 0, 0]
    np.savez_compressed(path, **arrays)


def predict_forest(x, path):
    # Match sklearn's float32 feature comparison and float64 leaf values.
    values = x.to_numpy(dtype=np.float32)
    total = np.zeros(len(x))
    with np.load(path, allow_pickle=False) as trees:
        count = len(trees.files) // 5
        for i in range(count):
            left, right, col, threshold, leaf = (
                trees[f"{key}_{i}"] for key in ("children_left", "children_right", "feature", "threshold", "value")
            )
            node = np.zeros(len(x), dtype=int)
            for _ in range(len(left)):
                rows = np.flatnonzero(left[node] != -1)
                if not len(rows):
                    break
                parent = node[rows]
                go_left = values[rows, col[parent]] <= threshold[parent]
                node[rows] = np.where(go_left, left[parent], right[parent])
            else:
                raise ValueError("Invalid forest edges")
            total += leaf[node]
    return total / count


def forecast_interval(q, correction):
    p = EtaIntervalCalibration(**correction).predict(q)
    return {"quantile_raw": np.maximum(q[:, 1], 0), "quantile": p.p50_minutes.to_numpy(),
            "lower": p.lower_80_minutes.to_numpy(), "upper": p.upper_80_minutes.to_numpy()}


def infer(model_dir: Path, features: pd.DataFrame) -> pd.DataFrame:
    """Read only a trusted local publication. Return predictions with the caller's index."""
    root = Path(model_dir)
    meta = json.loads((root / "summary.json").read_text(encoding="utf-8"))
    for file in ("median.json", "linear.json", "forest.npz", "lightgbm.txt", "p10.txt", "p50.txt", "p90.txt"):
        if digest(root / file) != meta["models"][file]:
            raise ValueError(f"Model checksum mismatch for {file}")
    x = inputs(features, meta["features"], meta["medians"])
    median = json.loads((root / "median.json").read_text(encoding="utf-8"))
    linear = json.loads((root / "linear.json").read_text(encoding="utf-8"))

    def predict(name):
        model = lgb.Booster(model_file=str(root / f"{name}.txt"))
        if model.feature_name() != list(x):
            raise ValueError("LightGBM feature order mismatch")
        return model.predict(x, num_threads=1)

    q = np.column_stack([predict(name) for name in ("p10", "p50", "p90")])
    return pd.DataFrame({
        "median": predict_median(x, median),
        "linear": np.maximum(0, design(x) @ np.asarray(linear["coef"])),
        "forest": np.maximum(0, predict_forest(x, root / "forest.npz")),
        "lightgbm": np.maximum(0, predict("lightgbm")),
        **forecast_interval(q, meta["calibration"]),
    }, index=features.index)
