"""Read-only inference for archived schema v2 snapshots."""
import json
import numpy as np


def design(x):
    return np.column_stack((np.ones(len(x)), x.to_numpy(dtype=float)))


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


def extra_predictions(root, x, q, predict):
    linear = json.loads((root / "linear.json").read_text(encoding="utf-8"))
    return {
        "linear": np.maximum(0, design(x) @ np.asarray(linear["coef"])),
        "forest": np.maximum(0, predict_forest(x, root / "forest.npz")),
        "lightgbm": np.maximum(0, predict("lightgbm")),
        "quantile_raw": np.maximum(q[:, 1], 0),
    }
