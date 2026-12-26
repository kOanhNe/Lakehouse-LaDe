"""Visualize recorded metrics and native LightGBM TreeSHAP on a reproducible F3 sample."""
import argparse
import json
from pathlib import Path

import lightgbm as lgb
import matplotlib
import numpy as np
import pandas as pd

matplotlib.use("Agg")
import matplotlib.pyplot as plt

from eta.artifacts import digest, inputs

LABELS = {
    "median": "Trung vị vùng × 4 giờ", "linear": "Hồi quy tuyến tính",
    "forest": "Random Forest", "lightgbm": "LightGBM L2",
    "quantile_raw": "LightGBM P50 gốc", "quantile": "P50 sau sắp xếp",
}
COLORS = ["#74868e", "#405b86", "#198675", "#b86928", "#8c5595", "#23619d"]


def save(fig, path):
    fig.tight_layout(pad=1.5)
    fig.savefig(path, dpi=190, bbox_inches="tight")
    plt.close(fig)


def bar_chart(frame, title, path):
    ordered = frame.set_index("configuration").loc[list(LABELS)]
    fig, axes = plt.subplots(ncols=2, figsize=(9.8, 3.6), sharey=True)
    for ax, field, label in zip(axes, ["mae", "acc30_pct"], ["MAE (phút) ↓", "ACC@30 (%) ↑"]):
        bars = ax.barh(list(LABELS.values()), ordered[field], color=COLORS, height=.56)
        ax.bar_label(bars, labels=[f"{v:.2f}".replace(".", ",") for v in ordered[field]], padding=4)
        ax.set_xlim(0, ordered[field].max()*1.25)
        ax.spines[:].set_visible(False)
        ax.tick_params(length=0)
        ax.set_xlabel(label)
    axes[0].invert_yaxis()
    fig.suptitle(title, weight="bold")
    save(fig, path)


def render(output):
    f3 = output / "F3"
    results = pd.read_csv(f3 / "metrics.csv")
    n = int(results.n.iloc[0])
    bar_chart(results, f"So sánh dự báo thời lượng tại lúc nhận · F3 · {n:,} đơn".replace(",", "."),
              output / "f3.png")
    if (output / "pooled.csv").is_file():
        pooled = pd.read_csv(output / "pooled.csv")
        bar_chart(pooled, f"Gộp sai số từng đơn · F1–F4 · {int(pooled.n.iloc[0]):,} đơn".replace(",", "."),
                  output / "pooled.png")
        table = pd.concat([pd.read_csv(output / fold / "metrics.csv") for fold in ["F1", "F2", "F3", "F4"]])
        fig, ax = plt.subplots(figsize=(8, 3.8))
        for name, color in zip(LABELS, COLORS):
            v = table.loc[table.configuration.eq(name)]
            ax.plot(v.fold, v.mae, marker="o", label=LABELS[name], color=color,
                    linestyle=":" if name == "quantile_raw" else "-")
        ax.legend(loc="center left", bbox_to_anchor=(1, .5), frameon=False)
        ax.spines[["right", "top"]].set_visible(False)
        ax.set_ylabel("MAE (phút)")
        ax.set_title("Bốn cửa sổ lịch sử · mỗi kỳ huấn luyện lại từ đầu")
        save(fig, output / "rolling.png")


def explain(output):
    f3 = output / "F3"
    meta = json.loads((f3 / "summary.json").read_text(encoding="utf-8"))
    if digest(f3 / "lightgbm.txt") != meta["models"]["lightgbm.txt"]:
        raise ValueError("LightGBM model checksum mismatch")
    model = lgb.Booster(model_file=str(f3 / "lightgbm.txt"))
    frame = pd.read_csv(f3 / "state.csv", dtype={"order_id": "string"}, float_precision="round_trip")
    sample = frame.sample(min(1000, len(frame)), random_state=meta["seed"])
    x = inputs(sample, meta["features"], meta["medians"])
    values = model.predict(x, pred_contrib=True, num_threads=1)
    np.testing.assert_allclose(values.sum(axis=1), model.predict(x, num_threads=1), atol=1e-8, rtol=0)
    shap = pd.DataFrame(values, columns=[*meta["features"], "expected_value"])
    shap.insert(0, "order_id", sample.order_id.to_numpy())
    shap.to_csv(output / "tree_shap.csv", index=False)
    importance = shap[meta["features"]].abs().mean().sort_values(ascending=False)
    importance.rename("mean_abs_shap_min").to_csv(output / "tree_shap_summary.csv", index_label="feature")
    fig, ax = plt.subplots(figsize=(8, 4))
    bars = importance.head(8).sort_values().plot.barh(ax=ax, color="#23619d", width=.6)
    ax.bar_label(bars.containers[0], fmt="%.2f", padding=4)
    ax.spines[:].set_visible(False)
    ax.set_xlim(0, importance.max() * 1.18)
    ax.tick_params(length=0)
    ax.set_title(f"TreeSHAP · LightGBM L2 · mẫu {len(x)} lượt nhận F3")
    ax.set_xlabel("Trung bình trị tuyệt đối của đóng góp vào dự báo gốc (phút)")
    save(fig, output / "tree_shap.png")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--shap", action="store_true")
    args = parser.parse_args()
    render(args.output)
    if args.shap:
        explain(args.output)
