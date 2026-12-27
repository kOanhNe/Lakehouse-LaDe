"""Compare the two ETA methods across the historical folds."""
import argparse
from pathlib import Path

import matplotlib
import pandas as pd

matplotlib.use("Agg")
import matplotlib.pyplot as plt

LABELS = {"median": "Trung vị vùng × 4 giờ", "quantile": "LightGBM phân vị"}
COLORS = ["#74868e", "#23619d"]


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
            ax.plot(v.fold, v.mae, marker="o", label=LABELS[name], color=color)
        ax.legend(loc="center left", bbox_to_anchor=(1, .5), frameon=False)
        ax.spines[["right", "top"]].set_visible(False)
        ax.set_ylabel("MAE (phút)")
        ax.set_title("Bốn cửa sổ lịch sử · mỗi kỳ huấn luyện lại từ đầu")
        save(fig, output / "rolling.png")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    render(args.output)
