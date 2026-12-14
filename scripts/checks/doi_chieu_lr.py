"""Tái lập Bảng 4.8 trên một tập mã đơn, từ CSV và model của run_eta_v3."""
import argparse
import hashlib
import json
from pathlib import Path

import numpy as np
import pandas as pd
import yaml

from eta.dataset import TARGET, build_acceptance_spine, fixed_acceptance_windows, read_lade_csv
from eta.intervals import AcceptEtaIntervalModel
from eta.metrics import accept_eta_metrics
from lakehouse import PROJECT_ROOT
from scripts.experiments.run_eta_v3 import STUDY_PATH, region_hour_median


def linear_predictions(train, candidates, features):
    """OLS với hệ số chặn, điền khuyết bằng trung vị tập fit, chặn dự báo âm."""
    medians = train[features].median()

    def design(data):
        values = data[features].fillna(medians).to_numpy(dtype=float)
        if not np.isfinite(values).all():
            raise ValueError("Không đủ dữ liệu để điền khuyết từ tập fit")
        return np.column_stack((np.ones(len(values)), values))

    coef, _, rank, _ = np.linalg.lstsq(design(train), train[TARGET].to_numpy(float), rcond=None)
    return np.maximum(0, design(candidates) @ coef), int(rank)


def align_predictions(expected, recorded):
    """Kiểm tra cả ứng viên chưa có nhãn trước khi dùng mặt nạ chấm chung."""
    def indexed(frame):
        keys = frame.order_id.astype("string")
        if keys.isna().any() or keys.str.strip().eq("").any():
            raise ValueError("Thiếu mã đơn")
        return frame.assign(order_id=keys).set_index("order_id", verify_integrity=True).sort_index()

    left, right = indexed(expected), indexed(recorded)
    if not left.index.equals(right.index):
        raise ValueError(f"Sai mã đơn, chênh {len(left.index.symmetric_difference(right.index))} mã")
    pd.testing.assert_series_equal(left.query_ts, right.query_ts)
    for col in (TARGET, "p50_minutes", "region_hour_p50_minutes"):
        np.testing.assert_allclose(left[col].to_numpy(float), right[col].to_numpy(float),
                                   atol=1e-8, rtol=0, equal_nan=True, err_msg=col)


def sha(path):
    with path.open("rb") as file:
        return hashlib.file_digest(file, "sha256").hexdigest()


def compare(source, models):
    study = yaml.safe_load(STUDY_PATH.read_text(encoding="utf-8"))
    summary = json.loads((models / "summary.json").read_text(encoding="utf-8"))
    if not sha(source) == study["data"]["sha256"] == summary["source_sha256"]:
        raise ValueError("CSV không khớp với cấu hình và lần huấn luyện")
    if sha(STUDY_PATH) != summary["study_sha256"]:
        raise ValueError("Cấu hình đã thay đổi")
    model = AcceptEtaIntervalModel.load(models / "eta_model.json")
    features = study["features"]
    windows = {k: pd.Timestamp(v) for k, v in study["windows"].items()}
    if (features != list(model.medians.index) or not model.close_zero_duration
            or model.available_from != windows["score_start"] or model.seed != study["model"]["seed"]):
        raise ValueError("Model không khớp với cửa sổ hoặc đặc trưng đã đăng ký")
    events = read_lade_csv(source, year=study["data"]["year"])
    queries, labels = build_acceptance_spine(events)
    train, early, conformal, window = fixed_acceptance_windows(queries, labels, **windows)
    for part, cutoff in zip((train, early, conformal), ("fit_end", "tuning_end", "score_start")):
        if not part.order_id.map(labels.delivery_ts).lt(windows[cutoff]).all():
            raise ValueError(f"Nhãn chưa khả dụng trước {cutoff}")
    np.testing.assert_allclose(train[features].median().to_numpy(float), model.medians.to_numpy(float))
    predictions = window[["order_id", "query_ts"]].copy()
    predictions["region_hour_p50_minutes"] = region_hour_median(train, window)
    predictions["lr_minutes"], rank = linear_predictions(train, window, features)
    predictions["p50_minutes"] = model.predict(window[features]).p50_minutes.to_numpy()
    raw = model.boosters[1].predict(window[features].fillna(model.medians), num_threads=1)
    predictions["raw_median"] = raw
    methods = ["region_hour_p50_minutes", "lr_minutes", "p50_minutes"]
    if not np.isfinite(predictions[methods].to_numpy()).all():
        raise ValueError("Thiếu dự báo")
    predictions = predictions.join(labels[TARGET], on="order_id", validate="one_to_one")
    recorded = pd.read_csv(models / "predictions.csv", dtype={"order_id": "string"}, parse_dates=["query_ts"])
    align_predictions(predictions, recorded)
    scored = predictions.dropna(subset=[TARGET])
    scores = {name: accept_eta_metrics(scored[TARGET], scored[name]) for name in methods}
    return {
        "source_sha256": sha(source), "model_sha256": sha(models / "eta_model.json"),
        "predictions_sha256": sha(models / "predictions.csv"),
        "scored_keys_sha256": hashlib.sha256("\n".join(sorted(scored.order_id)).encode()).hexdigest(),
        "windows": study["windows"], "features": len(features), "design_rank": rank,
        "fit": len(train), "early": len(early), "conformal": len(conformal),
        "candidates": len(window), "scored": len(scored), "unscored": len(window) - len(scored),
        "ordered_p50_changed": int((abs(scored.raw_median - scored.p50_minutes) > 1e-8).sum()),
        "raw_p50_mae": accept_eta_metrics(scored[TARGET], scored.raw_median)["mae"],
        "methods": scores,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, default=PROJECT_ROOT / "data/delivery_yt.csv")
    parser.add_argument("--models", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    result = compare(args.source, args.models)
    report = json.dumps(result, indent=2, allow_nan=False)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with args.output.open("x", encoding="utf-8") as f:
        print(report, file=f)
    print(report)
