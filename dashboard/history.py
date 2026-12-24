"""Read-only, versioned ETA snapshots. Inference takes features only."""
import hashlib
from datetime import timedelta
import json
import sys
from pathlib import Path

import numpy as np
import pandas as pd

# SHA-256 of the audited Yantai inputs, including the paired LR comparison.
RELEASE = {
    "delivery_yt.csv": "aa5bca7fdaa8c89d4ab50a2ed2b94fb09f608acc49fc1108a1a612e9c0f5a7ad",
    "eta-phase1-v3.yaml": "0f426a10753bdb7b9363911be968651fd7c6c9373ab39fa966edf7e0a7886cd7",
    "eta_model.json": "93d8fe1845dc2efda57ae80cca73fa253c81c0af98df97d4af5e0bc2e8f41867",
    "predictions.csv": "9a54704e8729141ffd6f27ea25066e163371442b38ffb7c850cd754f1f470d16",
    "summary.json": "fd80d04bf58b1bbcdb98100da5138f2a47e2a28c4739267f763ed503c05d533c",
    "results.json": "206a29e51937f0eb80bbf5f4ed26932adfc4310d420d860c5c449566e3144c34",
    "table48.json": "5bf93dc5840fbc939e99490a48ddcab4d0e351c2c55e24294bf2cc2563d57ef1",
}


class InvalidData(ValueError):
    pass


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def manifest(folder):
    path = folder / "manifest.json"
    if digest(path) != (folder / "manifest.sha256").read_text().strip():
        raise InvalidData("Sai SHA-256 của danh mục dữ liệu.")
    info = json.loads(path.read_bytes())
    if info["inputs"] != RELEASE or len(set(info["features"])) != 21:
        raise InvalidData("Bộ dữ liệu không cùng phiên bản nghiệm thu.")
    return info


def read_frame(folder, name, info):
    path = folder / name
    if digest(path) != info["files"][name]:
        raise InvalidData(f"Sai SHA-256 của {name}. Hãy kiểm tra bản dữ liệu demo.")
    state = name == "state.csv"
    df = pd.read_csv(path, dtype={"order_id":str}, float_precision="round_trip",
                     parse_dates=["query_ts"] if state else None).set_index("order_id", verify_integrity=True)
    if df.empty or len(df) != info["n"] or df.index.hasnans:
        raise InvalidData("Thiếu mã hoặc sai số đơn.")
    if state:
        if df.query_ts.isna().any() or not set(info["features"]).issubset(df):
            raise InvalidData("Thiếu thời điểm nhận hoặc đặc trưng.")
    elif not np.isfinite(df[["saved","actual"]]).all().all() or not df.actual.gt(0).all():
        raise InvalidData("Dự đoán hoặc nhãn không hợp lệ.")
    return df


def read_model(path, features):
    if digest(path) != RELEASE["eta_model.json"]:
        raise InvalidData("Sai SHA-256 của mô hình. Đã chặn suy luận.")
    src = str(Path(__file__).resolve().parents[1] / "src")
    if src not in sys.path:
        sys.path.insert(0, src)
    from eta.intervals import AcceptEtaIntervalModel
    model = AcceptEtaIntervalModel.load(path)
    if not model.close_zero_duration or list(model.medians.index) != features or len(model.boosters) != 3:
        raise InvalidData("Mô hình không khớp hợp đồng đặc trưng.")
    return model


def infer(model, state):
    if state.query_ts.min() < model.available_from:
        raise InvalidData("Đơn có trước mốc sử dụng mô hình.")
    result = model.predict(state.loc[:, model.medians.index]).p50_minutes.to_numpy()
    if not np.isfinite(result).all():
        raise InvalidData("Mô hình trả về giá trị không hợp lệ.")
    return result


def metrics(pred, actual):
    errors = (pred - actual).abs()
    return float(errors.mean()), float(100 * errors.le(30).mean())


def clock(start, minutes):
    return (start.to_pydatetime() + timedelta(minutes=int(np.floor(minutes + .5)))).strftime("%H:%M · %d/%m")

