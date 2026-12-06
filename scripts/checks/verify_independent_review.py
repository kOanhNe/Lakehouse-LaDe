"""Audit Yantai features and dispatch using the frozen V3 defense evidence."""

import argparse
from datetime import timedelta
from hashlib import file_digest
import json
from math import asin, ceil, cos, radians, sin, sqrt
from pathlib import Path

import numpy as np
import pandas as pd
import yaml

from eta.dataset import load_accept_prereg, read_lade_csv
from eta.features import build_observed_accept_features
from scripts.experiments.run_eta_dispatch_replay import RANKINGS, paired_intervals


def sha256(path):
    with path.open("rb") as stream:
        return file_digest(stream, "sha256").hexdigest()


def distance_km(lat1, lng1, lat2, lng2):
    coords = (lat1, lng1, lat2, lng2)
    if any(pd.isna(value) for value in coords):
        return np.nan
    for lat, lng in ((lat1, lng1), (lat2, lng2)):
        if abs(lat) > 90 or abs(lng) > 180 or (lat == 0 and lng == 0):
            return np.nan
    a = sin(radians(lat2 - lat1) / 2) ** 2
    a += cos(radians(lat1)) * cos(radians(lat2)) * sin(radians(lng2 - lng1) / 2) ** 2
    return 2 * 6371.0088 * asin(sqrt(min(1, max(0, a))))


def direct_features(events, queries):
    """Use row filters and direct means, independent of cumulative history arrays."""
    valid = events.loc[events.accept_ts.notna() & events.courier_id.notna()].copy()
    complete = valid.loc[valid.delivery_minutes.gt(0)].sort_values(["delivery_ts", "order_id"])
    gaps = complete.groupby(["courier_id", complete.delivery_ts.dt.normalize()]).delivery_ts.diff()
    complete = complete.assign(gap_minutes=gaps.dt.total_seconds() / 60, hour=complete.accept_ts.dt.hour)
    accepts = {key: group for key, group in valid.groupby("courier_id")}
    deliveries = {key: group for key, group in complete.groupby("courier_id")}
    aois = {key: group for key, group in complete.groupby("aoi_id")}
    regions = {key: group for key, group in complete.groupby(["region_id", "hour"])}
    empty = complete.iloc[:0]
    records = []
    for row in queries.itertuples(index=False):
        when = row.accept_ts
        today = when.normalize()
        week = when - timedelta(days=7)
        month = when - timedelta(days=28)
        earlier = accepts[row.courier_id]
        earlier = earlier.loc[earlier.accept_ts.lt(when)]
        closed = earlier.delivery_ts.lt(when) & earlier.delivery_minutes.ge(0)
        history = deliveries.get(row.courier_id, empty)
        history = history.loc[history.delivery_ts.lt(when)]
        recent = history.loc[history.delivery_ts.ge(week)]
        aoi = aois.get(row.aoi_id, empty)
        aoi = aoi.loc[aoi.delivery_ts.lt(when)]
        recent_aoi = aoi.loc[aoi.delivery_ts.ge(month)]
        region = regions.get((row.region_id, when.hour), empty)
        region = region.loc[region.delivery_ts.ge(month) & region.delivery_ts.lt(when)]
        idle = last_distance = np.nan
        if not history.empty:
            last = history.iloc[-1]
            idle = (when - last.delivery_ts).total_seconds() / 60
            last_distance = distance_km(row.lat, row.lng, last.lat, last.lng)
        accept_distance = np.nan
        if pd.notna(row.accept_gps_ts) and row.accept_gps_ts <= when:
            accept_distance = distance_km(row.accept_gps_lat, row.accept_gps_lng, row.lat, row.lng)
        records.append({
            "order_id": row.order_id,
            "pending_order_count": len(earlier) - int(closed.sum()),
            "completed_order_count": len(history),
            "courier_avg_min": history.delivery_minutes.mean(),
            "distance_to_last_delivery_km": last_distance,
            "candidate_lat": row.lat,
            "candidate_lng": row.lng,
            "candidate_aoi_type": row.aoi_type,
            "candidate_region_id": row.region_id,
            "accept_hour": when.hour + when.minute / 60,
            "aoi_past_avg_min": aoi.delivery_minutes.mean(),
            "aoi_past_count": len(aoi),
            "accept_to_stop_km": accept_distance,
            "courier_accepted_today": int(earlier.accept_ts.ge(today).sum()),
            "courier_delivered_today": int(history.delivery_ts.ge(today).sum()),
            "courier_idle_min": idle,
            "aoi_recent_count": len(recent_aoi),
            "aoi_recent_avg_min": recent_aoi.delivery_minutes.mean(),
            "region_hour_recent_count": len(region),
            "region_hour_recent_avg_min": region.delivery_minutes.mean(),
            "courier_recent_avg_min": recent.delivery_minutes.mean(),
            "courier_recent_gap_avg_min": recent.gap_minutes.mean(),
        })
    return pd.DataFrame(records).set_index("order_id", verify_integrity=True)


def confusion(late, selected):
    tp, fp = int((late & selected).sum()), int((~late & selected).sum())
    fn, tn = int((late & ~selected).sum()), int((~late & ~selected).sum())
    return {"n": len(late), "selected": tp + fp, "tp": tp, "fp": fp, "fn": fn, "tn": tn,
            "precision_pct": 100 * tp / (tp + fp), "recall_pct": 100 * tp / (tp + fn),
            "base_rate_pct": 100 * (tp + fn) / len(late)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--evidence", type=Path, required=True)
    parser.add_argument("--model", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    study_path = Path("config/eta-phase1-v3.yaml")
    study = yaml.safe_load(study_path.read_text(encoding="utf-8"))
    prereg = load_accept_prereg()
    source = Path(study["data"]["source"])
    archive = json.loads((args.evidence / "acceptance" / "ml_verification.json").read_text(encoding="utf-8"))
    forecasts_path = args.evidence / "ml" / "predictions.csv"
    if (sha256(study_path) != archive["study_sha256"]
            or sha256(source) != study["data"]["sha256"] or sha256(source) != archive["source_sha256"]
            or sha256(args.model) != archive["sha256"]["eta_model.json"]
            or sha256(forecasts_path) != archive["sha256"]["predictions.csv"]):
        raise ValueError("The audit requires the frozen V3 source, model and predictions")
    model = json.loads(args.model.read_text(encoding="utf-8"))
    features = study["features"]
    if features != model["features"] or model["version"] != 2:
        raise ValueError("The frozen model must use the V3 feature list and zero-duration closure rule")
    forecasts = pd.read_csv(forecasts_path, dtype={"order_id": str}, parse_dates=["query_ts"])
    evaluation_path = args.evidence / "operations" / "delivery_evaluation.csv"
    ledger_path = args.evidence / "operations" / "prediction_log.csv"
    before = json.loads((args.evidence / "operations" / "demo_before.json").read_text(encoding="utf-8"))["dispatch"]
    deadline, capacity = before["deadline_minutes"], before["capacity"]
    available = pd.Timestamp(model["available_from"])
    events = read_lade_csv(source, year=study["data"]["year"])
    events = events.loc[events.courier_id.notna()]
    observed = build_observed_accept_features(events, close_zero_duration=True)[features]

    hours = pd.date_range(available, study["windows"]["score_end_exclusive"], inclusive="left")
    hours += timedelta(hours=pd.Timestamp(before["as_of"]).hour)
    cohorts = []
    for cutoff in hours:
        known = events.delivery_ts.lt(cutoff)
        eligible = events.accept_ts.lt(cutoff) & events.accept_ts.ge(available) & ~known
        eligible &= (cutoff - events.accept_ts).dt.total_seconds().lt(60 * deadline)
        cohorts.append(events.loc[eligible].assign(decision_ts=cutoff))
    queries = pd.concat(cohorts, ignore_index=True)
    direct = direct_features(events, queries)
    ground = observed.loc[direct.index, features].to_numpy(dtype=float, na_value=np.nan)
    checked = direct[features].to_numpy(dtype=float, na_value=np.nan)
    np.testing.assert_allclose(checked, ground, rtol=1e-10, atol=1e-8, equal_nan=True)

    masks = []
    for hour in (10, 12, 13):
        cutoff = available + timedelta(hours=hour)
        earlier = events.loc[events.accept_ts.lt(cutoff)].copy()
        hidden = earlier.delivery_ts.ge(cutoff)
        earlier.loc[hidden, ["delivery_ts", "delivery_gps_ts"]] = pd.NaT
        earlier.loc[hidden, ["delivery_time", "delivery_gps_time"]] = pd.NA
        earlier.loc[hidden, ["delivery_minutes", "delivery_gps_lat", "delivery_gps_lng"]] = np.nan
        masked = build_observed_accept_features(earlier, close_zero_duration=True)[features]
        pd.testing.assert_frame_equal(masked, observed.loc[masked.index], check_exact=True)
        masks.append({"as_of": cutoff.isoformat(), "hidden_completions": int(hidden.sum()), "queries": len(masked)})

    scored = queries[["order_id", "accept_ts", "decision_ts", "delivery_minutes"]].merge(
        forecasts, on="order_id", how="left", validate="one_to_one",
    )
    if not scored.query_ts.eq(scored.accept_ts).all() or not scored.delivery_minutes.gt(0).all():
        raise ValueError("Expected one available forecast and positive eventual label per eligible order")
    np.testing.assert_allclose(scored.delivery_minutes, scored.target_remaining_minutes, rtol=0, atol=1e-10)
    median = model["medians"][features.index("aoi_recent_avg_min")]
    scored = scored.join(direct.aoi_recent_avg_min.fillna(median).rename("aoi"), on="order_id")
    scored = scored.rename(columns={"p50_minutes": "p50", "promise_p90_minutes": "p90"})
    scored["late"] = scored.delivery_minutes.gt(deadline)
    if not np.isfinite(scored[list(RANKINGS)].to_numpy(dtype=float)).all():
        raise ValueError("The ranking policies must have a score for every eligible order")
    per_day = []
    for decision, group in scored.groupby("decision_ts", sort=True):
        budget = min(capacity, ceil(len(group) / 5))
        result = {"window": 1, "decision_ts": decision, "n": len(group),
                  "late_n": int(group.late.sum()), "reviewed_n": budget}
        for policy in RANKINGS:
            order = group.sort_values([policy, "query_ts", "order_id"], ascending=[False, True, True])
            result[f"{policy}_hits"] = int(order.head(budget).late.sum())
        per_day.append(result)
    per_day = pd.DataFrame(per_day)
    totals = per_day.sum(numeric_only=True)
    ranking_metrics = {}
    for policy in RANKINGS:
        tp = int(totals[f"{policy}_hits"])
        fp, fn = int(totals.reviewed_n) - tp, int(totals.late_n) - tp
        ranking_metrics[policy] = {
            "tp": tp, "fp": fp, "fn": fn, "tn": len(scored) - tp - fp - fn,
            "precision_pct": 100 * tp / int(totals.reviewed_n),
            "recall_pct": 100 * tp / int(totals.late_n),
        }

    log = pd.read_csv(ledger_path, dtype={"order_id": str}, parse_dates=["issued_at", "query_ts"])
    log = log.loc[log.issued_at.eq(pd.Timestamp(before["as_of"]))]
    evaluation = pd.read_csv(evaluation_path, dtype={"order_id": str}, parse_dates=["delivery_ts", "evaluated_at"])
    sample = log.merge(evaluation, on="order_id", validate="one_to_one")
    if (len(sample) != before["eligible_orders"] or len(sample) != len(log)
            or not sample.deadline_minutes.eq(deadline).all()
            or not sample.late_risk.eq(sample.promise_p90_minutes.gt(deadline)).all()
            or not sample.late_at_deadline.eq(sample.actual_minutes.gt(deadline)).all()
            or not sample.delivery_ts.ge(sample.issued_at).all()
            or not sample.evaluated_at.gt(sample.delivery_ts).all()
            or set(sample.order_id) != set(cohorts[0].order_id)):
        raise ValueError("The archived predictions and outcomes do not match the initial V3 dispatch")
    saved = scored.set_index("order_id").loc[sample.order_id].reset_index(drop=True)
    pd.testing.assert_series_equal(sample.query_ts, saved.query_ts)
    np.testing.assert_allclose(sample.actual_minutes, saved.delivery_minutes, rtol=0, atol=1e-10)
    np.testing.assert_allclose(sample.p50_minutes, saved.p50, rtol=0, atol=1e-8)
    np.testing.assert_allclose(sample.promise_p90_minutes, saved.p90, rtol=0, atol=1e-8)
    first_day = confusion(sample.late_at_deadline, sample.late_risk)
    if first_day["selected"] != before["above_deadline_p90"]:
        raise ValueError("Archived flag count does not match the dispatch snapshot")
    chosen = sample.order_id.isin([row["order_id"] for row in before["rows"]])
    bootstrap = prereg["bootstrap"]
    result = {
        "scope": "Independent diagnostic on frozen Yantai development predictions",
        "source_sha256": sha256(source), "model_sha256": sha256(args.model),
        "predictions_sha256": sha256(forecasts_path), "prediction_log_sha256": sha256(ledger_path),
        "delivery_evaluation_sha256": sha256(evaluation_path),
        "deadline_minutes": deadline, "capacity": capacity,
        "feature_queries": len(direct), "feature_columns": features, "future_delivery_masks": masks,
        "phase1": {"predictions": len(forecasts), "labels": int(forecasts.target_remaining_minutes.notna().sum()),
                   "mae_p50": float((forecasts.p50_minutes - forecasts.target_remaining_minutes).abs().mean())},
        "operations": {"as_of": before["as_of"], "mae_p50": float(sample.absolute_error_minutes.mean()),
                       "late_risk": first_day, "selected_top_p90": confusion(sample.late_at_deadline, chosen)},
        "ranking": {"days": len(per_day), "candidates": len(scored), "late": int(totals.late_n),
                    "reviewed": int(totals.reviewed_n), "policies": ranking_metrics,
                    "paired_bootstrap": paired_intervals(per_day, n_boot=bootstrap["n_resamples"],
                                                         seed=bootstrap["seed"])},
    }
    args.output.mkdir(parents=True, exist_ok=True)
    per_day.to_csv(args.output / "yantai-dispatch-by-day.csv", index=False)
    (args.output / "yantai-operations-audit.json").write_text(
        json.dumps(result, ensure_ascii=False, indent=2) + "\n", encoding="utf-8",
    )
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
