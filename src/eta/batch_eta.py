"""Các bước Prefect công bố ETA lúc nhận và ETA còn lại theo Protocol P."""
from datetime import timedelta
from math import isfinite
import os
from pathlib import Path
from uuid import uuid4

from eta import paper_protocol
from eta.dataset import (
    ACCEPT_VARIANTS, FLOW_ACCEPT_VARIANT, OBSERVED_ACCEPT_VARIANTS, QUEUE_HISTORY_VARIANT, TARGET,
    accept_slice_indices, build_protocol_b_samples, flow_evaluation_rows, load_accept_prereg, parse_lade_frame,
)
from eta.intervals import fit_accept_intervals, interval_metrics
from eta.metrics import accept_eta_metrics
from eta.model import fit_accept_eta
from lakehouse import PROJECT_ROOT, config, serving


def publish_eta_intervals(spark, samples, orders, seed, run_id, deadline_minutes):
    if not isfinite(deadline_minutes) or deadline_minutes <= 0:
        raise ValueError("The interval deadline must be a positive finite number of minutes")
    model, evaluation = fit_accept_intervals(samples, orders, seed=seed)
    predictions = model.predict(evaluation, deadline_minutes=deadline_minutes)
    scored = evaluation.reset_index(drop=True).join(predictions).assign(deadline_minutes=deadline_minutes)
    score_start = model.available_from.date().isoformat()
    score_end = (scored.query_ts.max().date() + timedelta(days=1)).isoformat()

    metric_columns = (
        "nominal_interval_pct", "nominal_promise_pct", "interval_coverage_pct",
        "mean_width_min", "median_width_min", "promise_coverage_pct", "median_promise_min",
        "deadline_minutes", "deadline_late_base_pct", "late_risk_flag_rate_pct",
        "late_risk_precision_pct", "late_risk_recall_pct", "late_risk_lift",
        "pinball_p10_minutes", "pinball_p50_minutes", "pinball_p90_minutes", "p50_mean_error_min",
    )
    slices = [("window", "all", scored)]
    for scope, groups in accept_slice_indices(scored).items():
        slices.extend((scope, str(label), scored.iloc[indices]) for label, indices in groups.items())
    rows = []
    for scope, label, subset in slices:
        metrics = interval_metrics(subset)
        values = [None if metrics[name] is None else float(metrics[name]) for name in metric_columns]
        rows.append((run_id, QUEUE_HISTORY_VARIANT, seed, scope, label, score_start, score_end, len(subset), *values))
    schema = (
        "run_id string, variant string, seed int, scope string, group_label string, "
        "score_start string, score_end_exclusive string, n long, "
        + ", ".join(f"{name} double" for name in metric_columns)
    )
    model_dir = Path(os.getenv("ETA_INTERVAL_MODEL_DIR", str(PROJECT_ROOT / "reports" / "eta" / "models")))
    artifact = model_dir / f"{run_id}.json"
    count = serving.write_mysql(spark.createDataFrame(rows, schema), "eta_interval_metrics", run_id=run_id)
    model.save(artifact)
    return {"model_path": str(artifact), "metrics_rows": count, "scored_orders": len(scored)}


def build_eta_safe(spark, seeds=None, *, run_id=None, variant=None, interval_deadline_minutes=None):
    """Fit and score the accept-time model in a development window."""
    prereg = load_accept_prereg()
    seeds = prereg["model"]["seeds"] if seeds is None else seeds
    if not seeds:
        raise ValueError("At least one model seed is required")
    variant = variant or FLOW_ACCEPT_VARIANT
    features = ACCEPT_VARIANTS[variant]

    raw = spark.read.format("delta").load(config.BRONZE).toPandas()
    events = parse_lade_frame(raw)
    orders = events.set_index("order_id", verify_integrity=True)
    samples = build_protocol_b_samples(events, prereg["data"], observed=variant in OBSERVED_ACCEPT_VARIANTS)
    train, calibration, evaluation, scope = flow_evaluation_rows(samples, orders)
    score_start = evaluation.query_ts.min().date().isoformat()
    score_end = (evaluation.query_ts.max().date() + timedelta(days=1)).isoformat()
    active_run_id = run_id or uuid4().hex
    intervals = None
    if interval_deadline_minutes is not None:
        if variant != QUEUE_HISTORY_VARIANT or scope != "rolling_validation":
            raise ValueError("ETA intervals require the queue/history variant and a separate score window")
        intervals = publish_eta_intervals(spark, samples, orders, seeds[0], active_run_id, interval_deadline_minutes)

    scored = evaluation[["order_id", "courier_id", "query_ts", "courier_day", TARGET]].copy()
    scored["run_id"] = active_run_id
    scored["variant"] = variant
    scored["split"] = "validation"
    scored["evaluation_scope"] = scope
    scored["seed"] = seeds[0]

    actual = evaluation[TARGET].to_numpy()
    metrics = []
    for seed in seeds:
        prediction = fit_accept_eta(train, calibration, features, seed).predict(evaluation)
        result = accept_eta_metrics(actual, prediction)
        metrics.append((
            active_run_id, "B", "validation", result["n"], result["mae"], result["rmse"],
            seed, "bronze_to_pandas", variant, scope, score_start, score_end,
            result["wape_pct"], result["acc30_pct"], result["acc60_pct"], result["p90_abs_error_min"],
        ))
        if seed == seeds[0]:
            scored["prediction_minutes"] = prediction

    spark.createDataFrame(scored).write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(config.ETA_SAFE)
    metrics_schema = (
        "run_id string, protocol string, split string, n long, mae double, rmse double, seed int, execution_mode string, "
        "variant string, evaluation_scope string, score_start string, score_end_exclusive string, "
        "wape_pct double, acc30_pct double, acc60_pct double, p90_abs_error_min double"
    )
    metrics_frame = spark.createDataFrame(metrics, metrics_schema)
    metrics_frame.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(config.ETA_SAFE_METRICS)
    serving.write_mysql(metrics_frame, "eta_safe_metrics", run_id=run_id)
    return {
        "run_id": active_run_id, "variant": variant, "evaluation_scope": scope,
        "score_start": score_start, "score_end_exclusive": score_end,
        "train_rows": len(train), "calibration_rows": len(calibration), "validation_rows": len(evaluation),
        "validation_mae": metrics[0][4], "seeds": list(seeds), "intervals": intervals,
    }


def build_eta_paper(spark, seeds=(42, 43, 44), *, run_id=None):
    """Protocol P: bài toán ETA của bài báo LaDe (truy vấn tại lúc giao xong, nhãn 0-120 phút)."""
    raw = spark.read.format("delta").load(config.BRONZE).select(*paper_protocol.INPUT_COLUMNS).toPandas()
    metrics, stats, scored = paper_protocol.run(raw, seeds)
    experiment_id = run_id or uuid4().hex
    metrics.insert(0, "run_id", experiment_id)
    metrics_frame = spark.createDataFrame(
        metrics, "run_id string, model string, seed long, metric string, value double",
    )
    metrics_frame.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(config.ETA_PAPER_METRICS)
    spark.createDataFrame(scored.assign(run_id=experiment_id)).write.format("delta").mode("overwrite") \
        .option("overwriteSchema", "true").save(config.ETA_PAPER)
    serving.write_mysql(metrics_frame, "eta_paper_metrics", run_id=run_id)
    return {"run_id": experiment_id, **stats}
