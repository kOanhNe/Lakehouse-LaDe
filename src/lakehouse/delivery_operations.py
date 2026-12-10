"""Delta ledgers and lifecycle export for one delivery replay."""
from hashlib import sha256
from pathlib import Path

import pandas as pd
from pyspark.sql import DataFrame, SparkSession, functions as F

from eta.intervals import QUANTILE_COLUMNS
from lakehouse.replay import ensure_table, merge_rows, read_delta, write_text_atomic


PREDICTION_LOG = "prediction_log"
DELIVERY_EVALUATION = "delivery_evaluation"
ORDER_LIFECYCLE = "order_lifecycle.csv"

ETA_MINUTES = (*QUANTILE_COLUMNS, "lower_80_minutes", "upper_80_minutes", "promise_p90_minutes")
ETA_COLUMNS = (*ETA_MINUTES, "late_risk")
PREDICTION_SCHEMA = (
    "order_id STRING, query_ts TIMESTAMP, issued_at TIMESTAMP, source_sha256 STRING, "
    "model_sha256 STRING, deadline_minutes DOUBLE, "
    + ", ".join(f"{column} DOUBLE" for column in ETA_MINUTES)
    + ", late_risk BOOLEAN"
)
EVALUATION_SCHEMA = (
    "order_id STRING, delivery_ts TIMESTAMP, evaluated_at TIMESTAMP, actual_minutes DOUBLE, "
    "absolute_error_minutes DOUBLE, covered_80 BOOLEAN, met_promise BOOLEAN, late_at_deadline BOOLEAN"
)


def read_ledger(spark: SparkSession, path: Path | str, schema: str) -> DataFrame:
    ensure_table(spark.createDataFrame([], schema), path, append_only=True)
    return read_delta(spark, path)


def append_predictions(
    spark: SparkSession, path: Path | str, forecast: pd.DataFrame, accepted_at: pd.Series,
    *, as_of: pd.Timestamp, source_sha256: str, model_sha256: str, deadline_minutes: float,
) -> DataFrame:
    records = [
        (str(order_id), accepted_at.loc[order_id].isoformat(), as_of.isoformat(), source_sha256,
         model_sha256, float(deadline_minutes), *map(float, values[:-1]), bool(values[-1]))
        for order_id, *values in forecast.loc[:, list(ETA_COLUMNS)].itertuples()
    ]
    rows = spark.createDataFrame(records, PREDICTION_SCHEMA.replace("TIMESTAMP", "STRING"))
    rows = (rows.withColumn("query_ts", F.col("query_ts").cast("timestamp"))
            .withColumn("issued_at", F.col("issued_at").cast("timestamp")))
    merge_rows(rows, path, "order_id")
    return read_delta(spark, path)


def evaluate_deliveries(orders: DataFrame, predictions: DataFrame, path: Path | str, as_of: pd.Timestamp) -> DataFrame:
    evaluation = read_ledger(orders.sparkSession, path, EVALUATION_SCHEMA)
    cutoff = F.lit(as_of.isoformat()).cast("timestamp")
    actual = F.col("delivery_minutes")
    new_labels = (orders.where(F.col("label_valid") & (actual > 0) & (F.col("delivery_ts") < cutoff))
                  .join(predictions, "order_id")
                  .where((F.col("accept_ts") == F.col("query_ts")) & (F.col("issued_at") < cutoff)
                         & (F.col("delivery_ts") >= F.col("issued_at")))
                  .join(evaluation.select("order_id"), "order_id", "left_anti"))
    rows = new_labels.select(
        "order_id", "delivery_ts", cutoff.alias("evaluated_at"), actual.alias("actual_minutes"),
        F.abs(actual - F.col("p50_minutes")).alias("absolute_error_minutes"),
        actual.between(F.col("lower_80_minutes"), F.col("upper_80_minutes")).alias("covered_80"),
        (actual <= F.col("promise_p90_minutes")).alias("met_promise"),
        (actual > F.col("deadline_minutes")).alias("late_at_deadline"),
    )
    if rows.isEmpty():
        return evaluation
    merge_rows(rows, path, "order_id")
    return read_delta(orders.sparkSession, path)


def export_lifecycle(
    warehouse: Path, orders: pd.DataFrame, predictions: pd.DataFrame, evaluation: pd.DataFrame,
) -> tuple[str, dict]:
    fields = ["order_id", "accept_ts", "delivery_ts", "status", "label_valid", "delivery_minutes"]
    history = (orders.loc[:, fields].set_index("order_id", verify_integrity=True)
               .join(predictions[["issued_at", *ETA_COLUMNS]])
               .join(evaluation.drop(columns="delivery_ts")))
    # The observed closure and evaluation may arrive in different publications.
    logged = history.loc[history.issued_at.notna()]
    scored = logged.loc[logged.evaluated_at.notna()]
    pending = int(logged.delivery_ts.isna().sum())
    counts = {
        "logged": len(logged),
        "evaluated": len(scored),
        "pending_delivery": pending,
        "closed_without_evaluation": len(logged) - len(scored) - pending,
    }
    metrics = {"mae_minutes": None, "coverage_80": None, "met_p90": None}
    if not scored.empty:
        metrics.update(mae_minutes=float(scored.absolute_error_minutes.mean()),
                       coverage_80=float(scored.covered_80.mean()), met_p90=float(scored.met_promise.mean()))
    contents = history.sort_index().to_csv(lineterminator="\n", date_format="%Y-%m-%dT%H:%M:%S")
    write_text_atomic(warehouse / ORDER_LIFECYCLE, contents)
    return sha256(contents.encode("utf-8")).hexdigest(), {**counts, **metrics}
