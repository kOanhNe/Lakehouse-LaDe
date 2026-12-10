"""Pipeline end-to-end bằng Prefect: Bronze -> Silver -> SCD2 -> Gold + ML -> MySQL.

Chạy một lần:      python -m pipeline.flow
Chạy theo lịch:    python -m pipeline.flow --serve
"""
import argparse

from prefect import flow, get_run_logger, task
from prefect.runtime import flow_run

from eta import batch_eta
from lakehouse import baseline, etl, serving
from lakehouse.common import create_spark
from pipeline.run_state import track_run

APP_NAME = "Delivery - Prefect pipeline"


@task(name="1. Bronze: nạp CSV", retries=1, retry_delay_seconds=30)
def t_bronze():
    out = etl.ingest_bronze(create_spark(APP_NAME))
    get_run_logger().info(out)
    return out


@task(name="2. Silver: làm sạch + cột phái sinh", retries=1, retry_delay_seconds=30)
def t_silver(_upstream):
    out = etl.transform_silver(create_spark(APP_NAME))
    get_run_logger().info(out)
    return out


@task(name="3. SCD2: dim_courier", retries=1, retry_delay_seconds=30)
def t_dim(_upstream):
    out = etl.build_dim_courier(create_spark(APP_NAME))
    get_run_logger().info(out)
    return out


@task(name="3b. Star: dim_region, dim_aoi, dim_date, dim_hour", retries=1, retry_delay_seconds=30)
def t_star_dims(_upstream):
    out = etl.build_star_dimensions(create_spark(APP_NAME))
    get_run_logger().info(out)
    return out


@task(name="4. Gold: fact + huấn luyện ETA", retries=1, retry_delay_seconds=30)
def t_gold(_upstream, train_end, late_threshold_min, run_id):
    fact = etl.build_fact(create_spark(APP_NAME))
    out, *_ = baseline.train_spark_baseline(fact, train_end, late_threshold_min, run_id=run_id)
    get_run_logger().info(out)
    return out


@task(name="4b. Gold: ETA tại lúc nhận đơn", retries=1, retry_delay_seconds=30)
def t_eta_safe(_upstream, run_id, interval_deadline_minutes):
    out = batch_eta.build_eta_safe(create_spark(APP_NAME), run_id=run_id,
                                  interval_deadline_minutes=interval_deadline_minutes)
    get_run_logger().info(out)
    return out


@task(name="4c. Gold: ETA theo bài báo LaDe (Protocol P)", retries=1, retry_delay_seconds=30)
def t_eta_paper(_upstream, run_id):
    out = batch_eta.build_eta_paper(create_spark(APP_NAME), run_id=run_id)
    get_run_logger().info(out)
    return out


@task(name="5. Serving: đẩy bảng sang MySQL", retries=1, retry_delay_seconds=30)
def t_serve(_upstream, run_id):
    out = serving.serve_to_mysql(create_spark(APP_NAME), run_id=run_id)
    get_run_logger().info(out)
    return out


@flow(name="delivery-lakehouse-pipeline", log_prints=True)
def delivery_pipeline(train_end: str = "2022-10-01", late_threshold_min: float | None = None,
                      interval_deadline_minutes: float | None = None):
    with track_run(create_spark(APP_NAME), serving.mysql_jdbc_options(), flow_run.id) as run:
        get_run_logger().info("Pipeline run_id=%s", run.run_id)
        run.stage("bronze")
        bronze = t_bronze()
        run.stage("silver")
        silver = t_silver(bronze)
        run.stage("courier_scd2")
        dim = t_dim(silver)
        run.stage("star_dimensions")
        star = t_star_dims(dim)
        run.stage("eta_safe")
        eta_safe = t_eta_safe(dim, run.run_id, interval_deadline_minutes)
        run.stage("eta_paper")
        eta_paper = t_eta_paper(dim, run.run_id)
        run.stage("fact_and_baseline")
        gold = t_gold(star, train_end, late_threshold_min, run.run_id)
        run.stage("serving")
        served = t_serve(gold, run.run_id)
    return {"run_id": run.run_id, "bronze": bronze, "silver": silver, "dim": dim,
            "star_dims": star, "eta_safe": eta_safe, "eta_paper": eta_paper, "gold": gold, "served": served}


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--serve", action="store_true", help="chạy nền theo lịch (mặc định 02:00 mỗi ngày)")
    ap.add_argument("--cron", default="0 2 * * *")
    ap.add_argument("--train-end", default="2022-10-01")
    ap.add_argument("--late-threshold", type=float, default=None,
                    help="ngưỡng 'trễ' tính bằng phút; bỏ trống = p90 của tập train")
    ap.add_argument("--eta-intervals", type=float, nargs="?", const=360.0, metavar="PHÚT",
                    help="huấn luyện khoảng ETA Protocol B và dùng hạn minh họa (mặc định 360 phút khi bật)")
    a = ap.parse_args()
    if a.serve:
        delivery_pipeline.serve(name="delivery-scheduled", cron=a.cron,
                                parameters={"train_end": a.train_end,
                                            "late_threshold_min": a.late_threshold,
                                            "interval_deadline_minutes": a.eta_intervals})
    else:
        delivery_pipeline(train_end=a.train_end, late_threshold_min=a.late_threshold,
                          interval_deadline_minutes=a.eta_intervals)
