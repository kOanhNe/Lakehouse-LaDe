"""Nơi khai báo tên bảng Delta và hợp đồng CSV LaDe-D."""

SOURCE_COLUMNS = [
    "order_id", "region_id", "city", "courier_id", "lng", "lat", "aoi_id", "aoi_type",
    "accept_time", "accept_gps_time", "accept_gps_lng", "accept_gps_lat", "delivery_time",
    "delivery_gps_time", "delivery_gps_lng", "delivery_gps_lat", "ds",
]

BASE = "s3a://lakehouse/warehouse/"
BRONZE = BASE + "delivery_bronze"
SILVER = BASE + "delivery_silver"
REJECTED = BASE + "delivery_rejected"
DIM = BASE + "dim_courier_silver"
DIMS = {n: BASE + n + "_gold" for n in ("dim_region", "dim_aoi", "dim_date", "dim_hour")}
FACT = BASE + "fact_delivery_task_gold"
PRED = BASE + "eta_predictions_gold"
RUN_INFO = BASE + "pipeline_run_info"

ETA_SAFE = BASE + "eta_safe_gold"
ETA_SAFE_METRICS = BASE + "eta_safe_metrics_gold"
ETA_PAPER = BASE + "eta_paper_gold"
ETA_PAPER_METRICS = BASE + "eta_paper_metrics_gold"
