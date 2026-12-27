"""Shared logical names and version-specific snapshot paths, without Spark."""

SCHEMA_VERSION = 3
MODELS = {"median.json", "p10.txt", "p50.txt", "p90.txt", "summary.json"}
LEGACY_MODELS = set(
    "median.json linear.json forest.npz lightgbm.txt p10.txt p50.txt p90.txt summary.json".split()
)

BUCKET = "yantai-tlcn"
LATEST = "_manifest/latest.json"
AGG = "agg_overview agg_region_daily agg_hourly agg_region_summary agg_courier_performance agg_region_hourly agg_daily_balance agg_duration agg_scd2 agg_sensitivity".split()
ML = "state predictions metrics importance".split()
REQUIRED = set(
    AGG
    + ML
    + "bronze silver rejected dim_courier dim_region dim_aoi dim_date dim_hour fact replay".split()
)


def table_key(version, attempt, name):
    if name not in REQUIRED or version not in (2, SCHEMA_VERSION):
        raise ValueError("Unsupported table or schema version")
    root = f"snapshots/{attempt}"
    if version == 2:
        return f"{root}/{name}"
    if name == "bronze":
        layer = "bronze"
    elif name in ("silver", "rejected"):
        layer = "silver"
    elif name in ML or name == "replay":
        layer = "ml"
    else:
        layer = "gold"
    return f"{root}/{layer}/{name}"


def model_files(version):
    if version == 2:
        return LEGACY_MODELS
    if version == SCHEMA_VERSION:
        return MODELS
    raise ValueError("Unsupported schema version")
