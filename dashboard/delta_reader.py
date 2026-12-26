"""Strict, version-pinned reader shared by validation and Streamlit."""

import hashlib
import json
import os
import re

import boto3
from deltalake import DeltaTable
from pathlib import Path

SOURCE_HASH = (
    (Path(__file__).resolve().parents[1] / "config/source.sha256")
    .read_text()
    .split()[0]
)
MODELS = set(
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


def require(condition, message):
    if not condition:
        raise ValueError(message)


def sha(data):
    return hashlib.sha256(data).hexdigest()


def encode(obj):
    return json.dumps(
        obj, sort_keys=True, allow_nan=False, separators=(",", ":")
    ).encode()


def client():
    return boto3.client(
        "s3",
        endpoint_url=os.environ["MINIO_ENDPOINT"],
        aws_access_key_id=os.environ["MINIO_ACCESS_KEY"],
        aws_secret_access_key=os.environ["MINIO_SECRET_KEY"],
    )


def read(s3, key, expected=None):
    response = s3.get_object(Bucket=BUCKET, Key=key)
    data = response["Body"].read()
    require(expected is None or sha(data) == expected, "checksum " + key)
    return data, response["ETag"]


def download_models(s3, m: dict, folder: Path) -> None:
    require(set(m["models"]) == MODELS, "model set")
    folder.mkdir(exist_ok=True, parents=True)
    for name, digest in m["models"].items():
        key = "models/" + m["attempt_id"] + "/" + name
        (folder / name).write_bytes(read(s3, key, digest)[0])
    require(
        json.loads((folder / "summary.json").read_bytes()) == m["ml"], "model metadata"
    )


def validate(m: dict, *, candidate=False) -> None:
    require(m["schema_version"] == 2 and m["source_sha256"] == SOURCE_HASH, "release")
    if not candidate:
        require(
            m["status"] == "COMPLETED"
            and m["checks"]["passed"] is True
            and m["ended_at"],
            "validation",
        )
    require(
        set(m["models"]) == MODELS
        and all(re.fullmatch("[0-9a-f]{64}", h) for h in m["models"].values()),
        "models",
    )
    require(
        m["ml"]["models"]
        == {k: v for k, v in m["models"].items() if k != "summary.json"},
        "model hashes",
    )
    require(set(m["tables"]) == REQUIRED, "incomplete")
    require(m["threshold"] == 485.0 and len(set(m["ml"]["features"])) == 21, "study")
    require(sha(encode(m["sources"])) == m["code_sha256"], "code")
    for field in ("run_id", "attempt_id"):
        require(re.fullmatch("[a-f0-9]{32}", m[field]), field)
    for name, t in m["tables"].items():
        require(
            t["uri"] == f"s3://{BUCKET}/snapshots/{m['attempt_id']}/{name}"
            and type(t["version"]) is int
            and t["version"] == 0
            and t["rows"] >= 0
            and t["schema"]
            and t["files"],
            name,
        )


def discover(s3):
    raw, _ = read(s3, LATEST)
    p = json.loads(raw)
    require(re.fullmatch("[a-f0-9]{32}", p["run_id"]), "pointer")
    data, _ = read(s3, "_manifest/runs/" + p["run_id"] + ".json", p["sha256"])
    m = json.loads(data)
    require(m["run_id"] == p["run_id"], "run")
    validate(m)
    return m, sha(data)


def options():
    return dict(
        AWS_ENDPOINT_URL=os.environ["MINIO_ENDPOINT"],
        AWS_ACCESS_KEY_ID=os.environ["MINIO_ACCESS_KEY"],
        AWS_SECRET_ACCESS_KEY=os.environ["MINIO_SECRET_KEY"],
        AWS_REGION="us-east-1",
        AWS_ALLOW_HTTP=str(os.environ["MINIO_ENDPOINT"].startswith("http:")).lower(),
        AWS_VIRTUAL_HOSTED_STYLE_REQUEST="false",
    )


def table(uri, version):
    return DeltaTable(uri, version=version, storage_options=options())


def load(s3, entry):
    dt = table(entry["uri"], entry["version"])
    require(
        dt.version() == entry["version"]
        and dt.schema().json() == entry["schema"]
        and dt.metadata().id == entry["id"]
        and sorted(dt.files()) == sorted(entry["files"]),
        "delta metadata",
    )
    for f, d in entry["files"].items():
        require(re.fullmatch(r"[A-Za-z0-9_.-]+\.parquet", f), "file")
        read(s3, entry["uri"].split("/", 3)[3] + "/" + f, d)
    arrow = dt.to_pyarrow_table()
    require(arrow.num_rows == entry["rows"], "rows")
    return arrow.to_pandas(timestamp_as_object=True)
