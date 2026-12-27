"""Negative controls for the snapshot gate and CSV-based cross checks."""
from copy import deepcopy
from io import BytesIO

import pandas as pd
import pytest

from dashboard import delta_reader as dr
from pipeline.checks import derive, activity
from pipeline.yantai import fixed_sample


def fixture(version=3):
    models = {name: "1"*64 for name in dr.model_files(version)}
    attempt = "a"*32
    return dict(schema_version=version, source_sha256=dr.SOURCE_HASH, status="COMPLETED",
                checks={"passed":True}, ended_at="2026-12-26", threshold=485.,
                models=models, sources={}, code_sha256=dr.sha(dr.encode({})),
                ml=dict(features=[str(n) for n in range(21)],
                        models={k:v for k,v in models.items() if k!="summary.json"}),
                run_id="b"*32, attempt_id=attempt, tables={
                    name:dict(uri=f"s3://{dr.BUCKET}/" + dr.table_key(version, attempt, name),version=0,
                              id="01234567-1234-5678-1234-012345678901", rows=1,schema="test",files={"data.parquet":"2"*64})
                    for name in dr.REQUIRED})


@pytest.mark.parametrize("defect", ["building", "mixed", "missing", "newer", "code", "source",
                                    "unvalidated", "model", "features"])
def test_reader_rejects_broken_contract(defect):
    m = fixture()
    dr.validate(m)
    if defect == "building":
        m["status"]="BUILDING"
    if defect == "mixed":
        m["tables"]["fact"]["uri"]=m["tables"]["fact"]["uri"].replace("a"*32,"f"*32)
    if defect == "missing":
        del m["tables"]["dim_date"]
    if defect == "newer":
        m["tables"]["bronze"]["version"]=1
    if defect == "code":
        m["sources"]["foo.py"]="0"*64
    if defect == "source":
        m["source_sha256"]="3"*64
    if defect == "unvalidated":
        m["checks"]["passed"]=False
    if defect == "model":
        m["models"]["forest.npz"]="4"*64
    if defect == "features":
        m["ml"]["features"]=["x"]*21
    with pytest.raises(ValueError):
        dr.validate(m)


def test_pointer_digest_is_required():
    m = fixture()
    content = dr.encode(m)
    bad = deepcopy(m)
    bad["threshold"] += 1

    class Store:
        def get_object(self, Bucket, Key):
            if Key == dr.LATEST:
                data = dr.encode(dict(run_id=m["run_id"],sha256=dr.sha(content)))
            else:
                data = dr.encode(bad)
            return {"Body":BytesIO(data),"ETag":"1"}

    with pytest.raises(ValueError,match="checksum"):
        dr.discover(Store())


def test_independent_reference_handles_night_and_tie():
    rows = pd.DataFrame(dict(region_id=["2","1","2"],courier_id=["6"]*3,
              aoi_id=["42"]*3,aoi_type=["8"]*3,lng=["121"]*3,lat=["37"]*3,
              accept_gps_lat=["0","37","37"],accept_gps_lng=["0","121","121"],
              accept_time=["05-01 23:59:00","05-01 06:00:00","05-03 00:00:00"],
              delivery_time=["05-02 00:01:00","05-01 10:00:00","05-04 03:00:00"]))
    ref, current = activity(derive(rows))
    assert ref.delivery_minutes.tolist() == [2,240,1620]
    assert ref.delivery_date_key.tolist() == [20220502,20220501,20220504]
    assert ref.accept_ts.dt.hour.tolist() == [23,6,0]
    assert ref.distance_km.isna().tolist() == [True,False,False]
    assert ref.courier_region_id.tolist() == [1,1,2]
    assert current.to_dict() == {6:2}


def test_fixed_sample_cannot_be_partial():
    with pytest.raises(ValueError,match="Regression"):
        fixed_sample({"bronze":206431})


def test_versions_and_layers():
    from collections import Counter
    dr.validate(fixture(2))
    m = fixture()
    dr.validate(m)
    layers = Counter(t["uri"].split("/")[-2] for t in m["tables"].values())
    assert layers == {"bronze": 1, "silver": 2, "gold": 16, "ml": 5}
    for field, value in [
        ("uri", m["tables"]["fact"]["uri"].replace("/gold/", "/silver/")),
        ("uri", fixture(2)["tables"]["fact"]["uri"]),
        ("id", ""),
        ("files", {"x.parquet": "bad"}),
    ]:
        bad = deepcopy(m)
        bad["tables"]["fact"][field] = value
        with pytest.raises(ValueError, match="fact"):
            dr.validate(bad)
    m["schema_version"] = 4
    with pytest.raises(ValueError):
        dr.validate(m)
