"""No training, no model conversion. Run in the batch image on mounted immutable fixtures."""
from datetime import date
from pathlib import Path

import numpy as np
import pandas as pd
import pytest
from dashboard import history
from eta.dataset import build_acceptance_spine,read_lade_csv
from pipeline.verify import fields
from pipeline.frozen import BASE


def test_keys():
    d0,d1=date(2022,9,12),date(2022,9,13)
    src=pd.DataFrame(dict(region_id=[111],aoi_id=[7],courier_id=[9],accept_ts=[pd.Timestamp("2022-09-13 08:00")],
                          delivery_ts=[pd.Timestamp("2022-09-14 08:00")]))
    fact=src.assign(region_sk=1,aoi_sk=1,courier_sk=42,courier_region_id=111,accept_hour_key=8,
                    accept_date_key=20220913,delivery_date_key=20220914)
    dims=dict(dim_hour=pd.DataFrame(dict(hour_key=range(24))),
              dim_region=pd.DataFrame(dict(region_id=[111,146],region_sk=[1,2])),
              dim_aoi=pd.DataFrame(dict(aoi_id=[7],aoi_sk=[1])),
              dim_date=pd.DataFrame(dict(date_key=[20220913,20220914],full_date=[d1,date(2022,9,14)])),
              dim_courier=pd.DataFrame(dict(courier_id=[9,9],courier_sk=[41,42],region_id=[146,111],
                                           effective_date=[d0,d1],end_date=[d1,date.max],is_active=[False,True])))
    fields(fact,src,dims)
    for wrong in [dict(region_sk=2),dict(delivery_date_key=20220913,accept_date_key=20220914),dict(courier_sk=41)]:
        with pytest.raises(ValueError):
            fields(fact.assign(**wrong),src,dims)


def test_future_and_simultaneous(monkeypatch):
    import lightgbm
    def forbidden(*args,**kwargs):
        raise AssertionError("training forbidden")
    monkeypatch.setattr(lightgbm,"train",forbidden)
    monkeypatch.setattr(lightgbm.LGBMModel,"fit",forbidden)
    info=history.manifest(BASE/"verified")
    model=history.read_model(BASE/"p50/eta_model.json",info["features"])
    src=read_lade_csv(BASE/"delivery_yt.csv")
    one=src[src.order_id.eq("1213589")].copy()
    peer=one.assign(order_id="peer",region_id=146)
    future=one.assign(order_id="future",accept_ts=one.accept_ts+pd.Timedelta(hours=3))
    def observe(rows):
        q,_=build_acceptance_spine(pd.concat(rows,ignore_index=True))
        x=q.set_index("order_id").loc[["1213589"],info["features"]]
        return x,model.predict(x)
    before=observe([one])
    after=observe([future,peer,one.assign(delivery_ts=pd.NaT)])
    for x,y in zip(before,after):
        pd.testing.assert_frame_equal(x,y,check_exact=True)

