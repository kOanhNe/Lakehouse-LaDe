"""Replay only. No fitting, calibration or split search."""
import json
from pathlib import Path

import numpy as np
import pandas as pd
import yaml

from dashboard import history
from dashboard.delta_reader import require, sha, read
from eta.dataset import TARGET, build_acceptance_spine, fixed_acceptance_windows, parse_lade_frame
from lakehouse.config import SOURCE_COLUMNS
from pipeline.publication import immutable

BASE=Path("/input")
TOL=1e-8


def prepare(s3):
    folder=BASE/"verified"
    require(history.digest(folder/"manifest.json")=="5c09415971394141de8254f2913487d5a822bfea7cffd8d091ba0970619a80c2","metadata")
    info=history.manifest(folder)
    key="models/"+history.RELEASE["eta_model.json"]+"/"
    for path in [BASE/"p50/eta_model.json",Path("config/eta-phase1-v3.yaml"),BASE/"p50/summary.json",BASE/"p50/predictions.csv"]:
        require(history.digest(path)==history.RELEASE[path.name],path.name)
        if path.suffix!=".csv":
            immutable(s3,key+path.name,path.read_bytes())
    immutable(s3,key+"manifest.json",(folder/"manifest.json").read_bytes())
    return info,key+"eta_model.json"


def replay(raw,info):
    return parse_lade_frame(raw[SOURCE_COLUMNS].fillna("").astype("string"),2022)


def score(events,info):
    cfg=yaml.safe_load(Path("config/eta-phase1-v3.yaml").read_bytes())
    fs=cfg["features"]
    require(fs==info["features"] and cfg["windows"]==info["windows"],"schema")
    queries,labels=build_acceptance_spine(events)
    train,early,cal,candidates=fixed_acceptance_windows(queries,labels,**{k:pd.Timestamp(v) for k,v in cfg["windows"].items()})
    summary=json.loads((BASE/"p50/summary.json").read_bytes())
    require([len(x) for x in (train,early,cal,candidates)]==[summary[k] for k in ("fit","early_stopping","conformal","score_queries")],"windows")
    v=candidates.set_index("order_id",verify_integrity=True).sort_index()
    v.index=v.index.astype(str)
    ref=pd.read_csv(BASE/"p50/predictions.csv",dtype={"order_id":str},float_precision="round_trip",parse_dates=["query_ts"]).set_index("order_id",verify_integrity=True).sort_index()
    require(v.index.equals(ref.index) and v.query_ts.equals(ref.query_ts),"candidate keys")
    model=history.read_model(BASE/"p50/eta_model.json",fs)
    require(model.available_from==v.query_ts.min().normalize(),"availability")
    preds=model.predict(v[fs]).set_axis(v.index)
    preds["query_ts"]=v.query_ts
    preds[TARGET]=labels[TARGET].reindex(v.index).astype(float)
    stats=train.groupby(["candidate_region_id",train.accept_hour//4])[TARGET].agg(["size","median"])
    groups=stats.reindex(pd.MultiIndex.from_arrays([v.candidate_region_id,v.accept_hour//4]))
    state=v[["query_ts","courier_id",*fs]].copy()
    state["group_n"]=groups["size"].fillna(0).astype(int).to_numpy()
    state["fallback"]=state.group_n<30
    state["baseline"]=np.where(state.fallback,train[TARGET].median(),groups["median"])
    preds["region_hour_p50_minutes"]=state.baseline
    numeric=ref.columns.drop("query_ts")
    np.testing.assert_allclose(preds[numeric].to_numpy(float),ref[numeric].to_numpy(float),atol=TOL,rtol=0)
    state=state.loc[preds[TARGET].notna(),["query_ts","courier_id",*fs,"group_n","baseline","fallback"]]
    original=history.read_frame(BASE/"verified","state.csv",info)
    require(state.columns.equals(original.columns) and state.index.equals(original.index),"state keys")
    for col in state:
        np.testing.assert_array_equal(state[col].isna(),original[col].isna())
        state[col]=state[col].astype(original[col].dtype)
    pd.testing.assert_frame_equal(state,original,rtol=0,atol=TOL)
    scored=preds.dropna(subset=[TARGET])
    mae,acc=history.metrics(scored.p50_minutes,scored[TARGET])
    np.testing.assert_allclose([mae,acc],[summary["quantile_p50"][k] for k in ("mae","acc30_pct")],rtol=0,atol=TOL)
    stats=dict(n=len(scored),mae=mae,acc30_pct=acc,max_error=float((preds[numeric]-ref[numeric]).abs().max().max()),
               p50_zero=int(scored.p50_minutes.eq(0).sum()),crossing=int(((preds.p10_minutes>preds.p50_minutes)|(preds.p50_minutes>preds.p90_minutes)).sum()))
    print("PARITY",stats,flush=True)
    return state.reset_index(),preds.reset_index(),pd.DataFrame([stats])

