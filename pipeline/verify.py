"""Read the candidate via the same delta-rs path as the dashboard, before publication."""
import json
from pathlib import Path

import numpy as np
import pandas as pd
from dashboard.delta_reader import AGG,HIST,client,load,read,require,sha,RELEASE,validate
from lakehouse.config import SOURCE_COLUMNS
from pipeline.frozen import BASE,TOL,replay

KEYS={"agg_region_daily":["region_id","order_date"],"agg_region_summary":["region_id"],
      "agg_region_hourly":["region_id","accept_hour"],"agg_courier_performance":["courier_id"],
      "agg_hourly":["accept_hour"],"agg_daily_balance":["date_key"],"agg_duration":["bucket"],
      "agg_sensitivity":["cohort"]}


def ids(frame):
    require(frame.order_id.notna().all() and frame.order_id.astype(str).str.strip().ne("").all(),"order key")
    return frame.assign(order_id=frame.order_id.astype(str)).set_index("order_id",verify_integrity=True).sort_index()


def fields(fact,src,dims):
    require(fact.index.equals(src.index),"fact keys")
    for name in ["region","aoi"]:
        dim=dims["dim_"+name].sort_values(name+"_id")
        natural=name+"_id"
        sk=name+"_sk"
        require(dim[sk].tolist()==list(range(1,len(dim)+1)) and fact[natural].eq(src[natural]).all(),name)
        expected=src[natural].map(dim.set_index(natural,verify_integrity=True)[sk])
        require(expected.eq(fact[sk]).all(),sk)
    dates=dims["dim_date"].set_index("date_key",verify_integrity=True)
    for kind in ["accept","delivery"]:
        key=fact[kind+"_date_key"]
        stamp=src[kind+"_ts"]
        require(key.eq(stamp.dt.strftime("%Y%m%d").astype(int)).all() and
                key.map(dates.full_date).eq(stamp.dt.date).all(),kind)
    require(sorted(dims["dim_hour"].hour_key)==list(range(24)) and
            fact.accept_hour_key.eq(src.accept_ts.dt.hour).all(),"hour")
    h=dims["dim_courier"].sort_values(["courier_id","effective_date"])
    require(h.courier_sk.is_unique and not h.courier_sk.isna().any(),"courier keys")
    end=h.groupby("courier_id").effective_date.shift(-1)
    require(h.is_active.eq(end.isna()).all() and h.end_date.eq(end.fillna(__import__("datetime").date.max)).all()
            and (h.effective_date<h.end_date).all(),"SCD intervals")
    counts=src.groupby(["courier_id",src.accept_ts.dt.date,"region_id"]).size().rename("n").reset_index()
    principal=counts.sort_values(["n","region_id"],ascending=[False,True]).drop_duplicates(["courier_id","accept_ts"])
    preferred=principal.set_index(["courier_id","accept_ts"]).region_id
    keys=pd.MultiIndex.from_arrays([src.courier_id,src.accept_ts.dt.date])
    matched=h.set_index("courier_sk").reindex(fact.courier_sk).set_axis(fact.index)
    require(matched.courier_id.eq(src.courier_id).all() and fact.courier_id.eq(src.courier_id).all()
            and matched.effective_date.le(src.accept_ts.dt.date).all() and matched.end_date.gt(src.accept_ts.dt.date).all()
            and matched.region_id.eq(fact.courier_region_id).all()
            and np.array_equal(matched.region_id,preferred.reindex(keys)),"courier as of")


def verify(m):
    validate(m)
    s3=client()
    read(s3,m["model_key"],RELEASE["eta_model.json"])
    def get(n):
        print("VERIFY",n,flush=True)
        return load(s3,m["tables"][n])
    ref=json.loads(Path("/audit/reference.json").read_bytes())
    require(ref["before"]["status"]=="COMPLETED" and ref["pipeline_run_info"][0]["late_threshold_min"]==m["threshold"],"reference")
    raw=ids(pd.read_csv(BASE/"delivery_yt.csv",dtype=str,keep_default_na=False))
    bronze=ids(get("bronze"))
    pd.testing.assert_frame_equal(raw,bronze[raw.columns].fillna(""))
    require(bronze.run_id.eq(m["run_id"]).all() and bronze.source_sha256.eq(m["source_sha256"]).all(),"metadata")
    del bronze
    source=ids(replay(raw.reset_index(),m["eta"]))
    del raw
    valid=source.delivery_minutes.gt(0)
    rejected=ids(get("rejected"))
    print("REJECT CHECK",rejected.reject_reason.value_counts().to_dict(),len(source[~valid]),len(rejected.index.symmetric_difference(source[~valid].index)),flush=True)
    require(rejected.index.equals(source[~valid].index) and rejected.reject_reason.eq("non_positive_duration").all(),"rejects")
    details={"rejects":rejected.reject_reason.value_counts().to_dict()}
    silver=ids(get("silver"))
    require(silver.index.equals(source[valid].index),"partition")
    del silver
    fact=ids(get("fact"))
    fields(fact,source[valid],{n:get(n) for n in m["tables"] if n.startswith("dim_")})
    np.testing.assert_array_equal(fact.delivery_minutes,source[valid].delivery_minutes)
    events=ids(get("replay"))
    require(events.index.equals(source.index),"replay")
    for c in ["accept_time","delivery_time","region_id","aoi_id","aoi_type","courier_id"]:
        require(events[c].astype(str).eq(source[c].astype(str)).all(),"replay "+c)
    events["delivery_minutes"]=(pd.to_datetime("2022-"+events.delivery_time)-pd.to_datetime("2022-"+events.accept_time)).dt.total_seconds()/60
    events["region_id"]=events.region_id.astype(int)
    for label,limit in [("eligible",0),("over",m["threshold"])]:
        sets=[set(d.index[(d.region_id==111)&(d.delivery_minutes>limit)]) for d in (fact,source,events)]
        diff=[len(sets[i]-sets[j]) for i,j in [(0,1),(1,0),(0,2),(2,0)]]
        require(not any(diff),"region111")
        content="\n".join(sorted(sets[0])).encode()
        Path("/audit/"+m["run_id"]+"-"+label+".txt").write_bytes(content)
        details[label]=dict(count=len(sets[0]),sha256=sha(content),diff=diff)
    del events,fact
    for name in AGG:
        got=get(name)
        old=pd.DataFrame(ref[name])
        require(old.pipeline_run_id.eq(ref["before"]["run_id"]).all(),name)
        if name=="agg_daily_balance":
            span=source[valid]
            received=np.sort(span.accept_ts.values)
            delivered=np.sort(span.delivery_ts.values)
            cuts=(pd.to_datetime(got.full_date)+pd.Timedelta(days=1)).to_numpy()
            np.testing.assert_array_equal(got.closing,np.searchsorted(received,cuts)-np.searchsorted(delivered,cuts))
            details["days"]=int(pd.to_datetime(got.full_date).between("2022-05-01","2022-10-31").sum())
        for c in ["order_date","full_date"]:
            if c in got:
                got[c]=got[c].astype(str)
        if name in KEYS:
            got,old=[df.sort_values(KEYS[name]).reset_index(drop=True) for df in [got,old]]
        pd.testing.assert_frame_equal(got,old[got.columns],check_dtype=False,rtol=0,atol=TOL)
    for n in HIST:
        require(get(n).pipeline_run_id.eq(ref["before"]["run_id"]).all(),n)
    for name in ["state","predictions","metrics"]:
        d=get(name)
        require(d.run_id.eq(m["run_id"]).all() and d.model_sha256.eq(RELEASE["eta_model.json"]).all(),name)
        if name=="predictions":
            refpred=ids(pd.read_csv(BASE/"p50/predictions.csv",dtype={"order_id":str},float_precision="round_trip"))
            pred=ids(d)
            require(pred.index.equals(refpred.index) and pred.query_ts.eq(refpred.query_ts).all(),"saved keys")
            cols=refpred.columns.drop("query_ts")
            np.testing.assert_allclose(pred[cols].to_numpy(float),refpred[cols].to_numpy(float),rtol=0,atol=TOL)
        if name=="metrics":
            details["eta"]=d.iloc[0,:6].to_dict()
        else:
            require(d.order_id.is_unique and len(d)==m["eta"]["n" if name=="state" else "candidates"],name)
    print(details,flush=True)
    return details

