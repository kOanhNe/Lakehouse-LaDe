"""Single-host, full-snapshot publisher. Run via Compose."""
import csv
from datetime import datetime,timezone
import json
from pathlib import Path
from uuid import uuid4

from prefect import flow,task
from prefect.runtime import flow_run
from pyspark.sql import functions as F
from lakehouse import common,etl,gold
from lakehouse.config import SOURCE_COLUMNS
from dashboard.delta_reader import (client,table,sha,read,require,load,encode,validate,AGG,HIST,RELEASE)
from pipeline import publication as pub, frozen


def now():
    return datetime.now(timezone.utc).isoformat()


def pinned(spark,uri,version):
    return spark.read.format("delta").option("versionAsOf",version).load(uri.replace("s3://","s3a://",1))


class Batch:
    def __init__(self,spark,s3,m):
        self.spark,self.s3,self.m=spark,s3,m

    def get(self,name):
        t=self.m["tables"][name]
        return pinned(self.spark,t["uri"],t["version"])

    def write(self,name,frame,inputs):
        key="snapshots/"+self.m["attempt_id"]+"/"+name
        uri="s3://lade/"+key
        print("WRITE",name,now(),flush=True)
        frame.coalesce(2).write.format("delta").mode("errorifexists").save("s3a://lade/"+key)
        dt=table(uri,0)
        files={f:sha(read(self.s3,key+"/"+f)[0]) for f in dt.files()}
        entry=dict(uri=uri,version=0,id=dt.metadata().id,schema=dt.schema().json(),files=files,
                   rows=dt.to_pyarrow_dataset().count_rows(),inputs={k:self.m["tables"][k]["version"] for k in inputs})
        self.m["tables"][name]=entry
        return entry

    def bronze(self):
        path=Path("/input/delivery_yt.csv")
        digest=sha(path.read_bytes())
        require(digest==RELEASE[path.name],"source")
        key="raw/"+digest+"/"+path.name
        pub.immutable(self.s3,key,path.read_bytes())
        with path.open(encoding="utf8",newline="") as src:
            rows=csv.reader(src,strict=True)
            require(next(rows)==SOURCE_COLUMNS,"header")
            n=0
            for row in rows:
                require(len(row)==len(SOURCE_COLUMNS),"width")
                n+=1
        self.m.update(source_sha256=digest,source_uri="s3://lade/"+key)
        df=etl.read_bronze_csv(self.spark,"s3a://lade/"+key)
        common.require_unique_orders(df)
        for col,value in dict(source_file=path.name,source_sha256=digest,ingested_at=now(),run_id=self.m["run_id"]).items():
            df=df.withColumn(col,F.lit(value))
        require(self.write("bronze",df,[])["rows"]==n,"raw count")

    def silver(self):
        raw=self.get("bronze")
        good,bad=etl.split_silver(raw)
        self.write("silver",good,["bronze"])
        self.write("rejected",bad,["bronze"])
        etl.reconcile_silver(raw,self.get("silver"),self.get("rejected"))

    def star(self):
        df=self.get("silver")
        dims=common.build_dimensions(df)
        self.write("dim_courier",common.courier_history(df),["silver"])
        for name,d in dims.items():
            self.write(name,d,["silver"])
        joined=common.join_courier_history(df,self.get("dim_courier"))
        fact=common.attach_dimension_keys(joined,{n:self.get(n) for n in dims})
        self.write("fact",fact,["silver","dim_courier",*dims])

    def aggregates(self):
        fact=self.get("fact").cache()
        outputs=gold.operational_frames(fact,self.m["threshold"])
        outputs.update(gold.business_frames(fact,self.get("dim_courier"),self.get("dim_date"),self.m["threshold"]))
        for name,df in outputs.items():
            self.write(name,df,["fact","dim_courier","dim_date"])
        fact.unpersist()

    def eta(self):
        info,key=frozen.prepare(self.s3)
        self.m.update(eta=info,model_key=key)
        raw=load(self.s3,self.m["tables"]["bronze"])
        events=frozen.replay(raw,info)
        timeline=self.get("bronze").select("order_id","region_id","courier_id","aoi_id","aoi_type","accept_time","delivery_time")
        self.write("replay",timeline.withColumn("accept_ts",common.parse_timestamp("accept_time"))
                   .withColumn("delivery_ts",common.parse_timestamp("delivery_time")),["bronze"])
        state,pred,metrics=frozen.score(events,info)
        for name,df in zip(["state","predictions","metrics"],[state,pred,metrics]):
            df=df.copy()
            df["run_id"]=self.m["run_id"]
            df["model_sha256"]=RELEASE["eta_model.json"]
            df["scope"]="historical_development"
            if "query_ts" in df:
                df["query_ts"]=df.query_ts.dt.strftime("%Y-%m-%d %H:%M:%S")
            self.write(name,self.spark.createDataFrame(df),{"state":["bronze"],"predictions":["bronze","state"],"metrics":["predictions"]}[name])
        data=Path("/audit/historical.json").read_bytes()
        require(sha(data)=="15fb646bea653904edd655dd3c5ae69020a59f939bac51695ae8945f86fd0aed","archive")
        self.m["historical_sha256"]=sha(data)
        import pandas as pd
        for name in HIST:
            self.write(name,self.spark.createDataFrame(pd.DataFrame(json.loads(data)[name])),[])


@flow(name="LaDe-MinIO",log_prints=True)
def publish():
    with pub.exclusive() as lock:
        s3=client()
        previous,etag=pub.parent(s3)
        m=dict(schema_version=1,run_id=uuid4().hex,attempt_id=uuid4().hex,started_at=now(),timezone="Asia/Shanghai",
               prefect_run_id=str(flow_run.id),parent=previous,threshold=485.0,tables={})
        sources={str(p):sha(p.read_bytes()) for d in ["src","dashboard","pipeline","config"] for p in Path(d).rglob("*") if p.suffix in [".py",".yaml"]}
        m.update(code_sha256=sha(encode(sources)),git=json.loads(Path("/audit/revision.json").read_bytes()))
        import lightgbm
        from unittest.mock import patch
        from contextlib import ExitStack
        spark=common.create_spark("LaDe-V3")
        batch=Batch(spark,s3,m)
        try:
            with ExitStack() as guards:
                for obj,attr in [(lightgbm,"train"),(lightgbm.LGBMModel,"fit"),(lightgbm.engine,"train")]:
                    guards.enter_context(patch.object(obj,attr,side_effect=RuntimeError("training forbidden")))
                for stage in [batch.bronze,batch.eta,batch.silver,batch.star,batch.aggregates]:
                    task(name=stage.__name__,cache_policy=None)(stage)()
        finally:
            spark.stop()
        from pipeline.verify import verify
        m["status"]="COMPLETED"
        validate(m)
        Path("/audit/"+m["run_id"]+".candidate").write_bytes(encode(m))
        m["checks"]=task(name="validate",cache_policy=None)(verify)(m)
        m["ended_at"]=now()
        p=task(name="publish",cache_policy=None)(pub.promote)(s3,lock,m,etag)
        Path("/audit/"+m["run_id"]+".json").write_bytes(encode(m))
        print("PUBLISHED",p)
        return p


if __name__=="__main__":
    publish()

