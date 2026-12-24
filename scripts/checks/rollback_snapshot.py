"""Explicit rollback to an existing immutable run after full verification."""
import argparse
import json
import re

from dashboard.delta_reader import client, read, require, sha
from pipeline.publication import exclusive, parent, promote
from pipeline.verify import verify


def rollback(run_id, expected_hash):
    require(re.fullmatch("[a-f0-9]{32}",run_id),"run_id")
    s3=client()
    with exclusive() as lock:
        current,etag=parent(s3)
        data,_=read(s3,"_manifest/runs/"+run_id+".json",expected_hash)
        target=json.loads(data)
        require(target["run_id"]==run_id,"run id")
        checks=verify(target)
        require(target["checks"]==checks,"recheck")
        if current and current["sha256"]==sha(data):
            return current
        return promote(s3,lock,target,etag)


if __name__=="__main__":
    parser=argparse.ArgumentParser()
    parser.add_argument("run_id")
    parser.add_argument("sha256")
    print(rollback(**vars(parser.parse_args())))

