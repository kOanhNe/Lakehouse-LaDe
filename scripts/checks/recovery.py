"""Exercise the reader and publication protocol in an isolated acceptance project."""
import argparse
from copy import deepcopy
import json
import multiprocessing as mp
from pathlib import Path
import os

from dashboard import delta_reader as dr
from pipeline import publication as pub
from pipeline.verify import verify


def read_run(s3, run_id):
    data, _ = dr.read(s3, f"_manifest/runs/{run_id}.json")
    m = json.loads(data)
    dr.validate(m)
    dr.require(m["run_id"] == run_id, "run id")
    return m, dr.sha(data)


def locked_attempt(queue):
    try:
        with pub.exclusive() as fd:
            s3 = dr.client()
            pointer, etag = pub.parent(s3)
            m, _ = dr.discover(s3)
            queue.put(pub.promote(s3, fd, m, etag))
    except BlockingIOError:
        queue.put("locked")


class Intercept:
    def __init__(self, client, after_read=None):
        self.client = client
        self.after_read = after_read

    def get_object(self, **kwargs):
        result = self.client.get_object(**kwargs)
        if kwargs["Key"] == dr.LATEST and self.after_read:
            action, self.after_read = self.after_read, None
            action()
        return result

    def put_object(self, **kwargs):
        result = self.client.put_object(**kwargs)
        if kwargs["Key"] == dr.LATEST:
            raise TimeoutError("Injected response loss after successful PUT")
        return result


def snapshot(m):
    return dict(run=m["run_id"], attempt=m["attempt_id"], tables={
        n: [t["id"], t["version"]] for n, t in m["tables"].items()})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--isolated", action="store_true", required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if os.environ.get("RECOVERY_PROJECT") != "disposable":
        raise RuntimeError("Requires isolated MinIO and explicit acknowledgement")
    args.output.mkdir(parents=True, exist_ok=False)
    s3 = dr.client()
    current, digest = dr.discover(s3)
    parent = current["parent"]
    previous, prev_digest = read_run(s3, parent["run_id"])
    dr.require(parent["sha256"] == prev_digest and prev_digest != digest, "need two real publications")
    checks = []

    def record(case, expected):
        actual, checksum = dr.discover(s3)
        dr.require(checksum == dr.sha(dr.encode(expected)), case)
        checks.append(dict(case=case, expected=expected["run_id"], actual=actual["run_id"],
                           sha256=checksum, attempt=actual["attempt_id"], status=actual["status"]))
        print(checks[-1], flush=True)

    dr.require(current["checks"] == previous["checks"], "business controls")
    for name in dr.AGG:
        import pandas as pd
        frames = [dr.load(s3, run["tables"][name]) for run in (previous, current)]
        keys = [c for c in ("region_id", "order_date", "courier_id", "accept_hour", "date_key", "bucket", "cohort") if c in frames[0]]
        if keys:
            frames = [f.sort_values(keys).reset_index(drop=True) for f in frames]
        pd.testing.assert_frame_equal(*frames, atol=1e-9, rtol=0)
    record("same CSV, distinct attempts, all Gold tables equal", current)
    bad = deepcopy(current)
    bad["tables"]["bronze"]["rows"] += 1
    try:
        verify(bad)
    except ValueError as exc:
        dr.require(str(exc) == "rows", "unexpected gate")
    else:
        raise AssertionError("invalid Bronze count accepted")
    record("validation failure on actual Delta row count", current)
    context = mp.get_context("spawn")
    with pub.exclusive() as fd:
        _, etag = pub.parent(s3)
        bad = deepcopy(current)
        bad["tables"]["fact"] = previous["tables"]["fact"]
        try:
            pub.promote(s3, fd, bad, etag)
        except ValueError as exc:
            dr.require(str(exc) == "fact", "unexpected manifest failure")
        else:
            raise AssertionError("mixed attempts promoted")
        record("manifest with mixed attempts blocked", current)
        result = context.Queue()
        child = context.Process(target=locked_attempt, args=(result,))
        child.start()
        child.join(timeout=90)
        dr.require(child.exitcode == 0 and result.get(timeout=5) == "locked", "second process")
        record("concurrent publisher rejected", current)
        def advance():
            pub.promote(s3, fd, previous, etag)
        try:
            pinned, sha = dr.discover(Intercept(s3, after_read=advance))
            dr.require(sha == digest and pinned == current, "mixed reader")
            dr.load(s3, pinned["tables"]["agg_overview"])
            record("pointer moved to parent while in-flight reader completed the newer run", previous)
            try:
                pub.promote(s3, fd, current, etag)
            except Exception as exc:
                dr.require(getattr(exc, "response", {}).get("ResponseMetadata", {}).get("HTTPStatusCode") == 412, "CAS")
            else:
                raise AssertionError("stale pointer accepted")
            record("stale ETag rejected", previous)
            pub.promote(Intercept(s3), fd, current, pub.parent(s3)[1])
            record("response lost, pointer confirmed by GET", current)
        finally:
            if dr.discover(s3)[1] == prev_digest:
                pub.promote(s3, fd, current, pub.parent(s3)[1])
    (args.output/"checks.json").write_text(json.dumps(dict(before=snapshot(previous),
        after=snapshot(current), checks=checks), indent=2))


if __name__ == "__main__":
    main()
