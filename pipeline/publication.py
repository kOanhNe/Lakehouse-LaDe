import fcntl
import json
from contextlib import contextmanager
from uuid import uuid4

from botocore.exceptions import ClientError
from dashboard.delta_reader import (
    BUCKET,
    LATEST,
    discover,
    encode,
    read,
    require,
    sha,
    validate,
)


@contextmanager
def exclusive():
    import os

    lock = os.open("/lock", os.O_RDONLY)
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield lock
    finally:
        os.close(lock)


def parent(s3):
    try:
        raw, etag = read(s3, LATEST)
        discover(s3)
        return json.loads(raw), etag
    except ClientError as exc:
        if exc.response["Error"]["Code"] != "NoSuchKey" or "etag" in locals():
            raise
        return None, None


def immutable(s3, key, body):
    try:
        s3.put_object(Bucket=BUCKET, Key=key, Body=body, IfNoneMatch="*")
    except ClientError as exc:
        if exc.response["ResponseMetadata"]["HTTPStatusCode"] != 412:
            raise
    read(s3, key, sha(body))


def promote(s3, lock, m, etag):
    validate(m)
    encoded = encode(m)
    immutable(s3, "_manifest/runs/" + m["run_id"] + ".json", encoded)
    pointer = encode(
        dict(run_id=m["run_id"], sha256=sha(encoded), transition=uuid4().hex)
    )
    condition = {"IfMatch": etag} if etag else {"IfNoneMatch": "*"}
    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    try:
        s3.put_object(Bucket=BUCKET, Key=LATEST, Body=pointer, **condition)
    except Exception:
        if read(s3, LATEST)[0] != pointer:
            raise
    require(read(s3, LATEST)[0] == pointer, "publish readback")
    return json.loads(pointer)
