"""Run under dashboard credentials to exercise pins and read-only policy."""
from uuid import uuid4
from botocore.exceptions import ClientError
from dashboard import delta_reader as dr


def main():
    s3=dr.client()
    m,h=dr.discover(s3)
    for name,entry in m["tables"].items():
        data=dr.load(s3,entry)
        print(name,len(data),entry["version"],entry["id"],flush=True)
        del data
    try:
        s3.put_object(Bucket=dr.BUCKET,Key="read-only-probe/"+uuid4().hex,Body=b"",IfNoneMatch="*")
    except ClientError as exc:
        dr.require(exc.response["Error"]["Code"]=="AccessDenied", "unexpected policy failure")
    else:
        raise AssertionError("Dashboard role can write")
    print("READ ONLY", m["run_id"],h)


if __name__ == "__main__":
    main()
