"""Small file helpers that work on a local folder or on S3.

Spark reads and writes S3 on its own (see spark_session.py). These
helpers cover the few plain Python files the pipeline writes itself:
the landing CSV, the fraud labels and the JSON quality reports.

Paths are strings. Anything starting with s3:// or s3a:// is S3, and
everything else is a local path. S3 calls use boto3, which finds
credentials and the endpoint through the normal AWS chain (environment
variables, ~/.aws profile, or an IAM role). Nothing is hardcoded.
"""

import os
from pathlib import Path

S3_SCHEMES = ("s3://", "s3a://")


def is_s3(path) -> bool:
    return str(path).startswith(S3_SCHEMES)


def join(base, *parts: str) -> str:
    """Joins path parts for both local paths and S3 URIs."""
    base = str(base)
    if is_s3(base):
        return "/".join([base.rstrip("/"), *[p.strip("/") for p in parts]])
    return str(Path(base, *parts))


def to_s3_uri(path) -> str:
    """s3a://bucket/key becomes s3://bucket/key, the form Athena and the AWS CLI use."""
    path = str(path)
    return "s3://" + path[len("s3a://"):] if path.startswith("s3a://") else path


def _split(path) -> tuple[str, str]:
    bucket_and_key = to_s3_uri(path)[len("s3://"):]
    bucket, _, key = bucket_and_key.partition("/")
    return bucket, key


def _client():
    import boto3

    # boto3 reads AWS_ENDPOINT_URL itself; it is set only for a local stand-in.
    return boto3.client("s3", region_name=os.environ.get("AWS_REGION", "us-east-1"))


def write_text(path, text: str) -> None:
    if is_s3(path):
        bucket, key = _split(path)
        _client().put_object(Bucket=bucket, Key=key, Body=text.encode("utf-8"))
    else:
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        Path(path).write_text(text)


def read_text(path) -> str:
    if is_s3(path):
        bucket, key = _split(path)
        return _client().get_object(Bucket=bucket, Key=key)["Body"].read().decode("utf-8")
    return Path(path).read_text()


def exists(path) -> bool:
    if is_s3(path):
        bucket, key = _split(path)
        resp = _client().list_objects_v2(Bucket=bucket, Prefix=key, MaxKeys=1)
        return any(obj["Key"] == key for obj in resp.get("Contents", []))
    return Path(path).exists()
