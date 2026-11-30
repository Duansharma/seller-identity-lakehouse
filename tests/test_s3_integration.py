"""End to end run with every table on S3, using a local S3 stand-in.

This runs the whole pipeline with LAKEHOUSE_DATA_DIR pointing at a bucket
on a moto server, so Spark reads and writes through the real S3A
connector. It needs:

  - a running moto server (or MinIO) at AWS_ENDPOINT_URL
  - Maven Central access the first time, to download hadoop-aws
  - LAKEHOUSE_S3_INTEGRATION=1

It is skipped otherwise. The GitHub Actions workflow runs it on every push.
"""

import json
import os
import subprocess
import sys
import uuid
from pathlib import Path

import pytest

pytestmark = pytest.mark.skipif(
    os.environ.get("LAKEHOUSE_S3_INTEGRATION") != "1" or not os.environ.get("AWS_ENDPOINT_URL"),
    reason="set LAKEHOUSE_S3_INTEGRATION=1 and AWS_ENDPOINT_URL to a running S3 stand-in",
)

PROJECT_ROOT = Path(__file__).resolve().parent.parent
EXPECTED_TABLES = [
    "bronze/seller_signups",
    "silver/sellers",
    "silver/sellers_quarantine",
    "silver/seller_entities",
    "gold/daily_signups_by_country",
    "gold/seller_risk_features",
    "gold/fraud_rings",
    "gold/fraud_ring_members",
]


@pytest.fixture(scope="module")
def pipeline_on_s3():
    import boto3

    s3 = boto3.client("s3", region_name=os.environ.get("AWS_REGION", "us-east-1"))
    bucket = f"lakehouse-it-{uuid.uuid4().hex[:8]}"
    s3.create_bucket(Bucket=bucket)

    env = {**os.environ, "LAKEHOUSE_DATA_DIR": f"s3://{bucket}/lakehouse"}
    result = subprocess.run(
        [sys.executable, "run_pipeline.py", "--num-sellers", "2000", "--strict"],
        cwd=PROJECT_ROOT, env=env, capture_output=True, text=True, timeout=1500,
    )
    print(result.stdout[-4000:])
    print(result.stderr[-4000:], file=sys.stderr)
    assert result.returncode == 0, "pipeline failed on S3"
    return s3, bucket, result.stdout


def keys(s3, bucket, prefix):
    pages = s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix)
    return [obj["Key"] for page in pages for obj in page.get("Contents", [])]


def test_every_table_is_written_as_parquet_on_s3(pipeline_on_s3):
    s3, bucket, _ = pipeline_on_s3
    for table in EXPECTED_TABLES:
        table_keys = keys(s3, bucket, f"lakehouse/{table}/")
        assert any(k.endswith(".parquet") for k in table_keys), f"no parquet files for {table}"
        assert any(k.endswith("_SUCCESS") for k in table_keys), f"{table} was not committed"


def test_plain_files_are_on_s3(pipeline_on_s3):
    s3, bucket, _ = pipeline_on_s3
    assert keys(s3, bucket, "lakehouse/landing/seller_signups.csv")
    assert keys(s3, bucket, "lakehouse/labels/fraud_labels.csv")
    report = json.loads(
        s3.get_object(Bucket=bucket, Key="lakehouse/quality_reports/latest.json")["Body"].read())
    assert report["status"] == "PASSED"


def test_pipeline_finished_with_an_evaluation(pipeline_on_s3):
    _, _, stdout = pipeline_on_s3
    assert "[evaluate] flagged" in stdout
    assert "Pipeline finished" in stdout
