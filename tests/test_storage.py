"""Tests for the local and S3 file helpers.

S3 tests use moto's in-process fake S3, so they need no AWS account, no
network and no credentials. They are skipped if moto isn't installed.
"""

import csv
import io
import json

import pytest

from src import generate_data, storage, tasks
from src.spark_session import s3_settings

BUCKET = "test-lakehouse"


@pytest.fixture
def fake_s3(monkeypatch):
    moto = pytest.importorskip("moto")
    import boto3

    # Fake credentials so nothing can ever reach a real account.
    for key, value in {"AWS_ACCESS_KEY_ID": "testing", "AWS_SECRET_ACCESS_KEY": "testing",
                       "AWS_SESSION_TOKEN": "testing", "AWS_REGION": "us-east-1"}.items():
        monkeypatch.setenv(key, value)
    monkeypatch.delenv("AWS_ENDPOINT_URL", raising=False)
    with moto.mock_aws():
        boto3.client("s3", region_name="us-east-1").create_bucket(Bucket=BUCKET)
        yield f"s3://{BUCKET}/lakehouse"


def test_join_local_and_s3():
    assert storage.join("s3://b/root/", "gold", "t") == "s3://b/root/gold/t"
    assert storage.join("s3a://b/root", "/silver/") == "s3a://b/root/silver"
    assert storage.join("/tmp/data", "gold") == "/tmp/data/gold"


def test_is_s3_and_uri_conversion():
    assert storage.is_s3("s3://b/k") and storage.is_s3("s3a://b/k")
    assert not storage.is_s3("/tmp/s3/data")
    assert storage.to_s3_uri("s3a://b/k") == "s3://b/k"


def test_local_round_trip(tmp_path):
    path = storage.join(tmp_path, "nested", "a.txt")
    assert not storage.exists(path)
    storage.write_text(path, "hello")
    assert storage.exists(path)
    assert storage.read_text(path) == "hello"


def test_s3_round_trip(fake_s3):
    path = storage.join(fake_s3, "quality_reports", "latest.json")
    assert not storage.exists(path)
    storage.write_text(path, '{"ok": true}')
    assert storage.exists(path)
    assert json.loads(storage.read_text(path)) == {"ok": True}
    # A key that only shares a prefix is not the same file.
    assert not storage.exists(path[:-2])


def test_generator_writes_feed_and_labels_to_s3(fake_s3, monkeypatch):
    monkeypatch.setattr(generate_data, "LANDING_DIR", storage.join(fake_s3, "landing"))
    monkeypatch.setattr(generate_data, "LABELS_DIR", storage.join(fake_s3, "labels"))
    generate_data.generate(num_sellers=500, days=30, duplicate_rate=0.03, fraud_rate=0.05, seed=1)

    feed = list(csv.DictReader(io.StringIO(storage.read_text(storage.join(fake_s3, "landing", "seller_signups.csv")))))
    labels = list(csv.DictReader(io.StringIO(storage.read_text(storage.join(fake_s3, "labels", "fraud_labels.csv")))))
    assert len(feed) == 500 + 15
    assert len(labels) == 500


def test_quality_gate_reads_report_from_s3(fake_s3, monkeypatch):
    quality_dir = storage.join(fake_s3, "quality_reports")
    monkeypatch.setattr(tasks, "QUALITY_DIR", quality_dir)
    report = {"table_checks": [{"check": "unique_seller_id", "passed": False}]}
    storage.write_text(storage.join(quality_dir, "latest.json"), json.dumps(report))
    with pytest.raises(tasks.DataQualityError, match="unique_seller_id"):
        tasks.quality_gate_task()


def test_spark_s3_settings_off_for_local_data(monkeypatch):
    monkeypatch.setenv("LAKEHOUSE_DATA_DIR", "/tmp/data")
    monkeypatch.delenv("LAKEHOUSE_ENABLE_S3", raising=False)
    assert s3_settings() == {}


def test_spark_s3_settings_for_real_aws(monkeypatch):
    monkeypatch.setenv("LAKEHOUSE_DATA_DIR", "s3://my-bucket/lakehouse")
    monkeypatch.delenv("AWS_ENDPOINT_URL", raising=False)
    monkeypatch.delenv("LAKEHOUSE_SPARK_JARS", raising=False)
    settings = s3_settings()
    assert settings["spark.jars.packages"] == "org.apache.hadoop:hadoop-aws:3.3.4"
    assert settings["spark.hadoop.fs.s3.impl"].endswith("S3AFileSystem")
    assert "DefaultAWSCredentialsProviderChain" in settings["spark.hadoop.fs.s3a.aws.credentials.provider"]
    assert "spark.hadoop.fs.s3a.endpoint" not in settings
    # No credentials are ever put into Spark settings.
    assert not any("secret" in k.lower() or "access.key" in k.lower() for k in settings)


def test_spark_s3_settings_for_local_stand_in(monkeypatch):
    monkeypatch.setenv("LAKEHOUSE_DATA_DIR", "s3://test/lakehouse")
    monkeypatch.setenv("AWS_ENDPOINT_URL", "http://localhost:5000")
    monkeypatch.setenv("LAKEHOUSE_SPARK_JARS", "/jars/hadoop-aws.jar,/jars/sdk.jar")
    settings = s3_settings()
    assert settings["spark.hadoop.fs.s3a.endpoint"] == "http://localhost:5000"
    assert settings["spark.hadoop.fs.s3a.path.style.access"] == "true"
    assert settings["spark.hadoop.fs.s3a.connection.ssl.enabled"] == "false"
    assert settings["spark.jars"] == "/jars/hadoop-aws.jar,/jars/sdk.jar"
    assert "spark.jars.packages" not in settings
