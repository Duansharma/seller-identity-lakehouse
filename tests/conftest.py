"""Shared test fixtures: one small local Spark session and a seller row builder."""

import itertools
import os
import sys
from datetime import datetime, timedelta
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import types as T  # noqa: E402

SELLER_SCHEMA = T.StructType([
    T.StructField("seller_id", T.StringType()),
    T.StructField("business_name", T.StringType()),
    T.StructField("full_name", T.StringType()),
    T.StructField("email", T.StringType()),
    T.StructField("phone", T.StringType()),
    T.StructField("street", T.StringType()),
    T.StructField("city", T.StringType()),
    T.StructField("state", T.StringType()),
    T.StructField("country", T.StringType()),
    T.StructField("bank_account", T.StringType()),
    T.StructField("device_id", T.StringType()),
    T.StructField("ip_address", T.StringType()),
    T.StructField("signup_ts", T.TimestampType()),
])

BASE_TIME = datetime(2026, 1, 10, 12, 0, 0)
_counter = itertools.count(1)


@pytest.fixture(scope="session")
def spark():
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    session = (
        SparkSession.builder.master("local[1]")
        .appName("seller-identity-lakehouse-tests")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


def seller(**overrides) -> dict:
    """A clean silver style seller row. Every field is unique unless overridden."""
    n = next(_counter)
    row = {
        "seller_id": f"S{n:07d}",
        "business_name": f"Business {n}",
        "full_name": f"Person{n} Last{n}",
        "email": f"person{n}@example.com",
        "phone": f"{5550000000 + n}",
        "street": f"{n} Main St",
        "city": "Springfield",
        "state": "NJ",
        "country": "US",
        "bank_account": f"BANK{n:08d}",
        "device_id": f"dev_{n:012x}",
        "ip_address": f"10.{n % 250}.{n // 250}.1",
        "signup_ts": BASE_TIME + timedelta(days=n % 25, minutes=n),
    }
    row.update(overrides)
    return row


@pytest.fixture
def sellers_df(spark):
    """Builds a silver style DataFrame from seller() rows."""
    def build(rows):
        return spark.createDataFrame([tuple(r[f.name] for f in SELLER_SCHEMA) for r in rows], SELLER_SCHEMA)
    return build
