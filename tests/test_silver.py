"""Tests for silver cleaning and row level quality checks."""

from pyspark.sql import functions as F

from src.silver import TEXT_COLUMNS, clean_sellers, normalize_phone, validate


def bronze_row(**overrides):
    row = {
        "seller_id": "S0000001", "business_name": "Acme", "full_name": "Tanya Carter",
        "email": "tanya.carter1@gmail.com", "phone": "(555) 123-4567", "street": "1 Main St",
        "city": "Springfield", "state": "NJ", "country": "US", "bank_account": "GB12 ABCD 1234",
        "device_id": "dev_ABC", "ip_address": "10.0.0.1", "signup_ts": "2026-01-05 10:00:00",
    }
    row.update(overrides)
    return row


def to_bronze(spark, rows):
    df = spark.createDataFrame([tuple(r[c] for c in TEXT_COLUMNS) for r in rows], TEXT_COLUMNS)
    return df.withColumn("_ingested_at", F.current_timestamp()).withColumn("_source_file", F.lit("x.csv"))


def test_normalize_phone_handles_every_format(spark):
    formats = ["(555) 123-4567", "555-123-4567", "555.123.4567", "+1 555 123 4567", "5551234567"]
    df = spark.createDataFrame([(p,) for p in formats], ["phone"])
    result = {r[0] for r in df.select(normalize_phone(F.col("phone"))).collect()}
    assert result == {"5551234567"}


def test_clean_standardizes_fields(spark):
    row = bronze_row(full_name="  Tanya Carter ", email="TANYA.Carter1@Gmail.com",
                     country="us", device_id="DEV_ABC")
    out = clean_sellers(to_bronze(spark, [row])).first()
    assert out["full_name"] == "Tanya Carter"
    assert out["email"] == "tanya.carter1@gmail.com"
    assert out["country"] == "US"
    assert out["device_id"] == "dev_abc"
    assert out["bank_account"] == "GB12ABCD1234"
    assert out["phone"] == "5551234567"
    assert str(out["signup_date"]) == "2026-01-05"


def test_duplicates_that_differ_only_in_formatting_are_removed(spark):
    a = bronze_row()
    b = bronze_row(email="  TANYA.CARTER1@GMAIL.COM ", phone="555.123.4567")
    assert clean_sellers(to_bronze(spark, [a, b])).count() == 1


def test_valid_row_passes_all_checks(spark):
    valid, quarantined = validate(clean_sellers(to_bronze(spark, [bronze_row()])))
    assert valid.count() == 1
    assert quarantined.count() == 0
    assert "failed_checks" not in valid.columns


def test_each_bad_row_is_quarantined_with_its_reason(spark):
    cases = {
        "missing_seller_id": bronze_row(seller_id=None),
        "missing_email": bronze_row(seller_id="S2", email=None),
        "invalid_email": bronze_row(seller_id="S3", email="tanya at gmail.com"),
        "invalid_signup_ts": bronze_row(seller_id="S4", signup_ts="yesterday"),
        "invalid_phone": bronze_row(seller_id="S5", phone="555123"),
        "unknown_country": bronze_row(seller_id="S6", country="XX"),
    }
    valid, quarantined = validate(clean_sellers(to_bronze(spark, list(cases.values()))))
    assert valid.count() == 0
    reasons = {r["failed_checks"] for r in quarantined.collect()}
    assert reasons == set(cases)


def test_row_failing_two_checks_lists_both(spark):
    row = bronze_row(phone="123", country="ZZ")
    _, quarantined = validate(clean_sellers(to_bronze(spark, [row])))
    assert set(quarantined.first()["failed_checks"].split(",")) == {"invalid_phone", "unknown_country"}


def test_quarantine_keeps_the_raw_timestamp(spark):
    _, quarantined = validate(clean_sellers(to_bronze(spark, [bronze_row(signup_ts="2026-13-45 99:00:00")])))
    assert quarantined.first()["signup_ts_raw"] == "2026-13-45 99:00:00"
