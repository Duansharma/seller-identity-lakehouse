"""Tests for the synthetic data generator."""

import csv
import random

import pytest

from src import config, generate_data
from src.generate_data import corrupt, generate, messy_phone, name_variant


@pytest.fixture
def tmp_dirs(tmp_path, monkeypatch):
    """Points the generator at a temporary folder."""
    monkeypatch.setattr(generate_data, "LANDING_DIR", tmp_path / "landing")
    monkeypatch.setattr(generate_data, "LABELS_DIR", tmp_path / "labels")
    return tmp_path


def read_csv(path):
    with open(path) as f:
        return list(csv.DictReader(f))


def run(tmp_dirs, **kwargs):
    args = {"num_sellers": 2000, "days": 30, "duplicate_rate": 0.03,
            "fraud_rate": 0.05, "seed": 7, "bad_row_rate": 0.015}
    args.update(kwargs)
    generate(**args)
    return (read_csv(tmp_dirs / "landing" / "seller_signups.csv"),
            read_csv(tmp_dirs / "labels" / "fraud_labels.csv"))


def test_same_seed_gives_same_data(tmp_dirs):
    feed_a, labels_a = run(tmp_dirs)
    feed_b, labels_b = run(tmp_dirs)
    assert feed_a == feed_b
    assert labels_a == labels_b


def test_row_counts_match_settings(tmp_dirs):
    feed, labels = run(tmp_dirs)
    assert len(labels) == 2000
    assert len(feed) == 2000 + int(2000 * 0.03)  # sellers plus duplicates


def test_fraud_rate_and_all_patterns_present(tmp_dirs):
    _, labels = run(tmp_dirs)
    fraud = [l for l in labels if l["is_fraud"] == "1"]
    assert 0.05 <= len(fraud) / len(labels) <= 0.06
    assert {l["fraud_pattern"] for l in fraud} == set(generate_data.FRAUD_PATTERNS)


def test_labels_are_not_in_the_seller_feed(tmp_dirs):
    feed, _ = run(tmp_dirs)
    assert "is_fraud" not in feed[0]
    assert "fraud_pattern" not in feed[0]


def test_seller_ids_do_not_leak_fraud(tmp_dirs):
    """Fraud is built first, so IDs must be reshuffled afterwards."""
    _, labels = run(tmp_dirs)
    first_100 = sorted(labels, key=lambda l: l["seller_id"])[:100]
    assert sum(l["is_fraud"] == "1" for l in first_100) < 30


def test_messy_phone_keeps_the_digits():
    rng = random.Random(1)
    for _ in range(50):
        formatted = messy_phone("5551234567", rng)
        digits = "".join(c for c in formatted if c.isdigit())
        assert digits in ("5551234567", "15551234567")


def test_name_variant_always_changes_the_name():
    rng = random.Random(3)
    for first, last in [("William", "Carter"), ("Tanya", "Rivas"), ("Kim", "Lee"), ("Ann", "Hill")]:
        for _ in range(20):
            assert name_variant(first, last, rng) != (first, last)


@pytest.mark.parametrize("seed", range(30))
def test_corrupt_breaks_the_field_it_reports(seed):
    row = {"seller_id": "S0000001", "email": "a.b@gmail.com", "signup_ts": "2026-01-01 00:00:00",
           "phone": "5551234567", "country": "US"}
    kind = corrupt(row, random.Random(seed))
    broken = {
        "missing_seller_id": row["seller_id"] == "",
        "missing_email": row["email"] == "",
        "invalid_email": row["email"].count("@") != 1 or " " in row["email"],
        "invalid_signup_ts": row["signup_ts"] != "2026-01-01 00:00:00",
        "invalid_phone": len(row["phone"]) != 10,
        "unknown_country": row["country"] not in config.VALID_COUNTRIES,
    }
    assert broken[kind]
