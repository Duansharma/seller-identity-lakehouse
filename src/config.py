"""Paths and settings shared by every pipeline stage."""

import os
from pathlib import Path

from src.storage import join

PROJECT_ROOT = Path(__file__).resolve().parent.parent

# Root folder for all data. A local path by default, or an S3 URI such as
# s3://my-bucket/lakehouse. Set it with LAKEHOUSE_DATA_DIR, for example on
# an Airflow worker or to run against S3.
DATA_DIR = os.environ.get("LAKEHOUSE_DATA_DIR") or str(PROJECT_ROOT / "data")

# Where the generator drops files, like an upstream system would.
LANDING_DIR = join(DATA_DIR, "landing")

# Ground truth fraud labels, kept apart from the seller feed. Only used
# to measure detection quality, never as an input to the pipeline.
LABELS_DIR = join(DATA_DIR, "labels")

# One JSON quality report per pipeline run.
QUALITY_DIR = join(DATA_DIR, "quality_reports")

# Medallion layers.
BRONZE_DIR = join(DATA_DIR, "bronze")
SILVER_DIR = join(DATA_DIR, "silver")
GOLD_DIR = join(DATA_DIR, "gold")

# Table locations. Each one is a folder of Parquet files.
BRONZE_SELLERS = join(BRONZE_DIR, "seller_signups")
SILVER_SELLERS = join(SILVER_DIR, "sellers")
SILVER_QUARANTINE = join(SILVER_DIR, "sellers_quarantine")
SILVER_ENTITIES = join(SILVER_DIR, "seller_entities")
GOLD_DAILY_SIGNUPS = join(GOLD_DIR, "daily_signups_by_country")
GOLD_RISK_FEATURES = join(GOLD_DIR, "seller_risk_features")
GOLD_FRAUD_RINGS = join(GOLD_DIR, "fraud_rings")
GOLD_RING_MEMBERS = join(GOLD_DIR, "fraud_ring_members")

# Risk scoring rules. Each signal adds points when its feature reaches
# the threshold. Kept here so they are easy to tune in one place.
#
# Baseline rules from Step 3. Still computed so every run can compare
# the old score with the current one.
BASELINE_RISK_RULES = {
    # signal name:      (feature column,          threshold, points)
    "shared_bank":      ("sellers_sharing_bank",    3, 35),
    "shared_device":    ("sellers_sharing_device",  3, 30),
    "shared_address":   ("sellers_at_address",      2, 30),
    "shared_phone":     ("sellers_sharing_phone",   2, 20),
    "device_burst":     ("device_signups_24h",      5, 20),
    "subnet_burst":     ("subnet_signups_24h",      5, 15),
}

# Step 5 rules. Shared attributes are counted in distinct people
# (entities) or distinct addresses instead of raw accounts, so a family
# or a multi store owner no longer looks like a ring. One person with
# several accounts is only flagged when the name keeps changing.
STEP5_RISK_RULES = {
    "duplicate_identity": ("name_variants_per_entity",  2, 35),
    "shared_bank":        ("entities_sharing_bank",     3, 35),
    "shared_device":      ("addresses_sharing_device",  3, 30),
    "crowded_address":    ("people_at_address",         4, 10),
    "shared_phone":       ("sellers_sharing_phone",     2, 20),
    "device_burst":       ("device_signups_24h",        5, 20),
    "subnet_burst":       ("subnet_signups_24h",        5, 15),
}
# Current rules (Step 6). Adds the fraud ring signal. A shared device on
# its own drops to a weak signal: without timing it can't tell a device
# farm from neighbours on a library computer, and the ring signal now
# carries the timing.
RISK_RULES = {
    "duplicate_identity": ("name_variants_per_entity",  2, 35),
    "shared_bank":        ("entities_sharing_bank",     3, 35),
    "fraud_ring":         ("ring_people",               3, 40),
    "shared_device":      ("addresses_sharing_device",  3, 10),
    "crowded_address":    ("people_at_address",         4, 10),
    "shared_phone":       ("sellers_sharing_phone",     2, 20),
    "device_burst":       ("device_signups_24h",        5, 20),
    "subnet_burst":       ("subnet_signups_24h",        5, 15),
}

# Fraud ring detection.
RING_WINDOW_HOURS = 6          # device and IP links need signups this close
RING_BURST_MIN_SIGNUPS = 5     # IP range signups in one window to count as a burst
RING_SUSPICIOUS_PEOPLE = 3     # a ring this big (in people) is suspicious

HIGH_RISK_SCORE = 60
MEDIUM_RISK_SCORE = 30

# Data quality rules.
VALID_COUNTRIES = ["US", "GB", "DE", "IN", "JP", "CA", "MX"]
EMAIL_PATTERN = r"^[a-z0-9._%+-]+@[a-z0-9.-]+\.[a-z]{2,}$"

# Table level thresholds. A run that breaks one is marked FAILED.
MIN_SILVER_TO_BRONZE_RATIO = 0.90   # silver may lose at most 10% of rows
MAX_QUARANTINE_RATE = 0.05          # at most 5% of rows quarantined
MAX_NULL_RATE = 0.01                # key columns in silver at most 1% null
NULL_CHECK_COLUMNS = ["full_name", "phone", "bank_account", "device_id", "ip_address"]
