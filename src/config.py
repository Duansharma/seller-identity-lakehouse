"""Paths and settings shared by every pipeline stage."""

from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = PROJECT_ROOT / "data"

# Where the generator drops files, like an upstream system would.
LANDING_DIR = DATA_DIR / "landing"

# Ground truth fraud labels, kept apart from the seller feed. Only used
# to measure detection quality, never as an input to the pipeline.
LABELS_DIR = DATA_DIR / "labels"

# One JSON quality report per pipeline run.
QUALITY_DIR = DATA_DIR / "quality_reports"

# Medallion layers.
BRONZE_DIR = DATA_DIR / "bronze"
SILVER_DIR = DATA_DIR / "silver"
GOLD_DIR = DATA_DIR / "gold"

# Table locations.
BRONZE_SELLERS = BRONZE_DIR / "seller_signups"
SILVER_SELLERS = SILVER_DIR / "sellers"
SILVER_QUARANTINE = SILVER_DIR / "sellers_quarantine"
SILVER_ENTITIES = SILVER_DIR / "seller_entities"
GOLD_DAILY_SIGNUPS = GOLD_DIR / "daily_signups_by_country"
GOLD_RISK_FEATURES = GOLD_DIR / "seller_risk_features"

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

# Current rules (Step 5). Shared attributes are counted in distinct
# people (entities) or distinct addresses instead of raw accounts, so a
# family or a multi store owner no longer looks like a ring. One person
# with several accounts is only flagged when the name keeps changing.
RISK_RULES = {
    "duplicate_identity": ("name_variants_per_entity",  2, 35),
    "shared_bank":        ("entities_sharing_bank",     3, 35),
    "shared_device":      ("addresses_sharing_device",  3, 30),
    "crowded_address":    ("people_at_address",         4, 10),
    "shared_phone":       ("sellers_sharing_phone",     2, 20),
    "device_burst":       ("device_signups_24h",        5, 20),
    "subnet_burst":       ("subnet_signups_24h",        5, 15),
}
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
