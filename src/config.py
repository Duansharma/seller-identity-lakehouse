"""Paths and settings shared by every pipeline stage."""

from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = PROJECT_ROOT / "data"

# Where the generator drops files, like an upstream system would.
LANDING_DIR = DATA_DIR / "landing"

# Ground truth fraud labels, kept apart from the seller feed. Only used
# to measure detection quality, never as an input to the pipeline.
LABELS_DIR = DATA_DIR / "labels"

# Medallion layers.
BRONZE_DIR = DATA_DIR / "bronze"
SILVER_DIR = DATA_DIR / "silver"
GOLD_DIR = DATA_DIR / "gold"

# Table locations.
BRONZE_SELLERS = BRONZE_DIR / "seller_signups"
SILVER_SELLERS = SILVER_DIR / "sellers"
GOLD_DAILY_SIGNUPS = GOLD_DIR / "daily_signups_by_country"
GOLD_RISK_FEATURES = GOLD_DIR / "seller_risk_features"

# Risk scoring rules. Each signal adds points when its feature reaches
# the threshold. Kept here so they are easy to tune in one place.
RISK_RULES = {
    # signal name:      (feature column,          threshold, points)
    "shared_bank":      ("sellers_sharing_bank",    3, 35),
    "shared_device":    ("sellers_sharing_device",  3, 30),
    "shared_address":   ("sellers_at_address",      2, 30),
    "shared_phone":     ("sellers_sharing_phone",   2, 20),
    "device_burst":     ("device_signups_24h",      5, 20),
    "subnet_burst":     ("subnet_signups_24h",      5, 15),
}
HIGH_RISK_SCORE = 60
MEDIUM_RISK_SCORE = 30
