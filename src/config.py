"""Paths and settings shared by every pipeline stage."""

from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = PROJECT_ROOT / "data"

# Where the generator drops files, like an upstream system would.
LANDING_DIR = DATA_DIR / "landing"

# Medallion layers.
BRONZE_DIR = DATA_DIR / "bronze"
SILVER_DIR = DATA_DIR / "silver"
GOLD_DIR = DATA_DIR / "gold"

# Table locations.
BRONZE_SELLERS = BRONZE_DIR / "seller_signups"
SILVER_SELLERS = SILVER_DIR / "sellers"
GOLD_DAILY_SIGNUPS = GOLD_DIR / "daily_signups_by_country"
