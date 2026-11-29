"""Silver layer: clean, standardize and validate the bronze data.

Cleaning rules:
  1. Trim stray spaces from every text column.
  2. Lowercase emails so the same address always matches.
  3. Reduce phone numbers to digits only (and drop a leading US 1).
  4. Uppercase country codes, lowercase device IDs, and remove spaces
     from bank accounts so shared accounts match exactly.
  5. Cast signup_ts to a real timestamp and add signup_date.
  6. Drop exact duplicate records.

Validation (row level):
  Every cleaned row is checked. Rows that pass go to silver.sellers.
  Rows that fail any check go to silver.sellers_quarantine with a
  failed_checks column listing every check they failed, so bad data
  never reaches gold but is never silently thrown away either.
"""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.config import (
    BRONZE_SELLERS,
    EMAIL_PATTERN,
    SILVER_QUARANTINE,
    SILVER_SELLERS,
    VALID_COUNTRIES,
)

TEXT_COLUMNS = [
    "seller_id",
    "business_name",
    "full_name",
    "email",
    "phone",
    "street",
    "city",
    "state",
    "country",
    "bank_account",
    "device_id",
    "ip_address",
    "signup_ts",
]


def normalize_phone(col: F.Column) -> F.Column:
    digits = F.regexp_replace(col, r"[^0-9]", "")
    # "+1 555 123 4567" becomes 15551234567, so strip the country code.
    has_us_prefix = (F.length(digits) == 11) & digits.startswith("1")
    return F.when(has_us_prefix, F.substring(digits, 2, 10)).otherwise(digits)


def blank(col: str) -> F.Column:
    return F.col(col).isNull() | (F.col(col) == "")


def clean_sellers(bronze: DataFrame) -> DataFrame:
    df = bronze.drop("_ingested_at", "_source_file")

    for c in TEXT_COLUMNS:
        df = df.withColumn(c, F.trim(F.col(c)))

    df = (
        df.withColumn("email", F.lower("email"))
        .withColumn("phone", normalize_phone(F.col("phone")))
        .withColumn("country", F.upper("country"))
        .withColumn("device_id", F.lower("device_id"))
        .withColumn("bank_account", F.upper(F.regexp_replace("bank_account", r"\s", "")))
        # Keep the raw value so a bad timestamp can be inspected in quarantine.
        .withColumn("signup_ts_raw", F.col("signup_ts"))
        .withColumn("signup_ts", F.to_timestamp("signup_ts", "yyyy-MM-dd HH:mm:ss"))
        .withColumn("signup_date", F.to_date("signup_ts"))
    )

    # Cleaning first means duplicates that only differed by spacing or
    # formatting now match exactly and get removed.
    return df.dropDuplicates()


def row_checks() -> dict[str, F.Column]:
    """Each check is a name and a condition that is TRUE when the row FAILS."""
    return {
        "missing_seller_id": blank("seller_id"),
        "missing_email": blank("email"),
        "invalid_email": ~blank("email") & ~F.coalesce(F.col("email").rlike(EMAIL_PATTERN), F.lit(False)),
        "invalid_signup_ts": F.col("signup_ts").isNull(),
        "invalid_phone": F.coalesce(F.length("phone"), F.lit(0)) != 10,
        "unknown_country": ~F.coalesce(F.col("country").isin(VALID_COUNTRIES), F.lit(False)),
    }


def validate(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Splits cleaned rows into (valid, quarantined)."""
    failures = [F.when(cond, F.lit(name)) for name, cond in row_checks().items()]
    checked = df.withColumn("failed_checks", F.concat_ws(",", *failures))

    valid = checked.filter(F.col("failed_checks") == "").drop("failed_checks", "signup_ts_raw")
    quarantined = checked.filter(F.col("failed_checks") != "").withColumn(
        "_quarantined_at", F.current_timestamp()
    )
    return valid, quarantined


def build_silver(spark: SparkSession) -> dict:
    bronze = spark.read.parquet(str(BRONZE_SELLERS))
    cleaned = clean_sellers(bronze)
    valid, quarantined = validate(cleaned)

    valid.write.mode("overwrite").parquet(str(SILVER_SELLERS))
    quarantined.write.mode("overwrite").parquet(str(SILVER_QUARANTINE))

    # Read back from disk so the counts reflect exactly what was written.
    silver = spark.read.parquet(str(SILVER_SELLERS))
    quarantine = spark.read.parquet(str(SILVER_QUARANTINE))

    stats = {
        "bronze_rows": bronze.count(),
        "after_dedup_rows": cleaned.count(),
        "silver_rows": silver.count(),
        "quarantined_rows": quarantine.count(),
    }
    stats["duplicates_removed"] = stats["bronze_rows"] - stats["after_dedup_rows"]

    print(
        f"[silver] {stats['bronze_rows']:,} rows in, {stats['duplicates_removed']:,} duplicates removed, "
        f"{stats['quarantined_rows']:,} quarantined, {stats['silver_rows']:,} valid sellers out"
    )
    return {"silver": silver, "quarantine": quarantine, "stats": stats}
