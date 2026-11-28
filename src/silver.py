"""Silver layer: clean and standardize the bronze data.

Rules applied in this version:
  1. Trim stray spaces from every text column.
  2. Lowercase emails so the same address always matches.
  3. Reduce phone numbers to digits only (and drop a leading US 1).
  4. Uppercase country codes, lowercase device IDs, and remove spaces
     from bank accounts so shared accounts match exactly.
  5. Cast signup_ts to a real timestamp and add signup_date.
  6. Drop exact duplicate records.
"""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.config import BRONZE_SELLERS, SILVER_SELLERS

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
        .withColumn("signup_ts", F.to_timestamp("signup_ts", "yyyy-MM-dd HH:mm:ss"))
        .withColumn("signup_date", F.to_date("signup_ts"))
    )

    # Cleaning first means duplicates that only differed by spacing or
    # formatting now match exactly and get removed.
    return df.dropDuplicates()


def build_silver(spark: SparkSession) -> DataFrame:
    bronze = spark.read.parquet(str(BRONZE_SELLERS))
    silver = clean_sellers(bronze)

    silver.write.mode("overwrite").parquet(str(SILVER_SELLERS))
    before, after = bronze.count(), silver.count()
    print(f"[silver] {before:,} rows in, {after:,} rows out ({before - after:,} duplicates removed)")
    return silver
