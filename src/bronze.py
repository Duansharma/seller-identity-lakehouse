"""Bronze layer: land the raw data exactly as it arrived.

Nothing is cleaned or changed here. Every column is kept as a string so
a bad value upstream can never break ingestion. We only add metadata
about when and where each row came from, so any record can be traced
back to its source file.
"""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.config import BRONZE_SELLERS, LANDING_DIR
from src.storage import join


def build_bronze(spark: SparkSession) -> DataFrame:
    raw = (
        spark.read.option("header", True)
        .option("inferSchema", False)  # keep everything as raw strings
        .csv(join(LANDING_DIR, "*.csv"))
    )

    bronze = raw.withColumn("_ingested_at", F.current_timestamp()).withColumn(
        "_source_file", F.input_file_name()
    )

    bronze.write.mode("overwrite").parquet(str(BRONZE_SELLERS))
    print(f"[bronze] wrote {bronze.count():,} rows to {BRONZE_SELLERS}")
    return bronze
