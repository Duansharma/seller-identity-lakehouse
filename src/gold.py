"""Gold layer: business ready tables built from silver.

This version has one table: how many sellers signed up each day in
each country. Later steps add fraud risk features here.
"""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.config import GOLD_DAILY_SIGNUPS, SILVER_SELLERS


def daily_signups_by_country(silver: DataFrame) -> DataFrame:
    return (
        silver.groupBy("signup_date", "country")
        .agg(F.countDistinct("seller_id").alias("new_sellers"))
        .orderBy("signup_date", "country")
    )


def build_gold(spark: SparkSession) -> DataFrame:
    silver = spark.read.parquet(str(SILVER_SELLERS))
    gold = daily_signups_by_country(silver)

    gold.write.mode("overwrite").parquet(str(GOLD_DAILY_SIGNUPS))
    print(f"[gold] wrote {gold.count():,} rows to {GOLD_DAILY_SIGNUPS}")
    return gold
