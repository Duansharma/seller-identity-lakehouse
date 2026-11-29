"""Gold layer: business ready tables built from silver.

Tables:
  daily_signups_by_country  new sellers per day per country
  seller_risk_features      one row per seller with fraud signals, a
                            risk score and a risk tier

The risk features only use what a real fraud team would have: the
seller data itself. The hidden fraud labels are never read here.
"""

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from src.config import (
    GOLD_DAILY_SIGNUPS,
    GOLD_RISK_FEATURES,
    HIGH_RISK_SCORE,
    MEDIUM_RISK_SCORE,
    RISK_RULES,
    SILVER_SELLERS,
)

SECONDS_PER_DAY = 24 * 3600


def daily_signups_by_country(silver: DataFrame) -> DataFrame:
    return (
        silver.groupBy("signup_date", "country")
        .agg(F.countDistinct("seller_id").alias("new_sellers"))
        .orderBy("signup_date", "country")
    )


def add_shared_attribute_counts(df: DataFrame) -> DataFrame:
    """How many sellers (including this one) share each identity attribute."""

    def count_over(*cols: str) -> F.Column:
        return F.count("*").over(Window.partitionBy(*cols))

    return (
        df.withColumn("address_key", F.lower(F.concat_ws("|", "street", "city", "state")))
        .withColumn("sellers_sharing_bank", count_over("bank_account"))
        .withColumn("sellers_sharing_device", count_over("device_id"))
        .withColumn("sellers_sharing_phone", count_over("phone"))
        .withColumn("sellers_at_address", count_over("address_key"))
    )


def add_signup_velocity(df: DataFrame) -> DataFrame:
    """How many signups came from the same device or IP range within 24 hours.

    Uses a range window on the signup time in seconds, so each seller sees
    every signup from 24 hours before to 24 hours after their own.
    """
    ts = F.col("signup_ts").cast("long")

    def signups_within_24h(key: str) -> F.Column:
        w = Window.partitionBy(key).orderBy(ts).rangeBetween(-SECONDS_PER_DAY, SECONDS_PER_DAY)
        return F.count("*").over(w)

    return (
        df.withColumn("ip_subnet", F.regexp_extract("ip_address", r"^(\d+\.\d+\.\d+)\.", 1))
        .withColumn("device_signups_24h", signups_within_24h("device_id"))
        .withColumn("subnet_signups_24h", signups_within_24h("ip_subnet"))
    )


def add_risk_score(df: DataFrame) -> DataFrame:
    """Rule based score: each signal that fires adds points, capped at 100."""
    score = F.lit(0)
    for signal, (feature, threshold, points) in RISK_RULES.items():
        flag = f"flag_{signal}"
        df = df.withColumn(flag, F.col(feature) >= threshold)
        score = score + F.when(F.col(flag), points).otherwise(0)

    fired = [F.when(F.col(f"flag_{s}"), F.lit(s)) for s in RISK_RULES]

    return (
        df.withColumn("risk_score", F.least(score, F.lit(100)))
        .withColumn(
            "risk_tier",
            F.when(F.col("risk_score") >= HIGH_RISK_SCORE, "high")
            .when(F.col("risk_score") >= MEDIUM_RISK_SCORE, "medium")
            .otherwise("low"),
        )
        # Human readable list of why a seller was flagged, for reviewers.
        .withColumn("risk_reasons", F.concat_ws(",", *fired))
    )


def seller_risk_features(silver: DataFrame) -> DataFrame:
    df = add_shared_attribute_counts(silver)
    df = add_signup_velocity(df)
    df = add_risk_score(df)

    flag_cols = [f"flag_{s}" for s in RISK_RULES]
    return df.select(
        "seller_id",
        "signup_ts",
        "country",
        "sellers_sharing_bank",
        "sellers_sharing_device",
        "sellers_sharing_phone",
        "sellers_at_address",
        "device_signups_24h",
        "subnet_signups_24h",
        *flag_cols,
        "risk_score",
        "risk_tier",
        "risk_reasons",
    )


def build_gold(spark: SparkSession) -> dict[str, DataFrame]:
    silver = spark.read.parquet(str(SILVER_SELLERS))

    daily = daily_signups_by_country(silver)
    daily.write.mode("overwrite").parquet(str(GOLD_DAILY_SIGNUPS))
    print(f"[gold] wrote {daily.count():,} rows to {GOLD_DAILY_SIGNUPS}")

    risk = seller_risk_features(silver)
    risk.write.mode("overwrite").parquet(str(GOLD_RISK_FEATURES))
    risk = spark.read.parquet(str(GOLD_RISK_FEATURES))
    print(f"[gold] wrote {risk.count():,} rows to {GOLD_RISK_FEATURES}")

    return {"daily_signups_by_country": daily, "seller_risk_features": risk}
