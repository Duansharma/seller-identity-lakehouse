"""Gold layer: business ready tables built from silver.

Tables:
  daily_signups_by_country  new sellers per day per country
  seller_risk_features      one row per seller with fraud signals, a
                            risk score and a risk tier. Uses the entity
                            links from silver.seller_entities and the
                            fraud rings, and also keeps the Step 3 and
                            Step 5 scores for comparison
  fraud_rings, fraud_ring_members   written by fraud_rings.py

The risk features only use what a real fraud team would have: the
seller data itself. The hidden fraud labels are never read here.
"""

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from src.config import (
    GOLD_DAILY_SIGNUPS,
    GOLD_RING_MEMBERS,
    GOLD_FRAUD_RINGS,
    GOLD_RISK_FEATURES,
    BASELINE_RISK_RULES,
    HIGH_RISK_SCORE,
    MEDIUM_RISK_SCORE,
    RISK_RULES,
    SILVER_ENTITIES,
    STEP5_RISK_RULES,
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
    """How many sellers (including this one) share each identity attribute.

    Raw account counts are kept, and entity aware counts are added next to
    them: distinct people sharing a bank account or living at an address,
    and distinct addresses using a device.
    """

    def count_over(*cols: str) -> F.Column:
        return F.count("*").over(Window.partitionBy(*cols))

    def distinct_over(value: str, *cols: str) -> F.Column:
        return F.size(F.collect_set(value).over(Window.partitionBy(*cols)))

    return (
        df.withColumn("address_key", F.lower(F.concat_ws("|", "street", "city", "state")))
        .withColumn("_name_norm", F.regexp_replace(F.lower(F.trim("full_name")), r"\s+", " "))
        .withColumn("sellers_sharing_bank", count_over("bank_account"))
        .withColumn("sellers_sharing_device", count_over("device_id"))
        .withColumn("sellers_sharing_phone", count_over("phone"))
        .withColumn("sellers_at_address", count_over("address_key"))
        .withColumn("entities_sharing_bank", distinct_over("entity_id", "bank_account"))
        .withColumn("people_at_address", distinct_over("entity_id", "address_key"))
        .withColumn("addresses_sharing_device", distinct_over("address_key", "device_id"))
        # Distinct spellings of the name across one person's accounts. An
        # owner with several stores uses the same name every time; someone
        # hiding extra accounts changes it slightly.
        .withColumn("name_variants_per_entity",
                    distinct_over("_name_norm", "entity_id"))
        .withColumn("likely_same_person_at_address",
                    F.col("sellers_at_address") > F.col("people_at_address"))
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


def tier(score: F.Column) -> F.Column:
    return (
        F.when(score >= HIGH_RISK_SCORE, "high")
        .when(score >= MEDIUM_RISK_SCORE, "medium")
        .otherwise("low")
    )


def add_risk_score(df: DataFrame, rules: dict, prefix: str = "") -> DataFrame:
    """Rule based score: each signal that fires adds points, capped at 100.

    With a prefix (for example "baseline_") the score, tier and reasons
    are written to prefixed columns and the flags are not kept.
    """
    score = F.lit(0)
    fired = []
    for signal, (feature, threshold, points) in rules.items():
        flag = F.col(feature) >= threshold
        if not prefix:
            df = df.withColumn(f"flag_{signal}", flag)
            flag = F.col(f"flag_{signal}")
        score = score + F.when(flag, points).otherwise(0)
        fired.append(F.when(flag, F.lit(signal)))

    score_col = f"{prefix}risk_score"
    return (
        df.withColumn(score_col, F.least(score, F.lit(100)))
        .withColumn(f"{prefix}risk_tier", tier(F.col(score_col)))
        # Human readable list of why a seller was flagged, for reviewers.
        .withColumn(f"{prefix}risk_reasons", F.concat_ws(",", *fired))
    )


def add_ring_features(df: DataFrame, members: DataFrame, rings: DataFrame) -> DataFrame:
    """Ring membership. Sellers outside any ring count as a ring of 1 person."""
    ring_cols = rings.select("ring_id", "ring_size", "ring_people", "ring_signup_span_hours", "ring_reason")
    return (
        df.join(members.select("seller_id", "ring_id"), "seller_id", "left")
        .join(ring_cols, "ring_id", "left")
        .withColumn("ring_size", F.coalesce("ring_size", F.col("accounts_per_entity")))
        .withColumn("ring_people", F.coalesce("ring_people", F.lit(1)))
    )


def seller_risk_features(silver: DataFrame, entities: DataFrame,
                         members: DataFrame, rings: DataFrame) -> DataFrame:
    df = silver.join(entities.select("seller_id", "entity_id", "accounts_per_entity"), "seller_id", "left")
    df = add_shared_attribute_counts(df)
    df = add_signup_velocity(df)
    df = add_ring_features(df, members, rings)
    df = add_risk_score(df, BASELINE_RISK_RULES, prefix="baseline_")
    df = add_risk_score(df, STEP5_RISK_RULES, prefix="step5_")
    df = add_risk_score(df, RISK_RULES)

    flag_cols = [f"flag_{s}" for s in RISK_RULES]
    return df.select(
        "seller_id",
        "entity_id",
        "signup_ts",
        "country",
        "accounts_per_entity",
        "name_variants_per_entity",
        "sellers_sharing_bank",
        "entities_sharing_bank",
        "sellers_sharing_device",
        "addresses_sharing_device",
        "sellers_sharing_phone",
        "sellers_at_address",
        "people_at_address",
        "likely_same_person_at_address",
        "device_signups_24h",
        "subnet_signups_24h",
        "ring_id",
        "ring_size",
        "ring_people",
        "ring_signup_span_hours",
        "ring_reason",
        *flag_cols,
        "risk_score",
        "risk_tier",
        "risk_reasons",
        "baseline_risk_score",
        "baseline_risk_tier",
        "baseline_risk_reasons",
        "step5_risk_score",
        "step5_risk_tier",
    )


def build_gold(spark: SparkSession) -> dict[str, DataFrame]:
    silver = spark.read.parquet(str(SILVER_SELLERS))

    daily = daily_signups_by_country(silver)
    daily.write.mode("overwrite").parquet(str(GOLD_DAILY_SIGNUPS))
    print(f"[gold] wrote {daily.count():,} rows to {GOLD_DAILY_SIGNUPS}")

    entities = spark.read.parquet(str(SILVER_ENTITIES))
    members = spark.read.parquet(str(GOLD_RING_MEMBERS))
    rings = spark.read.parquet(str(GOLD_FRAUD_RINGS))
    risk = seller_risk_features(silver, entities, members, rings)
    risk.write.mode("overwrite").parquet(str(GOLD_RISK_FEATURES))
    risk = spark.read.parquet(str(GOLD_RISK_FEATURES))
    print(f"[gold] wrote {risk.count():,} rows to {GOLD_RISK_FEATURES}")

    return {"daily_signups_by_country": daily, "seller_risk_features": risk}
