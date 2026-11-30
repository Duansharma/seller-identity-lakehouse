"""Scores the pipeline against the hidden fraud labels.

This is the only place the labels are read. It answers:
  1. Of the sellers we flagged, how many were really fraud? (precision)
  2. Of the real fraud, how much did we flag? (recall)
  3. How does the current score compare with the Step 3 baseline and
     the Step 5 score? All three are computed on the same data.
  4. Did entity resolution link the near duplicate accounts correctly?
  5. Do the fraud rings line up with the planted fraud groups?

A seller counts as flagged when its risk tier is medium or high.
"""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.config import GOLD_FRAUD_RINGS, GOLD_RING_MEMBERS, GOLD_RISK_FEATURES, LABELS_DIR, SILVER_ENTITIES
from src.storage import exists, join

FLAGGED_TIERS = ["medium", "high"]


def load_labels(spark: SparkSession) -> DataFrame:
    return (
        spark.read.option("header", True)
        .csv(join(LABELS_DIR, "fraud_labels.csv"))
        .withColumn("is_fraud", F.col("is_fraud").cast("int"))
    )


def precision_recall(df: DataFrame, tier_col: str) -> dict:
    flagged = F.col(tier_col).isin(FLAGGED_TIERS)
    fraud = F.col("is_fraud") == 1
    c = df.agg(
        F.sum(F.when(flagged & fraud, 1).otherwise(0)).alias("tp"),
        F.sum(F.when(flagged & ~fraud, 1).otherwise(0)).alias("fp"),
        F.sum(F.when(~flagged & fraud, 1).otherwise(0)).alias("fn"),
    ).first()
    tp, fp, fn = c["tp"], c["fp"], c["fn"]
    return {
        "flagged": tp + fp, "tp": tp, "fp": fp, "fn": fn,
        "precision": tp / (tp + fp) if tp + fp else 0.0,
        "recall": tp / (tp + fn) if tp + fn else 0.0,
    }


def evaluate_entities(spark: SparkSession, labels: DataFrame) -> dict:
    """Checks entity links against the planted near duplicate groups.

    A near duplicate group is fully resolved when all of its accounts end
    up in one entity. A link is wrong when it joins accounts that belong
    to different real people.
    """
    ent = spark.read.parquet(str(SILVER_ENTITIES)).join(labels, "seller_id")

    near_dup = ent.filter(F.col("fraud_pattern") == "near_duplicate_identity")
    groups = near_dup.groupBy("fraud_group_id").agg(
        F.countDistinct("entity_id").alias("entities"), F.count("*").alias("accounts"))
    resolved = groups.filter("entities = 1 AND accounts > 1").count()
    total_groups = groups.filter("accounts > 1").count()

    # Entities with more than one account, and what kind of sellers are in them.
    multi = ent.filter("accounts_per_entity > 1").groupBy("entity_id").agg(
        F.collect_set("fraud_pattern").alias("patterns"),
        F.countDistinct("fraud_group_id").alias("groups"),
        F.max("is_fraud").alias("any_fraud"),
    )
    linked_near_dup = multi.filter(F.array_contains("patterns", "near_duplicate_identity")
                                   & (F.size("patterns") == 1) & (F.col("groups") == 1)).count()
    linked_honest = multi.filter("any_fraud = 0").count()
    mixed = multi.count() - linked_near_dup - linked_honest

    print("\n[evaluate] Entity resolution:")
    print(f"    near duplicate groups fully linked into one entity: {resolved}/{total_groups}")
    print(f"    multi account entities: {multi.count()} "
          f"({linked_near_dup} near duplicate fraud, {linked_honest} honest same owner, {mixed} other)")
    return {"near_dup_groups_resolved": resolved, "near_dup_groups": total_groups,
            "multi_account_entities": multi.count(), "honest_same_owner": linked_honest,
            "other_links": mixed}


def evaluate_rings(spark: SparkSession, labels: DataFrame) -> dict:
    """Compares suspicious rings with the planted ring style fraud groups."""
    rings = spark.read.parquet(str(GOLD_FRAUD_RINGS))
    members = spark.read.parquet(str(GOLD_RING_MEMBERS)).join(labels, "seller_id")
    susp_members = members.join(rings.filter("is_suspicious_ring").select("ring_id"), "ring_id")

    kinds = susp_members.groupBy("ring_id").agg(
        F.max("is_fraud").alias("any_fraud"), F.min("is_fraud").alias("all_fraud"),
        F.countDistinct("fraud_group_id").alias("groups"))
    pure = kinds.filter("all_fraud = 1 AND groups = 1").count()
    merged = kinds.filter("all_fraud = 1 AND groups > 1").count()
    honest = kinds.filter("any_fraud = 0").count()
    mixed = kinds.filter("any_fraud = 1 AND all_fraud = 0").count()

    # For each planted group, is every member inside one suspicious ring?
    # Only sellers that reached silver; quarantined ones can't be in a ring.
    in_silver = spark.read.parquet(str(SILVER_ENTITIES)).select("seller_id")
    groups = labels.filter(F.col("fraud_pattern").isin("device_farm", "shared_bank_account")).join(
        in_silver, "seller_id")
    caught = (
        groups.join(susp_members.select("seller_id", "ring_id"), "seller_id", "left")
        .groupBy("fraud_pattern", "fraud_group_id")
        .agg(F.count("*").alias("members"), F.count("ring_id").alias("in_ring"),
             F.countDistinct("ring_id").alias("rings"))
    )
    print("\n[evaluate] Fraud rings:")
    print(f"    suspicious rings: {kinds.count()} ({pure} one planted group each, {merged} merging "
          f"planted groups, {honest} all honest, {mixed} mixing honest and fraud)")
    for r in caught.groupBy("fraud_pattern").agg(
            F.count("*").alias("groups"),
            F.sum(F.when((F.col("in_ring") == F.col("members")) & (F.col("rings") == 1), 1)
                  .otherwise(0)).alias("whole"),
            F.sum(F.when(F.col("in_ring") == 0, 1).otherwise(0)).alias("missed")).orderBy("fraud_pattern").collect():
        print(f"    {r['fraud_pattern']}: {r['whole']}/{r['groups']} groups found whole in one ring, "
              f"{r['missed']} not in any suspicious ring")
    return {"suspicious_rings": kinds.count(), "pure": pure, "merged": merged,
            "honest": honest, "mixed": mixed}


def evaluate(spark: SparkSession) -> dict:
    if not exists(join(LABELS_DIR, "fraud_labels.csv")):
        print("[evaluate] no labels file found, skipping")
        return {}

    labels = load_labels(spark).cache()
    risk = spark.read.parquet(str(GOLD_RISK_FEATURES))
    df = risk.join(labels, "seller_id", "left").withColumn(
        "flagged", F.col("risk_tier").isin(FLAGGED_TIERS)
    ).cache()

    print("\n[evaluate] Sellers by risk tier and true label (current score):")
    (
        df.groupBy("risk_tier")
        .agg(F.count("*").alias("sellers"), F.sum("is_fraud").alias("actual_fraud"))
        .withColumn("fraud_share", F.round(F.col("actual_fraud") / F.col("sellers"), 3))
        .orderBy(F.expr("CASE risk_tier WHEN 'high' THEN 1 WHEN 'medium' THEN 2 ELSE 3 END"))
        .show(truncate=False)
    )

    print("[evaluate] Recall by fraud pattern, baseline vs Step 5 vs current:")
    (
        df.filter(F.col("is_fraud") == 1)
        .groupBy("fraud_pattern")
        .agg(
            F.count("*").alias("fraud_sellers"),
            F.round(F.avg(F.col("baseline_risk_tier").isin(FLAGGED_TIERS).cast("int")), 3)
            .alias("baseline_recall"),
            F.round(F.avg(F.col("step5_risk_tier").isin(FLAGGED_TIERS).cast("int")), 3)
            .alias("step5_recall"),
            F.round(F.avg(F.col("flagged").cast("int")), 3).alias("current_recall"),
        )
        .orderBy("fraud_pattern")
        .show(truncate=False)
    )

    print("[evaluate] False positives (honest sellers flagged) by reason, current score:")
    (
        df.filter(F.col("flagged") & (F.col("is_fraud") == 0))
        .groupBy("risk_reasons")
        .count()
        .orderBy(F.desc("count"))
        .show(truncate=False)
    )

    ent_stats = evaluate_entities(spark, labels)
    ring_stats = evaluate_rings(spark, labels)

    quarantined_fraud = (
        labels.filter(F.col("is_fraud") == 1)
        .join(risk.select("seller_id"), "seller_id", "left_anti")
        .count()
    )
    print(f"\n[evaluate] {quarantined_fraud:,} fraud sellers never reached gold (quarantined), "
          "so they are not counted in recall")

    baseline = precision_recall(df, "baseline_risk_tier")
    step5 = precision_recall(df, "step5_risk_tier")
    current = precision_recall(df, "risk_tier")
    print("[evaluate] Score comparison (same data):")
    print(f"    {'':<10}{'flagged':>9}{'precision':>11}{'recall':>9}")
    for name, m in (("baseline", baseline), ("step5", step5), ("current", current)):
        print(f"    {name:<10}{m['flagged']:>9,}{m['precision']:>11.1%}{m['recall']:>9.1%}")
    print(f"[evaluate] flagged {current['flagged']:,} sellers: "
          f"precision {current['precision']:.1%}, recall {current['recall']:.1%}")
    return {"baseline": baseline, "step5": step5, "current": current,
            "entities": ent_stats, "rings": ring_stats}
