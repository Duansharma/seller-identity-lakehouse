"""Scores the risk features against the hidden fraud labels.

This is the only place the labels are read. It answers two questions:
  1. Of the sellers we flagged, how many were really fraud? (precision)
  2. Of the real fraud, how much did we flag? (recall)

A seller counts as flagged when its risk tier is medium or high.
"""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.config import GOLD_RISK_FEATURES, LABELS_DIR


def load_labels(spark: SparkSession) -> DataFrame:
    return (
        spark.read.option("header", True)
        .csv(str(LABELS_DIR / "fraud_labels.csv"))
        .withColumn("is_fraud", F.col("is_fraud").cast("int"))
    )


def evaluate(spark: SparkSession) -> dict:
    labels_path = LABELS_DIR / "fraud_labels.csv"
    if not labels_path.exists():
        print("[evaluate] no labels file found, skipping")
        return {}

    risk = spark.read.parquet(str(GOLD_RISK_FEATURES))
    df = risk.join(load_labels(spark), "seller_id", "left").withColumn(
        "flagged", F.col("risk_tier").isin("medium", "high")
    )

    counts = df.agg(
        F.sum(F.when(F.col("flagged") & (F.col("is_fraud") == 1), 1).otherwise(0)).alias("tp"),
        F.sum(F.when(F.col("flagged") & (F.col("is_fraud") == 0), 1).otherwise(0)).alias("fp"),
        F.sum(F.when(~F.col("flagged") & (F.col("is_fraud") == 1), 1).otherwise(0)).alias("fn"),
    ).first()
    tp, fp, fn = counts["tp"], counts["fp"], counts["fn"]
    precision = tp / (tp + fp) if tp + fp else 0.0
    recall = tp / (tp + fn) if tp + fn else 0.0

    print("\n[evaluate] Sellers by risk tier and true label:")
    (
        df.groupBy("risk_tier")
        .agg(
            F.count("*").alias("sellers"),
            F.sum("is_fraud").alias("actual_fraud"),
        )
        .withColumn("fraud_share", F.round(F.col("actual_fraud") / F.col("sellers"), 3))
        .orderBy(F.expr("CASE risk_tier WHEN 'high' THEN 1 WHEN 'medium' THEN 2 ELSE 3 END"))
        .show(truncate=False)
    )

    print("[evaluate] Recall by fraud pattern (share of each pattern flagged):")
    (
        df.filter(F.col("is_fraud") == 1)
        .groupBy("fraud_pattern")
        .agg(
            F.count("*").alias("fraud_sellers"),
            F.sum(F.col("flagged").cast("int")).alias("flagged"),
            F.round(F.avg("risk_score"), 1).alias("avg_score"),
        )
        .withColumn("recall", F.round(F.col("flagged") / F.col("fraud_sellers"), 3))
        .orderBy("fraud_pattern")
        .show(truncate=False)
    )

    print("[evaluate] False positives (honest sellers flagged) by reason:")
    (
        df.filter(F.col("flagged") & (F.col("is_fraud") == 0))
        .groupBy("risk_reasons")
        .count()
        .orderBy(F.desc("count"))
        .show(truncate=False)
    )

    quarantined_fraud = (
        load_labels(spark).filter(F.col("is_fraud") == 1)
        .join(risk.select("seller_id"), "seller_id", "left_anti")
        .count()
    )
    print(f"[evaluate] {quarantined_fraud:,} fraud sellers never reached gold (quarantined), "
          "so they are not counted in recall")
    print(f"[evaluate] flagged {tp + fp:,} sellers: precision {precision:.1%}, recall {recall:.1%}")
    return {"tp": tp, "fp": fp, "fn": fn, "precision": precision, "recall": recall}
