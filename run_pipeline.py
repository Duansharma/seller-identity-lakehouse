"""Runs the full pipeline: generate, bronze, silver, quality checks,
entity resolution, fraud rings, gold, evaluate.

Usage:
    python run_pipeline.py
    python run_pipeline.py --num-sellers 50000 --skip-generate
    python run_pipeline.py --strict     # stop before gold if a quality check fails
"""

import argparse
import sys
import time

from src.bronze import build_bronze
from src.entity_resolution import build_entities
from src.evaluate import evaluate
from src.fraud_rings import build_rings
from src.generate_data import generate
from src.quality import build_quality_report
from src.gold import build_gold
from src.silver import build_silver
from src.spark_session import get_spark


def main() -> None:
    parser = argparse.ArgumentParser(description="Run the seller identity lakehouse pipeline.")
    parser.add_argument("--num-sellers", type=int, default=10_000)
    parser.add_argument("--fraud-rate", type=float, default=0.05)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--bad-row-rate", type=float, default=0.015)
    parser.add_argument("--skip-generate", action="store_true", help="Reuse existing landing data.")
    parser.add_argument("--strict", action="store_true",
                        help="Stop before gold if any table level quality check fails.")
    args = parser.parse_args()

    start = time.time()

    if not args.skip_generate:
        generate(num_sellers=args.num_sellers, days=30, duplicate_rate=0.03,
                 fraud_rate=args.fraud_rate, seed=args.seed, bad_row_rate=args.bad_row_rate)

    spark = get_spark()
    build_bronze(spark)
    silver = build_silver(spark)

    report = build_quality_report(silver["silver"], silver["quarantine"], silver["stats"])
    if report["status"] == "FAILED" and args.strict:
        print("[quality] strict mode: stopping before gold because a quality check failed")
        spark.stop()
        sys.exit(1)

    build_entities(spark)
    build_rings(spark)
    gold = build_gold(spark)

    print("\nSample of gold.seller_risk_features (highest risk first):")
    (
        gold["seller_risk_features"]
        .select("seller_id", "accounts_per_entity", "entities_sharing_bank",
                "addresses_sharing_device", "people_at_address", "risk_score", "risk_tier", "risk_reasons")
        .orderBy("risk_score", ascending=False)
        .show(5, truncate=False)
    )

    evaluate(spark)
    print(f"Pipeline finished in {time.time() - start:.1f}s")
    spark.stop()


if __name__ == "__main__":
    main()
