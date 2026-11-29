"""Runs the full pipeline: generate data, bronze, silver, gold, then evaluate.

Usage:
    python run_pipeline.py
    python run_pipeline.py --num-sellers 50000 --skip-generate
"""

import argparse
import time

from src.bronze import build_bronze
from src.evaluate import evaluate
from src.generate_data import generate
from src.gold import build_gold
from src.silver import build_silver
from src.spark_session import get_spark


def main() -> None:
    parser = argparse.ArgumentParser(description="Run the seller identity lakehouse pipeline.")
    parser.add_argument("--num-sellers", type=int, default=10_000)
    parser.add_argument("--fraud-rate", type=float, default=0.05)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--skip-generate", action="store_true", help="Reuse existing landing data.")
    args = parser.parse_args()

    start = time.time()

    if not args.skip_generate:
        generate(num_sellers=args.num_sellers, days=30, duplicate_rate=0.03,
                 fraud_rate=args.fraud_rate, seed=args.seed)

    spark = get_spark()
    build_bronze(spark)
    build_silver(spark)
    gold = build_gold(spark)

    print("\nSample of gold.seller_risk_features (highest risk first):")
    (
        gold["seller_risk_features"]
        .select("seller_id", "sellers_sharing_bank", "sellers_sharing_device",
                "sellers_at_address", "device_signups_24h", "risk_score", "risk_tier", "risk_reasons")
        .orderBy("risk_score", ascending=False)
        .show(5, truncate=False)
    )

    evaluate(spark)
    print(f"Pipeline finished in {time.time() - start:.1f}s")
    spark.stop()


if __name__ == "__main__":
    main()
