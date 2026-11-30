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

from src.config import GOLD_RISK_FEATURES
from src.spark_session import get_spark
from src.tasks import (
    DataQualityError,
    bronze_task,
    entities_task,
    evaluate_task,
    generate_task,
    gold_task,
    quality_gate_task,
    rings_task,
    silver_task,
)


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
        generate_task(num_sellers=args.num_sellers, fraud_rate=args.fraud_rate,
                      bad_row_rate=args.bad_row_rate, seed=args.seed)
    bronze_task()
    silver_task()

    try:
        quality_gate_task()
    except DataQualityError as err:
        if args.strict:
            print(f"[quality] strict mode: stopping before gold because {err}")
            sys.exit(1)
        print(f"[quality] continuing despite: {err}")

    entities_task()
    rings_task()
    gold_task()

    risk = get_spark().read.parquet(str(GOLD_RISK_FEATURES))
    print("\nSample of gold.seller_risk_features (highest risk first):")
    (
        risk.select("seller_id", "accounts_per_entity", "entities_sharing_bank",
                    "ring_people", "people_at_address", "risk_score", "risk_tier", "risk_reasons")
        .orderBy("risk_score", ascending=False)
        .show(5, truncate=False)
    )

    evaluate_task()
    print(f"Pipeline finished in {time.time() - start:.1f}s")
    get_spark().stop()


if __name__ == "__main__":
    main()
