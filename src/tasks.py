"""One function per pipeline stage, shared by run_pipeline.py and the
Airflow DAG.

Every stage reads its inputs from disk and writes its outputs to disk,
so each one can run as a separate Airflow task (a separate process) and
can be retried on its own.

The quality gate is its own stage: it reads the report silver wrote and
raises DataQualityError if a table level check failed, which stops
everything downstream from running on bad data.
"""

import json

from src.bronze import build_bronze
from src.config import QUALITY_DIR
from src.entity_resolution import build_entities
from src.evaluate import evaluate
from src.fraud_rings import build_rings
from src.generate_data import generate
from src.gold import build_gold
from src.quality import build_quality_report
from src.silver import build_silver
from src.spark_session import get_spark
from src.storage import join, read_text


class DataQualityError(Exception):
    """Raised when a table level quality check fails."""


def generate_task(num_sellers: int = 10_000, fraud_rate: float = 0.05,
                  bad_row_rate: float = 0.015, seed: int = 42) -> None:
    generate(num_sellers=num_sellers, days=30, duplicate_rate=0.03,
             fraud_rate=fraud_rate, seed=seed, bad_row_rate=bad_row_rate)


def bronze_task() -> None:
    build_bronze(get_spark())


def silver_task() -> dict:
    """Builds silver and the quality report, and returns the report."""
    silver = build_silver(get_spark())
    return build_quality_report(silver["silver"], silver["quarantine"], silver["stats"])


def quality_gate_task() -> None:
    report = json.loads(read_text(join(QUALITY_DIR, "latest.json")))
    failed = [c["check"] for c in report["table_checks"] if not c["passed"]]
    if failed:
        raise DataQualityError(f"quality checks failed: {', '.join(failed)}")
    print("[quality] gate passed")


def entities_task() -> None:
    build_entities(get_spark())


def rings_task() -> None:
    build_rings(get_spark())


def gold_task() -> None:
    build_gold(get_spark())


def evaluate_task() -> dict:
    return evaluate(get_spark())
