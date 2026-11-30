"""Data quality report for each pipeline run.

Row level checks live in silver.py and decide which rows are
quarantined. This module adds table level checks that look at a run as
a whole, then writes a JSON report and prints a summary. Each run is kept under
quality_reports/runs/ (one line per run, queryable with Athena) and the
newest is also written to quality_reports/latest.json.

  silver_to_bronze_ratio   silver did not lose too many rows
  quarantine_rate          not too many rows failed row level checks
  unique_seller_id         every seller_id in silver appears once
  null_rate_<column>       key columns in silver are almost never null

A failed table check marks the run FAILED. With --strict the pipeline
stops there, before gold is built from bad data.
"""

import json
from datetime import datetime, timezone

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.config import (
    MAX_NULL_RATE,
    MAX_QUARANTINE_RATE,
    MIN_SILVER_TO_BRONZE_RATIO,
    NULL_CHECK_COLUMNS,
    QUALITY_DIR,
)
from src.storage import join, write_text


def check(name: str, value: float, threshold: float, passed: bool) -> dict:
    return {"check": name, "value": round(value, 4), "threshold": threshold, "passed": passed}


def table_checks(silver: DataFrame, stats: dict) -> list[dict]:
    results = []

    ratio = stats["silver_rows"] / stats["bronze_rows"] if stats["bronze_rows"] else 0.0
    results.append(check("silver_to_bronze_ratio", ratio, MIN_SILVER_TO_BRONZE_RATIO,
                         ratio >= MIN_SILVER_TO_BRONZE_RATIO))

    deduped = stats["after_dedup_rows"]
    q_rate = stats["quarantined_rows"] / deduped if deduped else 0.0
    results.append(check("quarantine_rate", q_rate, MAX_QUARANTINE_RATE, q_rate <= MAX_QUARANTINE_RATE))

    distinct_ids = silver.select("seller_id").distinct().count()
    dup_ids = stats["silver_rows"] - distinct_ids
    results.append(check("unique_seller_id", dup_ids, 0, dup_ids == 0))

    null_counts = silver.agg(
        *[F.sum(F.when(F.col(c).isNull() | (F.col(c) == ""), 1).otherwise(0)).alias(c)
          for c in NULL_CHECK_COLUMNS]
    ).first()
    for c in NULL_CHECK_COLUMNS:
        rate = (null_counts[c] or 0) / stats["silver_rows"] if stats["silver_rows"] else 0.0
        results.append(check(f"null_rate_{c}", rate, MAX_NULL_RATE, rate <= MAX_NULL_RATE))

    return results


def failures_by_check(quarantine: DataFrame) -> dict:
    """How many quarantined rows failed each row level check."""
    rows = (
        quarantine.select(F.explode(F.split("failed_checks", ",")).alias("check"))
        .groupBy("check")
        .count()
        .orderBy(F.desc("count"))
        .collect()
    )
    return {r["check"]: r["count"] for r in rows}


def build_quality_report(silver: DataFrame, quarantine: DataFrame, stats: dict) -> dict:
    run_at = datetime.now(timezone.utc)
    results = table_checks(silver, stats)
    report = {
        "run_at": run_at.isoformat(timespec="seconds"),
        "status": "PASSED" if all(r["passed"] for r in results) else "FAILED",
        "row_counts": stats,
        "row_check_failures": failures_by_check(quarantine),
        "table_checks": results,
    }

    # Run history: one JSON object per line, the format Athena can query.
    run_path = join(QUALITY_DIR, "runs", f"run_{run_at.strftime('%Y%m%dT%H%M%SZ')}.json")
    write_text(run_path, json.dumps(report))
    # Latest run, pretty printed for people and read by the quality gate.
    write_text(join(QUALITY_DIR, "latest.json"), json.dumps(report, indent=2))

    print_summary(report)
    print(f"[quality] report written to {run_path}")
    return report


def print_summary(report: dict) -> None:
    print(f"\n[quality] run status: {report['status']}")
    print("[quality] row check failures:")
    for name, count in report["row_check_failures"].items():
        print(f"    {name:<22} {count:>5,}")
    print("[quality] table checks:")
    for r in report["table_checks"]:
        mark = "PASS" if r["passed"] else "FAIL"
        print(f"    {mark}  {r['check']:<26} value={r['value']:<8} threshold={r['threshold']}")
