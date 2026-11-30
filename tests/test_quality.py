"""Tests for table level quality checks and the Airflow quality gate."""

import json

import pytest

from src import tasks
from src.quality import table_checks
from tests.conftest import seller


def stats(bronze, dedup, silver, quarantined):
    return {"bronze_rows": bronze, "after_dedup_rows": dedup,
            "silver_rows": silver, "quarantined_rows": quarantined}


def results_by_name(results):
    return {r["check"]: r["passed"] for r in results}


def test_healthy_run_passes_every_check(sellers_df):
    df = sellers_df([seller() for _ in range(20)])
    results = results_by_name(table_checks(df, stats(21, 20, 20, 0)))
    assert all(results.values())


def test_large_row_loss_fails_ratio_check(sellers_df):
    df = sellers_df([seller() for _ in range(5)])
    results = results_by_name(table_checks(df, stats(100, 100, 5, 0)))
    assert results["silver_to_bronze_ratio"] is False


def test_high_quarantine_rate_fails(sellers_df):
    df = sellers_df([seller() for _ in range(90)])
    results = results_by_name(table_checks(df, stats(100, 100, 90, 10)))
    assert results["quarantine_rate"] is False


def test_repeated_seller_id_fails_uniqueness(sellers_df):
    df = sellers_df([seller(seller_id="S1"), seller(seller_id="S1"), seller()])
    results = results_by_name(table_checks(df, stats(3, 3, 3, 0)))
    assert results["unique_seller_id"] is False


def test_empty_key_column_fails_null_rate(sellers_df):
    df = sellers_df([seller(device_id=None)] + [seller() for _ in range(9)])
    results = results_by_name(table_checks(df, stats(10, 10, 10, 0)))
    assert results["null_rate_device_id"] is False
    assert results["null_rate_bank_account"] is True


def write_report(tmp_path, monkeypatch, passed):
    monkeypatch.setattr(tasks, "QUALITY_DIR", tmp_path)
    report = {"table_checks": [{"check": "quarantine_rate", "passed": passed}]}
    (tmp_path / "latest.json").write_text(json.dumps(report))


def test_quality_gate_passes_good_report(tmp_path, monkeypatch):
    write_report(tmp_path, monkeypatch, passed=True)
    tasks.quality_gate_task()


def test_quality_gate_stops_bad_report(tmp_path, monkeypatch):
    write_report(tmp_path, monkeypatch, passed=False)
    with pytest.raises(tasks.DataQualityError, match="quarantine_rate"):
        tasks.quality_gate_task()
