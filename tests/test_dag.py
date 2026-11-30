"""Checks the Airflow DAG loads and runs the stages in order.

Skipped when Airflow is not installed, since the pipeline itself does not
need it. Install it with: pip install -r requirements-airflow.txt
"""

from pathlib import Path

import pytest

pytest.importorskip("airflow")

from airflow.models.dagbag import DagBag  # noqa: E402

DAG_FOLDER = Path(__file__).resolve().parent.parent / "dags"
EXPECTED_ORDER = ["generate", "bronze", "silver", "quality_gate", "entities", "rings", "gold", "evaluate"]


@pytest.fixture(scope="module")
def dag():
    bag = DagBag(dag_folder=str(DAG_FOLDER), include_examples=False)
    assert bag.import_errors == {}
    return bag.dags["seller_identity_lakehouse"]


def test_tasks_run_in_medallion_order(dag):
    order, task = [], dag.get_task("generate")
    while task:
        order.append(task.task_id)
        downstream = list(task.downstream_list)
        assert len(downstream) <= 1
        task = downstream[0] if downstream else None
    assert order == EXPECTED_ORDER


def test_quality_gate_is_not_retried(dag):
    assert dag.get_task("quality_gate").retries == 0
    assert dag.get_task("silver").retries == 1


def test_dag_does_not_backfill(dag):
    assert dag.catchup is False
