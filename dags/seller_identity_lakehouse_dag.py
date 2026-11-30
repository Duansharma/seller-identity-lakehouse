"""Airflow DAG for the seller identity lakehouse.

Runs every stage as its own task, in medallion order:

    generate >> bronze >> silver >> quality_gate >> entities >> rings >> gold >> evaluate

The quality gate fails the run when a table level check fails, so
entity resolution, rings and gold never run on bad data. Each task reads
and writes Parquet on disk, so a failed task can be retried on its own.

Setup:
    export LAKEHOUSE_DATA_DIR=/path/to/data     # where tables are written
    export PYTHONPATH=/path/to/seller-identity-lakehouse
    cp dags/seller_identity_lakehouse_dag.py $AIRFLOW_HOME/dags/

Task functions are imported inside each callable, not at the top of the
file. Airflow parses DAG files often, and importing PySpark on every
parse would slow the scheduler down.
"""

from datetime import datetime, timedelta

from airflow import DAG

try:  # Airflow 3
    from airflow.providers.standard.operators.python import PythonOperator
except ImportError:  # Airflow 2
    from airflow.operators.python import PythonOperator


def _run(task_name: str, task_kwargs: dict | None = None, **context):
    """Calls one function from src/tasks.py.

    Airflow also passes its run context (dag, ti, logical_date, ...) as
    keyword arguments. Those are collected in `context` and not forwarded,
    so the pipeline code stays independent of Airflow.
    """
    from src import tasks

    return getattr(tasks, task_name)(**(task_kwargs or {}))


default_args = {
    "owner": "data-engineering",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="seller_identity_lakehouse",
    description="Seller identity data: bronze, silver, entity resolution, fraud rings and risk scores",
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["seller-identity", "medallion", "fraud"],
) as dag:
    generate = PythonOperator(
        task_id="generate",
        python_callable=_run,
        op_kwargs={"task_name": "generate_task", "task_kwargs": {"num_sellers": 10_000}},
        doc_md="Writes a fresh synthetic seller feed to landing. In production this "
               "would be a sensor waiting for the upstream file instead.",
    )
    bronze = PythonOperator(task_id="bronze", python_callable=_run,
                            op_kwargs={"task_name": "bronze_task"})
    silver = PythonOperator(task_id="silver", python_callable=_run,
                            op_kwargs={"task_name": "silver_task"},
                            doc_md="Cleans, deduplicates, quarantines bad rows and writes the quality report.")
    quality_gate = PythonOperator(task_id="quality_gate", python_callable=_run,
                                  op_kwargs={"task_name": "quality_gate_task"},
                                  retries=0,  # bad data won't fix itself on retry
                                  doc_md="Fails the run if any table level quality check failed.")
    entities = PythonOperator(task_id="entities", python_callable=_run,
                              op_kwargs={"task_name": "entities_task"})
    rings = PythonOperator(task_id="rings", python_callable=_run,
                           op_kwargs={"task_name": "rings_task"})
    gold = PythonOperator(task_id="gold", python_callable=_run,
                          op_kwargs={"task_name": "gold_task"})
    evaluate = PythonOperator(task_id="evaluate", python_callable=_run,
                              op_kwargs={"task_name": "evaluate_task"},
                              doc_md="Scores the run against the synthetic fraud labels.")

    generate >> bronze >> silver >> quality_gate >> entities >> rings >> gold >> evaluate
