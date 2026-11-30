"""Tests for the Athena DDL generator and the example queries.

There is no Athena here, so the checks use Spark as a stand-in:
  1. The Spark to Athena type mapping, including nested types.
  2. Each generated DDL, turned into Spark's CREATE TABLE ... USING form,
     declares exactly the schema of the Parquet it points at.
  3. Every example query in sql/athena/queries runs against real
     pipeline output. They stick to SQL that Athena (Trino) and Spark
     both accept.
"""

import os
import re
import subprocess
import sys
from pathlib import Path

import pytest
from pyspark.sql import types as T

from src.athena import TABLES, athena_type, create_table_ddl, generate_ddl, quality_runs_ddl

PROJECT_ROOT = Path(__file__).resolve().parent.parent
QUERIES = sorted((PROJECT_ROOT / "sql" / "athena" / "queries").glob("*.sql"))
DATABASE = "seller_identity"


@pytest.mark.parametrize("spark_type, expected", [
    (T.StringType(), "string"),
    (T.LongType(), "bigint"),
    (T.IntegerType(), "int"),
    (T.DoubleType(), "double"),
    (T.BooleanType(), "boolean"),
    (T.TimestampType(), "timestamp"),
    (T.DateType(), "date"),
    (T.DecimalType(10, 2), "decimal(10,2)"),
    (T.ArrayType(T.StringType()), "array<string>"),
    (T.MapType(T.StringType(), T.LongType()), "map<string,bigint>"),
    (T.StructType([T.StructField("a", T.IntegerType()), T.StructField("b", T.ArrayType(T.DoubleType()))]),
     "struct<a:int,b:array<double>>"),
])
def test_athena_type_mapping(spark_type, expected):
    assert athena_type(spark_type) == expected


def test_unknown_type_is_an_error():
    with pytest.raises(ValueError):
        athena_type(T.NullType())


def test_ddl_shape():
    schema = T.StructType([T.StructField("seller_id", T.StringType()), T.StructField("score", T.IntegerType())])
    ddl = create_table_ddl("db", "gold_x", schema, "${LAKEHOUSE_S3_ROOT}/gold/x")
    assert ddl.startswith("CREATE EXTERNAL TABLE IF NOT EXISTS db.gold_x (")
    assert "`seller_id` string,\n  `score` int" in ddl
    assert "STORED AS PARQUET" in ddl
    assert "LOCATION '${LAKEHOUSE_S3_ROOT}/gold/x/'" in ddl


def as_spark_ddl(ddl: str, data_root: Path) -> str:
    """Athena DDL to Spark's equivalent, pointed at local files."""
    ddl = ddl.replace("CREATE EXTERNAL TABLE", "CREATE TABLE")
    ddl = ddl.replace("STORED AS PARQUET", "USING parquet")
    ddl = re.sub(r"ROW FORMAT SERDE '[^']+'", "USING json", ddl)
    ddl = re.sub(r"TBLPROPERTIES \([^)]*\);?", "", ddl)
    return ddl.replace("${LAKEHOUSE_S3_ROOT}", str(data_root)).rstrip().rstrip(";")


@pytest.fixture(scope="module")
def pipeline_output(tmp_path_factory):
    """One small pipeline run in a temp folder, in its own process."""
    data_root = tmp_path_factory.mktemp("lakehouse")
    env = {**os.environ, "LAKEHOUSE_DATA_DIR": str(data_root)}
    env.pop("AWS_ENDPOINT_URL", None)
    result = subprocess.run([sys.executable, "run_pipeline.py", "--num-sellers", "800"],
                            cwd=PROJECT_ROOT, env=env, capture_output=True, text=True, timeout=900)
    assert result.returncode == 0, result.stderr[-3000:]
    return data_root


@pytest.fixture(scope="module")
def athena_tables(spark, pipeline_output):
    ddl = generate_ddl(spark, DATABASE, data_root=str(pipeline_output))
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {DATABASE}")
    for table, statement in ddl.items():
        spark.sql(f"DROP TABLE IF EXISTS {DATABASE}.{table}")
        spark.sql(as_spark_ddl(statement, pipeline_output))
    yield ddl
    spark.sql(f"DROP DATABASE IF EXISTS {DATABASE} CASCADE")


def test_ddl_covers_every_table_plus_quality_runs(athena_tables):
    assert set(athena_tables) == set(TABLES) | {"quality_runs"}


@pytest.mark.parametrize("table", sorted(TABLES))
def test_declared_schema_matches_the_parquet(spark, athena_tables, pipeline_output, table):
    declared = spark.table(f"{DATABASE}.{table}").schema
    actual = spark.read.parquet(str(pipeline_output / TABLES[table])).schema
    assert [(f.name, f.dataType) for f in declared] == [(f.name, f.dataType) for f in actual]
    assert spark.table(f"{DATABASE}.{table}").count() > 0


def test_quality_runs_table_reads_the_report_history(spark, athena_tables):
    row = spark.table(f"{DATABASE}.quality_runs").first()
    assert row["status"] == "PASSED"
    assert row["row_counts"]["silver_rows"] > 0
    assert {c["check"] for c in row["table_checks"]} >= {"quarantine_rate", "unique_seller_id"}


def test_quality_runs_ddl_is_static():
    assert "quality_reports/runs/" in quality_runs_ddl(DATABASE)


@pytest.mark.parametrize("query_file", QUERIES, ids=[q.stem for q in QUERIES])
def test_example_query_runs(spark, athena_tables, query_file):
    sql = query_file.read_text().strip().rstrip(";")
    rows = spark.sql(sql).collect()
    assert rows, f"{query_file.name} returned no rows"
