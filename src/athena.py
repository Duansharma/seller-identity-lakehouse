"""Generates Athena table definitions from the Parquet the pipeline wrote.

Writing CREATE TABLE statements by hand means the column types drift from
the data the moment a column is added or changed. Instead this reads the
schema Spark actually wrote for each table and turns it into Athena DDL,
so the catalog always matches the files.

Usage, after a pipeline run (local or on S3):

    python -m src.athena --database seller_identity --out sql/athena/ddl

Each file uses ${LAKEHOUSE_S3_ROOT} for the table location, for example
s3://my-bucket/lakehouse. scripts/aws_setup.sh fills it in.
"""

import argparse
from pathlib import Path

from pyspark.sql import types as T

from src.config import DATA_DIR
from src.storage import join

# Athena table name: folder under the data root.
TABLES = {
    "gold_seller_risk_features": "gold/seller_risk_features",
    "gold_fraud_rings": "gold/fraud_rings",
    "gold_fraud_ring_members": "gold/fraud_ring_members",
    "gold_daily_signups_by_country": "gold/daily_signups_by_country",
    "silver_seller_entities": "silver/seller_entities",
    "silver_sellers_quarantine": "silver/sellers_quarantine",
}

LOCATION_PLACEHOLDER = "${LAKEHOUSE_S3_ROOT}"

SIMPLE_TYPES = {
    T.StringType: "string",
    T.LongType: "bigint",
    T.IntegerType: "int",
    T.ShortType: "smallint",
    T.ByteType: "tinyint",
    T.DoubleType: "double",
    T.FloatType: "float",
    T.BooleanType: "boolean",
    T.TimestampType: "timestamp",
    T.TimestampNTZType: "timestamp",
    T.DateType: "date",
    T.BinaryType: "binary",
}


def athena_type(data_type: T.DataType) -> str:
    """Spark type to the matching Athena (Hive DDL) type."""
    for spark_type, name in SIMPLE_TYPES.items():
        if isinstance(data_type, spark_type):
            return name
    if isinstance(data_type, T.DecimalType):
        return f"decimal({data_type.precision},{data_type.scale})"
    if isinstance(data_type, T.ArrayType):
        return f"array<{athena_type(data_type.elementType)}>"
    if isinstance(data_type, T.MapType):
        return f"map<{athena_type(data_type.keyType)},{athena_type(data_type.valueType)}>"
    if isinstance(data_type, T.StructType):
        fields = ",".join(f"{f.name}:{athena_type(f.dataType)}" for f in data_type.fields)
        return f"struct<{fields}>"
    raise ValueError(f"no Athena type for {data_type}")


def create_table_ddl(database: str, table: str, schema: T.StructType, location: str) -> str:
    columns = ",\n".join(f"  `{f.name}` {athena_type(f.dataType)}" for f in schema.fields)
    return (
        f"CREATE EXTERNAL TABLE IF NOT EXISTS {database}.{table} (\n{columns}\n)\n"
        f"STORED AS PARQUET\n"
        f"LOCATION '{location}/'\n"
        f"TBLPROPERTIES ('parquet.compression'='SNAPPY');\n"
    )


def quality_runs_ddl(database: str) -> str:
    """The quality report history is JSON, one run per line."""
    return (
        f"CREATE EXTERNAL TABLE IF NOT EXISTS {database}.quality_runs (\n"
        "  `run_at` string,\n"
        "  `status` string,\n"
        "  `row_counts` struct<bronze_rows:bigint,after_dedup_rows:bigint,silver_rows:bigint,"
        "quarantined_rows:bigint,duplicates_removed:bigint>,\n"
        "  `row_check_failures` map<string,bigint>,\n"
        "  `table_checks` array<struct<`check`:string,value:double,threshold:double,passed:boolean>>\n"
        ")\n"
        "ROW FORMAT SERDE 'org.openx.data.jsonserde.JsonSerDe'\n"
        f"LOCATION '{LOCATION_PLACEHOLDER}/quality_reports/runs/';\n"
    )


def generate_ddl(spark, database: str, data_root: str = DATA_DIR) -> dict[str, str]:
    """Reads each table's Parquet schema and returns {table name: DDL}."""
    ddl = {}
    for table, folder in TABLES.items():
        schema = spark.read.parquet(join(data_root, folder)).schema
        ddl[table] = create_table_ddl(database, table, schema, f"{LOCATION_PLACEHOLDER}/{folder}")
    ddl["quality_runs"] = quality_runs_ddl(database)
    return ddl


def main() -> None:
    from src.spark_session import get_spark

    parser = argparse.ArgumentParser(description="Generate Athena DDL from the pipeline's Parquet tables.")
    parser.add_argument("--database", default="seller_identity")
    parser.add_argument("--out", default="sql/athena/ddl")
    args = parser.parse_args()

    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    for old in out.glob("*.sql"):
        old.unlink()

    ddl = generate_ddl(get_spark(), args.database)
    for i, (table, statement) in enumerate(ddl.items(), start=1):
        path = out / f"{i:02d}_{table}.sql"
        path.write_text(statement)
        print(f"[athena] wrote {path}")


if __name__ == "__main__":
    main()
