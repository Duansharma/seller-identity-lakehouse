"""Creates one local Spark session for the pipeline.

When the data root (LAKEHOUSE_DATA_DIR) is an S3 URI, the session also
loads Hadoop's S3A connector so Spark can read and write s3:// and
s3a:// paths directly:

  - hadoop-aws 3.3.4, the version that matches the Hadoop 3.3.4 inside
    PySpark 3.5.3, pulled from Maven Central on first use. It brings the
    matching AWS SDK bundle (1.12.262) with it.
  - Credentials come from the standard AWS chain: environment variables,
    the ~/.aws profile, or an IAM role on EC2, EMR or MWAA. Nothing is
    hardcoded and no keys are stored in this repo.
  - AWS_ENDPOINT_URL points S3A at a local stand-in (moto or MinIO) for
    testing. It is not set when running against real AWS.

Set LAKEHOUSE_SPARK_JARS to a comma separated list of local jar files to
skip the Maven download, for example on a machine without internet.
"""

import os

from pyspark.sql import SparkSession

from src.storage import is_s3

HADOOP_AWS_PACKAGE = "org.apache.hadoop:hadoop-aws:3.3.4"


def s3_settings() -> dict:
    """Spark settings that turn on S3 access. Empty when S3 isn't needed."""
    if not (is_s3(os.environ.get("LAKEHOUSE_DATA_DIR", "")) or os.environ.get("LAKEHOUSE_ENABLE_S3")):
        return {}

    settings = {
        # Serve both s3:// (what Athena and the AWS CLI use) and s3a://.
        "spark.hadoop.fs.s3.impl": "org.apache.hadoop.fs.s3a.S3AFileSystem",
        "spark.hadoop.fs.s3a.impl": "org.apache.hadoop.fs.s3a.S3AFileSystem",
        # Standard AWS chain: env vars, ~/.aws profile, then IAM role.
        "spark.hadoop.fs.s3a.aws.credentials.provider": "com.amazonaws.auth.DefaultAWSCredentialsProviderChain",
        "spark.hadoop.fs.s3a.endpoint.region": os.environ.get("AWS_REGION", "us-east-1"),
        # Commit output with fewer renames, which are slow on S3.
        "spark.hadoop.mapreduce.fileoutputcommitter.algorithm.version": "2",
        "spark.sql.parquet.output.committer.class": "org.apache.parquet.hadoop.ParquetOutputCommitter",
    }

    local_jars = os.environ.get("LAKEHOUSE_SPARK_JARS")
    if local_jars:
        settings["spark.jars"] = local_jars
    else:
        settings["spark.jars.packages"] = HADOOP_AWS_PACKAGE

    endpoint = os.environ.get("AWS_ENDPOINT_URL")
    if endpoint:  # local stand-in such as moto or MinIO
        settings.update({
            "spark.hadoop.fs.s3a.endpoint": endpoint,
            "spark.hadoop.fs.s3a.path.style.access": "true",
            "spark.hadoop.fs.s3a.connection.ssl.enabled": str(endpoint.startswith("https")).lower(),
        })
    return settings


def get_spark(app_name: str = "seller-identity-lakehouse") -> SparkSession:
    builder = (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        # Small data, so fewer shuffle partitions keeps runs fast.
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.showConsoleProgress", "false")
    )
    for key, value in s3_settings().items():
        builder = builder.config(key, value)

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark
