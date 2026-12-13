"""Utilitaires partagés par les jobs Spark."""
import os

from pyspark.sql import SparkSession


def get_spark(app_name: str) -> SparkSession:
    endpoint = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
    return (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.hadoop.fs.s3a.endpoint", endpoint)
        .config("spark.hadoop.fs.s3a.access.key", os.getenv("MINIO_ROOT_USER", "minioadmin"))
        .config("spark.hadoop.fs.s3a.secret.key",
                os.getenv("MINIO_ROOT_PASSWORD", "minioadmin123"))
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled",
                str(endpoint.startswith("https://")).lower())
        .config("spark.hadoop.fs.s3a.impl",
                "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
        .getOrCreate()
    )


BRONZE = os.getenv("BRONZE_PATH", "s3a://lakehouse/bronze/trades")
SILVER = os.getenv("SILVER_PATH", "s3a://lakehouse/silver/trades")
GOLD = os.getenv("GOLD_PATH", "s3a://lakehouse/gold/metrics_1m")
PREDICTIONS = os.getenv("PRED_PATH", "s3a://lakehouse/gold/predictions")
# Mode développement : lire les mocks locaux au lieu de MinIO
USE_MOCKS = os.getenv("USE_MOCKS", "0") == "1"
MOCK_SILVER = "/opt/mocks/silver_trades.parquet"
MOCK_GOLD = "/opt/mocks/gold_metrics.parquet"
