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
        .config("spark.hadoop.fs.s3a.secret.key", os.getenv("MINIO_ROOT_PASSWORD", ""))
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .getOrCreate()
    )


BRONZE = os.getenv("BRONZE_PATH", "s3a://bronze/trades")
SILVER = os.getenv("SILVER_PATH", "s3a://silver/trades")
GOLD = os.getenv("GOLD_PATH", "s3a://gold/metrics_1m")
PREDICTIONS = os.getenv("PRED_PATH", "s3a://gold/predictions")

QUARANTINE_PATH = os.getenv("QUARANTINE_PATH", "s3a://quarantine/trades")
SILVER_CHECKPOINT = os.getenv("SILVER_CHECKPOINT", "s3a://silver/_checkpoints/trades")
INVALID_CHECKPOINT = os.getenv("INVALID_CHECKPOINT", "s3a://quarantine/_checkpoints/invalid")

# Mode développement : lire les mocks locaux au lieu de MinIO
USE_MOCKS = os.getenv("USE_MOCKS", "0") == "1"
MOCK_SILVER = "/opt/mocks/silver_trades.parquet"
MOCK_GOLD = "/opt/mocks/gold_metrics.parquet"
