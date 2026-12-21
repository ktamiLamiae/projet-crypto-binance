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
DEPTH = os.getenv("DEPTH_PATH", "s3a://lakehouse/silver/depth")
GOLD = os.getenv("GOLD_PATH", "s3a://lakehouse/gold/market_metrics_1m")
FEATURES = os.getenv("FEATURES_PATH", "s3a://lakehouse/gold/ml_features_1m")
MODELS = os.getenv("MODEL_ROOT", "s3a://lakehouse/models")
ML_RUNS = os.getenv("ML_RUNS_PATH", "s3a://lakehouse/gold/ml_runs")
PREDICTIONS = os.getenv("PRED_PATH", "s3a://lakehouse/gold/ml_predictions")
QUARANTINE_PATH = os.getenv("QUARANTINE_PATH", "s3a://lakehouse/quarantine/trades")
BRONZE_CHECKPOINT = os.getenv(
    "BRONZE_CHECKPOINT", "s3a://lakehouse/_checkpoints/bronze_trades"
)
SILVER_CHECKPOINT = os.getenv(
    "SILVER_CHECKPOINT", "s3a://lakehouse/_checkpoints/silver_trades"
)
INVALID_CHECKPOINT = os.getenv(
    "INVALID_CHECKPOINT", "s3a://lakehouse/_checkpoints/quarantine_trades"
)
# Mode développement : lire les mocks locaux au lieu de MinIO
USE_MOCKS = os.getenv("USE_MOCKS", "0") == "1"
MOCK_SILVER = "/opt/mocks/silver_trades.parquet"
MOCK_GOLD = "/opt/mocks/gold_metrics.parquet"
