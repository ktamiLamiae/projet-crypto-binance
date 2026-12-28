"""DAG Binance : Gold -> ML -> MLflow -> Gouvernance."""
from __future__ import annotations

import os
from datetime import datetime

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.python import ShortCircuitOperator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

MODEL_VERSION = os.getenv("MODEL_VERSION", "gbt_v1")
MODEL_PATH = f"s3a://lakehouse/models/{MODEL_VERSION}"
FEATURES_PATH = "s3a://lakehouse/gold/ml_features_1m"

SPARK_CONF = {
    "spark.driver.host": "airflow",
    "spark.driver.bindAddress": "0.0.0.0",
    "spark.sql.extensions": "io.delta.sql.DeltaSparkSessionExtension",
    "spark.sql.catalog.spark_catalog": "org.apache.spark.sql.delta.catalog.DeltaCatalog",
}


with DAG(
    dag_id="binance_pipeline",
    start_date=datetime(2025, 1, 1),
    schedule="0 * * * *",
    catchup=False,
    max_active_runs=1,
    tags=["binance", "kappa", "reel", "governance"],
    params={"run_retention": Param(False, type="boolean", description="Lancer VACUUM à la fin")},
) as dag:
    features = SparkSubmitOperator(
        task_id="build_features",
        application="/opt/spark_jobs/build_features.py",
        application_args=[
            "--input-path", "s3a://lakehouse/gold/market_metrics_1m",
            "--output-path", FEATURES_PATH,
        ],
        conn_id="spark_default",
        deploy_mode="client",
        conf=SPARK_CONF,
    )

    train = SparkSubmitOperator(
        task_id="train_ml_model",
        application="/opt/spark_jobs/train_ml_model.py",
        application_args=[
            "--features-path", FEATURES_PATH,
            "--model-version", MODEL_VERSION,
            "--model-path", MODEL_PATH,
        ],
        conn_id="spark_default",
        deploy_mode="client",
        conf=SPARK_CONF,
    )

    log_model = SparkSubmitOperator(
        task_id="log_mlflow",
        application="/opt/spark_jobs/log_mlflow.py",
        application_args=[
            "--tracking-uri", "http://mlflow:5000",
            "--metrics-table", "s3a://lakehouse/gold/ml_runs",
            "--model-path", MODEL_PATH,
            "--model-version", MODEL_VERSION,
            "--registered-model", "binance_direction_gbt",
        ],
        conn_id="spark_default",
        deploy_mode="client",
        conf=SPARK_CONF,
    )

    infer = SparkSubmitOperator(
        task_id="batch_inference",
        application="/opt/spark_jobs/batch_inference.py",
        application_args=[
            "--features-path", FEATURES_PATH,
            "--model-path", MODEL_PATH,
            "--model-version", MODEL_VERSION,
        ],
        conn_id="spark_default",
        deploy_mode="client",
        conf=SPARK_CONF,
    )

    quality = SparkSubmitOperator(
        task_id="run_data_quality",
        application="/opt/spark_jobs/data_quality.py",
        application_args=["--rules-path", "/opt/governance/quality_rules.json"],
        conn_id="spark_default",
        deploy_mode="client",
        conf=SPARK_CONF,
    )

    catalog = SparkSubmitOperator(
        task_id="publish_catalog_and_lineage",
        application="/opt/spark_jobs/publish_governance_catalog.py",
        application_args=[
            "--catalog-path", "/opt/governance/catalog.json",
            "--lineage-path", "/opt/governance/lineage.json",
        ],
        conn_id="spark_default",
        deploy_mode="client",
        conf=SPARK_CONF,
    )

    retention_gate = ShortCircuitOperator(
        task_id="check_run_retention",
        python_callable=lambda **context: bool(context["params"]["run_retention"]),
    )

    vacuum = SparkSubmitOperator(
        task_id="retention_vacuum",
        application="/opt/spark_jobs/retention_vacuum.py",
        application_args=["--policy-path", "/opt/governance/retention_policy.json"],
        conn_id="spark_default",
        deploy_mode="client",
        conf=SPARK_CONF,
    )

    features >> train >> log_model >> infer
    infer >> quality >> catalog >> retention_gate >> vacuum