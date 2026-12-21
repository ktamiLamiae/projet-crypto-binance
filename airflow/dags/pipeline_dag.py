"""DAG Airflow — pipeline Binance (Membre 3).

En mode mocks (USE_MOCKS=1), le DAG saute l'ingestion Bronze/Silver et exécute :
    Gold reprocess -> features -> entraînement MLlib -> inférence.

En mode réel, la tâche `bronze_to_silver` est le job streaming M1. Pour un
véritable pipeline batch, il faudra la remplacer par un job batch ou la sortir
du DAG (les streams tournent en service permanent).
"""
from __future__ import annotations

import os
from datetime import datetime

from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import BranchPythonOperator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.utils.trigger_rule import TriggerRule

USE_MOCKS = os.getenv("USE_MOCKS", "0") == "1"
MODEL_VERSION = os.getenv("MODEL_VERSION", "gbt_v1")

if USE_MOCKS:
    SILVER_INPUT = "s3a://lakehouse/mock/silver/trades"
    DEPTH_INPUT = "s3a://lakehouse/mock/silver/depth"
else:
    SILVER_INPUT = "s3a://lakehouse/silver/trades"
    DEPTH_INPUT = "s3a://lakehouse/silver/depth"

MODEL_PATH = f"s3a://lakehouse/models/{MODEL_VERSION}"
FEATURES_PATH = "s3a://lakehouse/gold/ml_features_1m"

SPARK_CONF = {
    "spark.driver.host": "airflow",
    "spark.driver.bindAddress": "0.0.0.0",
    "spark.sql.extensions": "io.delta.sql.DeltaSparkSessionExtension",
    "spark.sql.catalog.spark_catalog": "org.apache.spark.sql.delta.catalog.DeltaCatalog",
}


def choose_input_mode():
    return "skip_bronze" if USE_MOCKS else "bronze_to_silver"


with DAG(
    dag_id="binance_pipeline",
    start_date=datetime(2025, 1, 1),
    schedule="@hourly",
    catchup=False,
    tags=["binance", "kappa", "m2"],
) as dag:
    select_mode = BranchPythonOperator(
        task_id="select_input_mode",
        python_callable=choose_input_mode,
    )
    skip_bronze = EmptyOperator(task_id="skip_bronze")

    # Job streaming M1 : à ne lancer que si l'ingestion réelle est active.
    bronze_silver = SparkSubmitOperator(
        task_id="bronze_to_silver",
        application="/opt/spark_jobs/bronze_to_silver.py",
        conn_id="spark_default",
        deploy_mode="client",
        conf=SPARK_CONF,
    )

    gold = SparkSubmitOperator(
        task_id="build_gold_metrics",
        application="/opt/spark_jobs/build_gold_metrics.py",
        application_args=[
            "--mode", "reprocess",
            "--input-path", SILVER_INPUT,
            "--depth-path", DEPTH_INPUT,
        ],
        conn_id="spark_default",
        deploy_mode="client",
        conf=SPARK_CONF,
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )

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

    select_mode >> [skip_bronze, bronze_silver]
    [skip_bronze, bronze_silver] >> gold
    gold >> features >> train >> log_model >> infer
