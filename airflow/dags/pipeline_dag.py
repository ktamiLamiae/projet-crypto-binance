import os
from datetime import datetime

from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import BranchPythonOperator
from airflow.utils.trigger_rule import TriggerRule
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator


def choose_input_mode():
    if os.getenv("USE_MOCKS", "0") == "1":
        return "skip_bronze"
    return "bronze_to_silver"


SPARK_CONF = {
    "spark.driver.host": "airflow",
    "spark.driver.bindAddress": "0.0.0.0",
}

SPARK_PACKAGES = (
    "io.delta:delta-spark_2.12:3.2.0,"
    "org.apache.hadoop:hadoop-aws:3.3.4,"
    "com.amazonaws:aws-java-sdk-bundle:1.12.262"
)

with DAG(
    dag_id="binance_pipeline",
    start_date=datetime(2025, 1, 1),
    schedule="@hourly",
    catchup=False,
    tags=["binance", "kappa"],
) as dag:

    select_mode = BranchPythonOperator(
        task_id="select_input_mode",
        python_callable=choose_input_mode,
    )

    skip_bronze = EmptyOperator(task_id="skip_bronze")

    silver = SparkSubmitOperator(
        task_id="bronze_to_silver",
        application="/opt/spark_jobs/bronze_to_silver.py",
        conn_id="spark_default",
        deploy_mode="client",
        packages=SPARK_PACKAGES,
        conf=SPARK_CONF,
    )

    gold = SparkSubmitOperator(
        task_id="build_gold_metrics",
        application="/opt/spark_jobs/build_gold_metrics.py",
        conn_id="spark_default",
        deploy_mode="client",
        packages=SPARK_PACKAGES,
        conf=SPARK_CONF,
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )

    train = SparkSubmitOperator(
        task_id="train_ml_model",
        application="/opt/spark_jobs/train_ml_model.py",
        conn_id="spark_default",
        deploy_mode="client",
        packages=SPARK_PACKAGES,
        conf=SPARK_CONF,
    )

    infer = SparkSubmitOperator(
        task_id="batch_inference",
        application="/opt/spark_jobs/batch_inference.py",
        conn_id="spark_default",
        deploy_mode="client",
        packages=SPARK_PACKAGES,
        conf=SPARK_CONF,
    )

    select_mode >> [skip_bronze, silver]
    [skip_bronze, silver] >> gold

    gold >> train >> infer
