"""[Membre 3] DAG d'orchestration. Squelette : remplacer les echo par les vrais appels."""
from datetime import datetime

from airflow import DAG
from airflow.operators.bash import BashOperator

SPARK = "docker exec spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/spark_jobs"

with DAG(
    dag_id="binance_pipeline",
    start_date=datetime(2025, 1, 1),
    schedule="@hourly",
    catchup=False,
    tags=["binance", "kappa"],
) as dag:
    silver = BashOperator(task_id="bronze_to_silver", bash_command=f"{SPARK}/bronze_to_silver.py")
    gold = BashOperator(task_id="build_gold_metrics", bash_command=f"{SPARK}/build_gold_metrics.py")
    train = BashOperator(task_id="train_ml_model", bash_command=f"{SPARK}/train_ml_model.py")
    infer = BashOperator(task_id="batch_inference", bash_command=f"{SPARK}/batch_inference.py")

    silver >> gold >> train >> infer
