"""DAG manuel de rétention : VACUUM des tables Delta.

Déclenchable manuellement dans Airflow (schedule=None). En production, on peut
le planifier mensuellement après revue de la politique de rétention.
"""
from __future__ import annotations

from datetime import datetime

from airflow import DAG
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

SPARK_CONF = {
    "spark.driver.host": "airflow",
    "spark.driver.bindAddress": "0.0.0.0",
    "spark.sql.extensions": "io.delta.sql.DeltaSparkSessionExtension",
    "spark.sql.catalog.spark_catalog": "org.apache.spark.sql.delta.catalog.DeltaCatalog",
}

with DAG(
    dag_id="binance_retention",
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False,
    tags=["binance", "governance", "retention", "vacuum"],
) as dag:
    vacuum = SparkSubmitOperator(
        task_id="retention_vacuum",
        application="/opt/spark_jobs/retention_vacuum.py",
        application_args=["--policy-path", "/opt/governance/retention_policy.json"],
        conn_id="spark_default",
        deploy_mode="client",
        conf=SPARK_CONF,
    )
