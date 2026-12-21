"""DAG Gouvernance : contrôles qualité + publication catalogue/lignage."""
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
    dag_id="binance_governance",
    start_date=datetime(2025, 1, 1),
    schedule="0 2 * * *",
    catchup=False,
    tags=["binance", "governance", "quality", "lineage"],
) as dag:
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
    quality >> catalog
