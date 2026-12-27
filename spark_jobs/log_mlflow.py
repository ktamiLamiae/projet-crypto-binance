"""[M3/M2 interface] Enregistre le dernier run MLlib dans MLflow.

Lit la dernière ligne de `gold.ml_runs`, charge le modèle Spark MLlib et
l'enregistre dans MLflow (run + Model Registry). Le script s'exécute avec
l'image Spark du projet (qui contient mlflow==2.14.1).

Exemple :
  spark-submit log_mlflow.py \
    --tracking-uri http://mlflow:5000 \
    --metrics-table s3a://lakehouse/gold/ml_runs \
    --model-path s3a://lakehouse/models/gbt_v1 \
    --model-version gbt_v1 \
    --registered-model binance_direction_gbt
"""
from __future__ import annotations

import argparse

import mlflow
import mlflow.spark
from pyspark.ml import PipelineModel
from pyspark.sql import functions as F

from common import get_spark


def main() -> None:
    parser = argparse.ArgumentParser(description="Logger le dernier modèle dans MLflow")
    parser.add_argument("--tracking-uri", default="http://mlflow:5000")
    parser.add_argument("--experiment", default="binance_direction")
    parser.add_argument("--metrics-table", default="s3a://lakehouse/gold/ml_runs")
    parser.add_argument("--run-id", default=None, help="Run_id précis dans la table de métriques")
    parser.add_argument("--model-path", default="s3a://lakehouse/models/gbt_v1")
    parser.add_argument("--model-version", default="gbt_v1")
    parser.add_argument("--registered-model", default="binance_direction_gbt")
    args = parser.parse_args()

    spark = get_spark("log_mlflow")
    spark.sparkContext.setLogLevel("WARN")

    metrics = spark.read.format("delta").load(args.metrics_table)
    if args.run_id:
        metrics = metrics.filter(F.col("run_id") == args.run_id)
    row = metrics.orderBy(F.col("run_timestamp").desc()).limit(1).collect()[0].asDict()
    print(f"Dernier run ML : {row['run_id']} ({row['model_type']})")
    print(f"Modèle         : {args.model_path}")

    model = PipelineModel.load(args.model_path)
    mlflow.set_tracking_uri(args.tracking_uri)
    mlflow.set_experiment(args.experiment)

    with mlflow.start_run(run_name=row["run_id"]) as run:
        mlflow.set_tags(
            {
                "source": "binance_m2_pipeline",
                "model_version": args.model_version,
                "delta_run_id": row["run_id"],
            }
        )
        mlflow.log_params(
            {
                "model_type": row["model_type"],
                "features": row["features"],
                "model_version": args.model_version,
                "model_path": args.model_path,
            }
        )
        for key, value in row.items():
            if isinstance(value, bool):
                continue
            if isinstance(value, (int, float)):
                mlflow.log_metric(key, float(value))
        model_info = mlflow.spark.log_model(
            model,
            artifact_path="model",
            registered_model_name=args.registered_model or None,
        )
        print(f"MLflow run_id  : {run.info.run_id}")
        print(f"Modèle MLflow  : {model_info.model_uri}")
        print(f"Registered as  : {args.registered_model}")

    spark.stop()


if __name__ == "__main__":
    main()
