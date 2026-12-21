"""[Membre 2] Inférence batch : features Gold -> gold.ml_predictions.

Le modèle est un PipelineModel Spark MLlib entraîné par train_ml_model.py.
Le script est autonome et n'utilise pas MLflow : M3 peut charger le modèle
depuis le chemin produit ou depuis le Model Registry.

Exemple :
  spark-submit batch_inference.py \
    --features-path s3a://lakehouse/gold/ml_features_1m \
    --model-path s3a://lakehouse/models/gbt_v1 \
    --model-version gbt_v1
"""
from __future__ import annotations

import argparse

from pyspark.ml import PipelineModel
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType

from common import get_spark

_probability_of_class_1 = F.udf(
    lambda vector: float(vector[1]) if vector is not None else None,
    DoubleType(),
)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Inférence batch MLlib")
    parser.add_argument("--features-path", default="s3a://lakehouse/gold/ml_features_1m")
    parser.add_argument("--model-path", default="s3a://lakehouse/models/gbt_v1")
    parser.add_argument("--model-version", default="gbt_v1")
    parser.add_argument("--output-path", default="s3a://lakehouse/gold/ml_predictions")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    spark = get_spark("batch_inference")
    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.shuffle.partitions", "8")

    df = spark.read.format("delta").load(args.features_path)
    model = PipelineModel.load(args.model_path)
    print(f"Features lues  : {args.features_path} ({df.count():,} lignes)")
    print(f"Modèle chargé  : {args.model_path} (version {args.model_version})")

    predictions = model.transform(df)

    out = (
        predictions.select(
            "symbol",
            "window_start",
            F.col("prediction").cast("int").alias("prediction"),
            _probability_of_class_1("probability").alias("probability"),
            "close_price",
        )
        .withColumn("model_version", F.lit(args.model_version))
        .withColumn("prediction_time", F.current_timestamp())
    )

    (
        out.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .partitionBy("symbol")
        .save(args.output_path)
    )

    check = spark.read.format("delta").load(args.output_path)
    n = check.count()
    print(f"OK prédictions : {n:,} lignes -> {args.output_path}")
    print("Distribution des prédictions :")
    check.groupBy("prediction").count().orderBy("prediction").show()
    check.orderBy("window_start").show(5, truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()
