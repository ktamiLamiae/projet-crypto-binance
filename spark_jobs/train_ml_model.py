"""[Membre 2] Entraînement Spark MLlib (GBT) + suivi MLflow."""
import os

import mlflow
from pyspark.ml import Pipeline
from pyspark.ml.classification import GBTClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import VectorAssembler

from common import GOLD, MOCK_GOLD, USE_MOCKS, get_spark

FEATURES = ["return_1m", "volatility", "volume", "trade_count", "vwap", "buy_sell_ratio"]


def main():
    spark = get_spark("train_ml_model")
    df = spark.read.parquet(MOCK_GOLD) if USE_MOCKS else spark.read.format("delta").load(GOLD)
    df = df.dropna(subset=FEATURES + ["label_up_next"]).withColumnRenamed("label_up_next", "label")

    # TODO : un split temporel serait plus rigoureux (évite la fuite de données)
    train, test = df.randomSplit([0.8, 0.2], seed=42)

    pipe = Pipeline(stages=[
        VectorAssembler(inputCols=FEATURES, outputCol="features", handleInvalid="skip"),
        GBTClassifier(labelCol="label", featuresCol="features", maxIter=50),
    ])

    mlflow.set_tracking_uri(os.getenv("MLFLOW_URI", "http://mlflow:5000"))
    mlflow.set_experiment("binance_direction")
    with mlflow.start_run():
        model = pipe.fit(train)
        auc = BinaryClassificationEvaluator(labelCol="label").evaluate(model.transform(test))
        mlflow.log_param("features", ",".join(FEATURES))
        mlflow.log_metric("auc", auc)
        mlflow.spark.log_model(
            model,
            artifact_path="model"
        )
        model.write().overwrite().save(os.getenv("MODEL_PATH", "/tmp/model_gbt"))
        print(f"AUC = {auc:.4f}")


if __name__ == "__main__":
    main()
