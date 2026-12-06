"""[Membre 2] Inférence batch avec le dernier modèle -> table predictions."""
import os

from pyspark.ml import PipelineModel
from pyspark.sql import functions as F
from pyspark.sql.functions import vector_to_array

from common import GOLD, MOCK_GOLD, PREDICTIONS, USE_MOCKS, get_spark


def main():
    spark = get_spark("batch_inference")
    df = spark.read.parquet(MOCK_GOLD) if USE_MOCKS else spark.read.format("delta").load(GOLD)
    model = PipelineModel.load(os.getenv("MODEL_PATH", "/tmp/model_gbt"))

    out = (
        model.transform(df)
        .select("symbol", "window_start",
                F.col("prediction").cast("int").alias("prediction"),
                vector_to_array("probability")[1].alias("probability"))
        .withColumn("model_version", F.lit(os.getenv("MODEL_VERSION", "dev")))
    )
    if USE_MOCKS:
        out.show(5)
    else:
        out.write.format("delta").mode("overwrite").save(PREDICTIONS)


if __name__ == "__main__":
    main()
