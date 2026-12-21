"""Bronze : Kafka -> Delta Lake (Membre 1).

Lit le topic des trades Binance, conserve le JSON brut et ajoute les
métadonnées techniques. Écrit dans `s3a://lakehouse/bronze/trades`.

Le job est prévu pour tourner en continu (spark-submit).
"""
from __future__ import annotations

import os

from pyspark.sql import functions as F

from common import BRONZE, BRONZE_CHECKPOINT, get_spark

KAFKA_SERVERS = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC_TRADES", "binance.trades.raw")


def main() -> None:
    spark = get_spark("kafka_to_bronze")
    spark.sparkContext.setLogLevel("WARN")

    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_SERVERS)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
    )

    bronze = (
        raw.select(
            F.col("value").cast("string").alias("raw_json"),
            F.col("topic").alias("kafka_topic"),
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
            F.col("timestamp").alias("kafka_timestamp"),
            F.current_timestamp().alias("ingestion_timestamp"),
        )
        .withColumn("source", F.lit("binance_ws"))
        .withColumn("ingestion_date", F.to_date("ingestion_timestamp"))
    )

    query = (
        bronze.writeStream.format("delta")
        .outputMode("append")
        .option("checkpointLocation", BRONZE_CHECKPOINT)
        .partitionBy("ingestion_date")
        .trigger(processingTime="30 seconds")
        .start(BRONZE)
    )
    query.awaitTermination()


if __name__ == "__main__":
    main()
