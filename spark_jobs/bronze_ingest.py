
import os
from pyspark.sql.functions import col, current_timestamp, to_date

from common import (
    get_spark,
    BRONZE,
    SILVER,
    QUARANTINE_PATH,
    SILVER_CHECKPOINT,
    INVALID_CHECKPOINT,
)

KAFKA_SERVERS = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC_TRADES", "binance-trades")


spark = get_spark("kafka_to_bronze")
spark.sparkContext.setLogLevel("WARN")

raw = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_SERVERS)
    .option("subscribe", KAFKA_TOPIC)
    .option("startingOffsets", "earliest")
    .option("failOnDataLoss", "false")
    .load()
)

bronze = (
    raw.select(
        col("value").cast("string").alias("raw_json"),
        col("topic"),
        col("partition").alias("kafka_partition"),
        col("offset").alias("kafka_offset"),
        col("timestamp").alias("kafka_timestamp"),
        current_timestamp().alias("ingestion_time")
    )
    .withColumn("ingestion_date", to_date(col("ingestion_time")))
)

query = (
    bronze.writeStream
    .format("parquet")
    .outputMode("append")
    .option("path", BRONZE)
    .option("checkpointLocation", BRONZE_CHECKPOINT)
    .partitionBy("ingestion_date")
    .trigger(processingTime="30 seconds")
    .start()
)

query.awaitTermination()
