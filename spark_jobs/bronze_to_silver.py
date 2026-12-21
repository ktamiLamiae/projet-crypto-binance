
import os
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType,
    LongType, IntegerType, BooleanType, TimestampType, DateType
)

from common import (
    get_spark,
    BRONZE,
    SILVER,
    QUARANTINE_PATH,
    SILVER_CHECKPOINT,
    INVALID_CHECKPOINT,
)
from great_expectations.gx_validation import validate_dataframe


spark = get_spark("bronze_to_silver")
spark.sparkContext.setLogLevel("WARN")
spark.conf.set("spark.sql.caseSensitive", "true")

trade_schema = StructType([
    StructField("e", StringType()),
    StructField("E", LongType()),
    StructField("s", StringType()),
    StructField("t", LongType()),
    StructField("p", StringType()),
    StructField("q", StringType()),
    StructField("T", LongType()),
    StructField("m", BooleanType())
])

envelope_schema = StructType([
    StructField("stream", StringType()),
    StructField("data", trade_schema)
])

bronze_schema = StructType([
    StructField("raw_json", StringType()),
    StructField("topic", StringType()),
    StructField("kafka_partition", IntegerType()),
    StructField("kafka_offset", LongType()),
    StructField("kafka_timestamp", TimestampType()),
    StructField("ingestion_time", TimestampType()),
    StructField("ingestion_date", DateType())
])

stream = (
    spark.readStream
    .schema(bronze_schema)
    .parquet(BRONZE)
)

parsed_json = (
    stream
    .withColumn("envelope", F.from_json("raw_json", envelope_schema))
    .withColumn("flat", F.from_json("raw_json", trade_schema))
)

parsed = parsed_json.select(
    F.coalesce(F.col("envelope.data.t"), F.col("flat.t")).alias("trade_id"),
    F.upper(F.coalesce(F.col("envelope.data.s"), F.col("flat.s"))).alias("symbol"),
    F.expr(
        "try_cast(coalesce(envelope.data.p, flat.p) AS DOUBLE)"
    ).alias("price"),
    F.expr(
        "try_cast(coalesce(envelope.data.q, flat.q) AS DOUBLE)"
    ).alias("quantity"),
    F.coalesce(F.col("envelope.data.T"), F.col("flat.T")).alias("trade_timestamp"),
    F.coalesce(F.col("envelope.data.E"), F.col("flat.E")).alias("event_timestamp"),
    F.coalesce(F.col("envelope.data.m"), F.col("flat.m")).alias("is_buyer_maker"),
    F.col("ingestion_time").alias("ingestion_ts"),
    F.lit("binance_ws").alias("source"),
    F.col("raw_json")
)

transformed = (
    parsed
    .withColumn("quote_qty", F.col("price") * F.col("quantity"))
    .withColumn(
        "trade_time",
        F.to_timestamp(F.from_unixtime(F.col("trade_timestamp") / 1000))
    )
    .withColumn(
        "event_time",
        F.to_timestamp(F.from_unixtime(F.col("event_timestamp") / 1000))
    )
    .withColumn("trade_date", F.to_date("trade_time"))
)

VALID = F.coalesce(
    F.col("trade_id").isNotNull()
    & F.col("symbol").isin("BTCUSDT", "ETHUSDT", "BNBUSDT")
    & F.col("price").isNotNull() & (F.col("price") > 0)
    & F.col("quantity").isNotNull() & (F.col("quantity") > 0)
    & F.col("trade_time").isNotNull()
    & F.col("event_time").isNotNull()
    & F.col("is_buyer_maker").isNotNull(),
    F.lit(False)
)

valid_stream = transformed.filter(VALID)
invalid_stream = transformed.filter(~VALID)

deduped = (
    valid_stream
    .withWatermark("event_time", "10 minutes")
    .dropDuplicates(["symbol", "trade_id"])
)

SILVER_COLS = [
    "trade_id", "symbol", "price", "quantity", "quote_qty",
    "trade_time", "event_time", "is_buyer_maker",
    "ingestion_ts", "source", "trade_date"
]


def process_invalid_batch(df, batch_id):
    (
        df.withColumn(
            "quarantine_reason",
            F.lit("Failed basic quality checks")
        )
        .write.mode("append")
        .parquet(QUARANTINE_PATH)
    )
    print(f"Batch {batch_id}: invalid records sent to Quarantine.")


def process_valid_batch(df, batch_id):
    candidate = df.select(*SILVER_COLS).persist()

    try:
        if candidate.isEmpty():
            return

        if validate_dataframe(candidate):
            (
                candidate.write.mode("append")
                .partitionBy("trade_date")
                .parquet(SILVER)
            )
            print(f"Batch {batch_id}: published to Silver.")
        else:
            (
                candidate
                .withColumn(
                    "quarantine_reason",
                    F.lit("GX validation failed")
                )
                .write.mode("append")
                .parquet(QUARANTINE_PATH)
            )
            print(f"Batch {batch_id}: GX failed, publication blocked.")

    finally:
        candidate.unpersist()


invalid_query = (
    invalid_stream.writeStream
    .foreachBatch(process_invalid_batch)
    .option("checkpointLocation", INVALID_CHECKPOINT)
    .trigger(processingTime="30 seconds")
    .start()
)

silver_query = (
    deduped.writeStream
    .foreachBatch(process_valid_batch)
    .option("checkpointLocation", SILVER_CHECKPOINT)
    .trigger(processingTime="30 seconds")
    .start()
)

spark.streams.awaitAnyTermination()
