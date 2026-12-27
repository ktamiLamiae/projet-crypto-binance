from __future__ import annotations

import sys

from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType, LongType, StringType, StructField, StructType,
)

from common import (
    BRONZE, INVALID_CHECKPOINT, QUARANTINE_PATH,
    SILVER, SILVER_CHECKPOINT, get_spark,
)
from gx_custom.gx_validation import validate_dataframe

SILVER_COLS = [
    "trade_id", "symbol", "price", "quantity",
    "quote_volume", "is_buyer_maker", "event_time", "ingestion_time",
]


def build_parsed():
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
        StructField("m", BooleanType()),
    ])

    envelope_schema = StructType([
        StructField("stream", StringType()),
        StructField("data", trade_schema),
    ])

    stream = spark.readStream.format("delta").load(BRONZE)

    parsed_json = (
        stream
        .withColumn("envelope", F.from_json("raw_json", envelope_schema))
        .withColumn("flat", F.from_json("raw_json", trade_schema))
    )

    parsed = (
        parsed_json.select(
            F.coalesce(F.col("envelope.data.t"), F.col("flat.t")).alias("trade_id"),
            F.upper(F.coalesce(F.col("envelope.data.s"), F.col("flat.s"))).alias("symbol"),
            F.expr("try_cast(coalesce(envelope.data.p, flat.p) AS DECIMAL(18,8))").alias("price"),
            F.expr("try_cast(coalesce(envelope.data.q, flat.q) AS DECIMAL(18,8))").alias("quantity"),
            F.coalesce(F.col("envelope.data.m"), F.col("flat.m")).alias("is_buyer_maker"),
            F.to_timestamp(
                F.from_unixtime(
                    F.coalesce(F.col("envelope.data.T"), F.col("flat.T")) / 1000
                )
            ).alias("event_time"),
            F.col("ingestion_timestamp").alias("ingestion_time"),
            F.col("raw_json"),
            F.col("kafka_offset"),
        )
        .withColumn("quote_volume", F.col("price") * F.col("quantity"))
        .withColumn(
            "trade_date",
            F.to_date(F.coalesce(F.col("event_time"), F.col("ingestion_time"))),
        )
    )

    valid_expr = (
        F.col("trade_id").isNotNull()
        & F.col("symbol").isin("BTCUSDT", "ETHUSDT", "BNBUSDT", "SOLUSDT")
        & F.col("price").isNotNull()
        & (F.col("price") > 0)
        & F.col("quantity").isNotNull()
        & (F.col("quantity") > 0)
        & F.col("quote_volume").isNotNull()
        & (F.col("quote_volume") > 0)
        & F.col("event_time").isNotNull()
        & (F.col("event_time") <= F.current_timestamp())
        & F.col("is_buyer_maker").isNotNull()
        & F.col("ingestion_time").isNotNull()
    )

    valid_condition = F.coalesce(valid_expr, F.lit(False))

    valid_stream = parsed.filter(valid_condition)

    invalid_stream = (
        parsed.filter(~valid_condition)
        .withColumn("quarantine_reason", F.lit("Failed basic quality checks"))
    )

    deduped = (
        valid_stream
        .withWatermark("event_time", "10 minutes")
        .dropDuplicates(["symbol", "trade_id"])
    )

    return spark, deduped, invalid_stream


def main():
    spark, deduped, invalid_stream = build_parsed()
    once = "--once" in sys.argv
    trigger = {"availableNow": True} if once else {"processingTime": "30 seconds"}

    def process_invalid_batch(df, batch_id):
        if df.isEmpty():
            return

        (
            df.write.format("delta")
            .mode("append")
            .option("mergeSchema", "true")
            .save(QUARANTINE_PATH)
        )
        print(f"Batch {batch_id}: invalid records sent to quarantine.")

    def process_valid_batch(df, batch_id):
        candidate = df.select(*SILVER_COLS).persist()

        try:
            if candidate.isEmpty():
                return

            gx_success = validate_dataframe(candidate)

            if not gx_success:
                (
                    candidate.withColumn(
                        "quarantine_reason", F.lit("GX validation failed")
                    )
                    .write.format("delta")
                    .mode("append")
                    .option("mergeSchema", "true")
                    .save(QUARANTINE_PATH)
                )
                print(f"Batch {batch_id}: GX failed, publication blocked.")
                return

            (
                candidate.write.format("delta")
                .mode("append")
                .partitionBy("symbol")
                .save(SILVER)
            )
            print(f"Batch {batch_id}: published to Silver.")

        finally:
            candidate.unpersist()

    invalid_query = (
        invalid_stream.writeStream
        .foreachBatch(process_invalid_batch)
        .option("checkpointLocation", INVALID_CHECKPOINT)
        .trigger(**trigger)
        .start()
    )

    silver_query = (
        deduped.writeStream
        .foreachBatch(process_valid_batch)
        .option("checkpointLocation", SILVER_CHECKPOINT)
        .trigger(**trigger)
        .start()
    )

    print("Bronze -> Silver démarré (Great Expectations obligatoire).")
    if once:
        invalid_query.awaitTermination()
        silver_query.awaitTermination()
        spark.stop()
    else:
        spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()