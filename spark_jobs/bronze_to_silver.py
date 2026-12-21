"""Bronze -> Silver : parsing, typage, qualité, déduplication (Membre 1).

Lit Bronze en streaming Delta, produit Silver au contrat M2 :
  trade_id, symbol, price, quantity, quote_volume, is_buyer_maker,
  event_time, ingestion_time.

Les lignes invalides sont écrites dans la quarantaine. Great Expectations est
utilisé s'il est installé dans l'image (optionnel) ; sinon les règles Spark
de base restent appliquées.
"""
from __future__ import annotations

import os

from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    LongType,
    StringType,
    StructField,
    StructType,
)

from common import (
    BRONZE,
    INVALID_CHECKPOINT,
    QUARANTINE_PATH,
    SILVER,
    SILVER_CHECKPOINT,
    get_spark,
)

try:  # Great Expectations n'est pas installé dans l'image Spark 3.5 par défaut.
    from great_expectations.gx_validation import validate_dataframe

    GX_AVAILABLE = True
except Exception:  # pragma: no cover - dépend de l'environnement
    validate_dataframe = None
    GX_AVAILABLE = False

SILVER_COLS = [
    "trade_id",
    "symbol",
    "price",
    "quantity",
    "quote_volume",
    "is_buyer_maker",
    "event_time",
    "ingestion_time",
]


def build_parsed():
    spark = get_spark("bronze_to_silver")
    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.caseSensitive", "true")

    trade_schema = StructType(
        [
            StructField("e", StringType()),
            StructField("E", LongType()),
            StructField("s", StringType()),
            StructField("t", LongType()),
            StructField("p", StringType()),
            StructField("q", StringType()),
            StructField("T", LongType()),
            StructField("m", BooleanType()),
        ]
    )
    envelope_schema = StructType(
        [
            StructField("stream", StringType()),
            StructField("data", trade_schema),
        ]
    )

    stream = spark.readStream.format("delta").load(BRONZE)
    parsed_json = stream.withColumn(
        "envelope", F.from_json("raw_json", envelope_schema)
    ).withColumn("flat", F.from_json("raw_json", trade_schema))

    parsed = (
        parsed_json.select(
            F.coalesce(F.col("envelope.data.t"), F.col("flat.t")).alias("trade_id"),
            F.upper(
                F.coalesce(F.col("envelope.data.s"), F.col("flat.s"))
            ).alias("symbol"),
            F.expr(
                "try_cast(coalesce(envelope.data.p, flat.p) AS DECIMAL(18,8))"
            ).alias("price"),
            F.expr(
                "try_cast(coalesce(envelope.data.q, flat.q) AS DECIMAL(18,8))"
            ).alias("quantity"),
            F.coalesce(F.col("envelope.data.m"), F.col("flat.m")).alias(
                "is_buyer_maker"
            ),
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
        & F.col("event_time").isNotNull()
        & (F.col("event_time") <= F.current_timestamp())
        & F.col("is_buyer_maker").isNotNull()
        & F.col("ingestion_time").isNotNull()
    )

    valid_stream = parsed.filter(valid_expr)
    invalid_stream = parsed.filter(~valid_expr).withColumn(
        "quarantine_reason", F.lit("Failed basic quality checks")
    )

    deduped = valid_stream.withWatermark("event_time", "10 minutes").dropDuplicates(
        ["symbol", "trade_id"]
    )
    return spark, deduped, invalid_stream


def main() -> None:
    spark, deduped, invalid_stream = build_parsed()

    def process_invalid_batch(df, batch_id):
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
            if GX_AVAILABLE and not validate_dataframe(candidate):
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
        invalid_stream.writeStream.foreachBatch(process_invalid_batch)
        .option("checkpointLocation", INVALID_CHECKPOINT)
        .trigger(processingTime="30 seconds")
        .start()
    )
    silver_query = (
        deduped.writeStream.foreachBatch(process_valid_batch)
        .option("checkpointLocation", SILVER_CHECKPOINT)
        .trigger(processingTime="30 seconds")
        .start()
    )
    print(
        "Bronze -> Silver démarré "
        f"(GX={'oui' if GX_AVAILABLE else 'non installé, règles Spark seules'})"
    )
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
