"""Construit les tables réelles de marché à partir des klines Binance 1 minute.

Source : fichiers Parquet produits par `scripts/fetch_binance_klines.py`.
Sorties :
  - `real/klines_1m` : copie Delta de la source brute réelle ;
  - `gold/real_market_metrics_1m` : table compatible avec `build_features.py`.

Les klines Binance contiennent des volumes agresseurs (taker buy) et un nombre
de trades. La volatilité 1 minute est estimée par l'estimateur de Parkinson
à partir du high/low de la bougie, car les klines n'exposent pas la distribution
des prix individuels des trades.
"""
from __future__ import annotations

import argparse
import math

from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType

from common import get_spark


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Klines réelles -> Gold compatible M2")
    parser.add_argument("--input-path", required=True)
    parser.add_argument("--raw-output-path", default="s3a://lakehouse/real/klines_1m")
    parser.add_argument("--output-path", default="s3a://lakehouse/gold/real_market_metrics_1m")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    spark = get_spark("klines_to_gold")
    spark.sparkContext.setLogLevel("WARN")

    raw = spark.read.parquet(args.input_path)
    raw = raw.withColumn("ingestion_timestamp", F.current_timestamp())
    raw.write.format("delta").mode("overwrite").partitionBy("symbol").save(args.raw_output_path)

    volume = F.coalesce(F.col("base_volume"), F.lit(0.0))
    buy_volume = F.coalesce(F.col("taker_buy_base_volume"), F.lit(0.0))
    sell_volume = F.greatest(volume - buy_volume, F.lit(0.0))
    quote_volume = F.coalesce(F.col("quote_volume"), F.lit(0.0))

    # Estimateur de Parkinson pour une barre 1 minute.
    parkinson = F.sqrt(
        F.pow(F.log(F.col("high_price") / F.col("low_price")), 2) / F.lit(4.0 * math.log(2.0))
    )

    gold = (
        raw.withColumnRenamed("open_time", "window_start")
        .withColumn("window_end", F.col("window_start") + F.expr("INTERVAL 1 MINUTE"))
        .withColumn("total_volume", volume)
        .withColumn("quote_volume", quote_volume)
        .withColumn("buy_volume", buy_volume)
        .withColumn("sell_volume", sell_volume)
        .withColumn("buy_sell_ratio", F.col("buy_volume") / (F.col("sell_volume") + F.lit(1e-9)))
        .withColumn(
            "vwap",
            F.when(F.col("total_volume") > 0, F.col("quote_volume") / F.col("total_volume"))
            .otherwise(F.col("close_price")),
        )
        .withColumn("volatility_1m", parkinson)
        .withColumn("order_book_imbalance", F.lit(None).cast("double"))
        .withColumn("spread", F.lit(None).cast("decimal(23,12)"))
        .withColumn("mid_price", F.lit(None).cast("decimal(25,14)"))
        .withColumn("trade_count", F.col("trade_count").cast("bigint"))
    )

    # Types alignés avec la table Gold issue des trades.
    gold = (
        gold.withColumn("open_price", F.col("open_price").cast(DecimalType(18, 8)))
        .withColumn("high_price", F.col("high_price").cast(DecimalType(18, 8)))
        .withColumn("low_price", F.col("low_price").cast(DecimalType(18, 8)))
        .withColumn("close_price", F.col("close_price").cast(DecimalType(18, 8)))
        .withColumn("total_volume", F.col("total_volume").cast(DecimalType(28, 8)))
        .withColumn("quote_volume", F.col("quote_volume").cast(DecimalType(28, 8)))
        .withColumn("buy_volume", F.col("buy_volume").cast(DecimalType(28, 8)))
        .withColumn("sell_volume", F.col("sell_volume").cast(DecimalType(28, 8)))
        .withColumn("vwap", F.col("vwap").cast(DecimalType(38, 8)))
    )

    columns = [
        "symbol", "window_start", "window_end",
        "open_price", "high_price", "low_price", "close_price",
        "total_volume", "quote_volume", "vwap",
        "buy_volume", "sell_volume", "buy_sell_ratio", "volatility_1m",
        "order_book_imbalance", "spread", "mid_price", "trade_count",
    ]
    gold = gold.select(*columns)
    gold.write.format("delta").mode("overwrite").partitionBy("symbol").save(args.output_path)

    count = gold.count()
    invalid = gold.filter(
        (F.col("high_price") < F.col("low_price"))
        | (F.col("high_price") < F.col("open_price"))
        | (F.col("high_price") < F.col("close_price"))
        | (F.col("low_price") > F.col("open_price"))
        | (F.col("low_price") > F.col("close_price"))
        | (F.col("total_volume") < 0)
        | (F.col("trade_count") < 0)
    ).count()
    duplicates = (
        gold.groupBy("symbol", "window_start").count().filter(F.col("count") > 1).count()
    )
    print(f"Lignes Gold réelles : {count:,}")
    print(f"OHLC/volumes invalides : {invalid:,}")
    print(f"Doublons (symbol, window_start) : {duplicates:,}")
    gold.groupBy("symbol").count().orderBy("symbol").show(truncate=False)
    gold.agg(
        F.min("window_start").alias("debut"),
        F.max("window_start").alias("fin"),
        F.countDistinct("symbol").alias("symboles"),
    ).show(truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()
