"""[Membre 2] Silver -> Gold : OHLCV 1 min + indicateurs + cible ML."""
from pyspark.sql import Window
from pyspark.sql import functions as F

from common import GOLD, MOCK_SILVER, SILVER, USE_MOCKS, get_spark


def main():
    spark = get_spark("build_gold_metrics")
    silver = spark.read.parquet(MOCK_SILVER) if USE_MOCKS else spark.read.format("delta").load(SILVER)

    win = F.window("trade_time", "1 minute")
    buy_vol = F.sum(F.when(~F.col("is_buyer_maker"), F.col("quantity")).otherwise(0.0))
    agg = (
        silver.groupBy("symbol", win)
        .agg(
            F.min_by("price", "trade_time").alias("open"),
            F.max("price").alias("high"),
            F.min("price").alias("low"),
            F.max_by("price", "trade_time").alias("close"),
            F.sum("quantity").alias("volume"),
            F.count("*").alias("trade_count"),
            (F.sum(F.col("price") * F.col("quantity")) / F.sum("quantity")).alias("vwap"),
            F.coalesce(F.stddev("price"), F.lit(0.0)).alias("volatility"),
            buy_vol.alias("_buy_vol"),
        )
        .withColumn("window_start", F.col("window.start"))
        .withColumn("window_end", F.col("window.end"))
        .withColumn("buy_sell_ratio",
                    F.col("_buy_vol") / (F.col("volume") - F.col("_buy_vol")))
        .drop("window", "_buy_vol")
    )

    w = Window.partitionBy("symbol").orderBy("window_start")
    gold = (
        agg.withColumn("return_1m", F.coalesce(F.col("close") / F.lag("close").over(w) - 1, F.lit(0.0)))
        .withColumn("label_up_next",
                    (F.lead("close").over(w) > F.col("close")).cast("int"))
    )

    if USE_MOCKS:
        gold.show(5)
    else:
        gold.write.format("delta").mode("overwrite").save(GOLD)


if __name__ == "__main__":
    main()
