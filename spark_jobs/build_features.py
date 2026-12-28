"""[Membre 2] Feature engineering ML à partir de Gold 1 min.

Produit une table Delta `gold.ml_features_1m` avec, par (symbol, window_start) :
  - rendements (simple et log) ;
  - SMA 5 / 15 ;
  - EMA 5 / 15 ;
  - RSI 14 ;
  - volume, moyenne de volume, ratio de volume ;
  - volatilité, buy/sell ratio, order book imbalance, spread ;
  - cible `label_up_next` à horizon 5 minutes et `target_return_5m`.

La cible est calculée par jointure sur `window_start + horizon`, pas par un
simple `lead()` : elle reste correcte même s'il manque une bougie.

Exemple :
  spark-submit build_features.py \
    --input-path s3a://lakehouse/gold/market_metrics_1m \
    --output-path s3a://lakehouse/gold/ml_features_1m \
    --horizon 5
"""
from __future__ import annotations

import argparse

from pyspark.sql import Window
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType, TimestampType

from common import get_spark


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Feature engineering ML depuis Gold 1 min")
    parser.add_argument("--input-path", default="s3a://lakehouse/gold/market_metrics_1m")
    parser.add_argument("--output-path", default="s3a://lakehouse/gold/ml_features_1m")
    parser.add_argument("--horizon", type=int, default=5, help="Horizon en minutes (défaut : 5)")
    parser.add_argument("--rsi-period", type=int, default=14)
    parser.add_argument("--sma-short", type=int, default=5)
    parser.add_argument("--sma-long", type=int, default=15)
    parser.add_argument("--ema-short", type=int, default=5)
    parser.add_argument("--ema-long", type=int, default=15)
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    spark = get_spark("build_features")
    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.shuffle.partitions", "8")

    df = spark.read.format("delta").load(args.input_path)
    required = {
        "symbol",
        "window_start",
        "close_price",
        "total_volume",
        "volatility_1m",
        "buy_sell_ratio",
        "trade_count",
    }
    missing = required - set(df.columns)
    if missing:
        raise ValueError(f"Colonnes manquantes dans Gold : {sorted(missing)}")

    # On garde les colonnes optionnelles du carnet pour ne pas casser si depth absent.
    optional = [c for c in ("order_book_imbalance", "spread") if c in df.columns]

    df = (
        df.withColumn("_close", F.col("close_price").cast("double"))
        .withColumn("_volume", F.col("total_volume").cast("double"))
        .withColumn("_trade_count", F.col("trade_count").cast("double"))
    )

    w = Window.partitionBy("symbol").orderBy("window_start")

    # Rendements
    df = df.withColumn("return_1m", F.col("_close") / F.lag("_close").over(w) - 1.0)
    df = df.withColumn(
        "log_return_1m",
        F.log(F.col("_close") / F.lag("_close").over(w)),
    )

    # SMA
    w_sma_short = w.rowsBetween(-(args.sma_short - 1), 0)
    w_sma_long = w.rowsBetween(-(args.sma_long - 1), 0)
    df = df.withColumn("sma_5", F.avg("_close").over(w_sma_short))
    df = df.withColumn("sma_15", F.avg("_close").over(w_sma_long))

    # EMA : calcul pandas par symbole (O(n) et supporte des historiques longs).
    # L'ancienne implémentation collectait toute l'historique pour chaque ligne,
    # ce qui devenait quadratique sur plusieurs semaines de bougies.
    def compute_ema(pdf):
        pdf = pdf.sort_values("window_start")
        pdf["ema_5"] = pdf["_close"].ewm(span=args.ema_short, adjust=False).mean()
        pdf["ema_15"] = pdf["_close"].ewm(span=args.ema_long, adjust=False).mean()
        return pdf[["symbol", "window_start", "ema_5", "ema_15"]]

    ema_schema = StructType(
        [
            StructField("symbol", StringType(), False),
            StructField("window_start", TimestampType(), False),
            StructField("ema_5", DoubleType(), True),
            StructField("ema_15", DoubleType(), True),
        ]
    )
    ema_df = (
        df.select("symbol", "window_start", "_close")
        .groupBy("symbol")
        .applyInPandas(compute_ema, schema=ema_schema)
    )
    df = df.drop("ema_5", "ema_15").join(ema_df, on=["symbol", "window_start"], how="left")

    # RSI : moyenne des gains / pertes sur N périodes
    df = df.withColumn("_delta", F.col("_close") - F.lag("_close").over(w))
    df = df.withColumn("_gain", F.greatest(F.col("_delta"), F.lit(0.0)))
    df = df.withColumn("_loss", F.greatest(-F.col("_delta"), F.lit(0.0)))
    w_rsi = w.rowsBetween(-(args.rsi_period - 1), 0)
    df = df.withColumn("_avg_gain", F.avg("_gain").over(w_rsi))
    df = df.withColumn("_avg_loss", F.avg("_loss").over(w_rsi))
    df = df.withColumn(
        "rsi_14",
        F.when(
            F.count("_delta").over(w_rsi) >= args.rsi_period,
            F.when(
                F.col("_avg_loss") == 0,
                F.lit(100.0),
            ).otherwise(100.0 - 100.0 / (1.0 + F.col("_avg_gain") / F.col("_avg_loss"))),
        ),
    )

    # Volume
    w_vol = w.rowsBetween(-(args.sma_short - 1), 0)
    df = df.withColumn("volume_sma_5", F.avg("_volume").over(w_vol))
    df = df.withColumn(
        "volume_ratio",
        F.col("_volume") / F.when(F.col("volume_sma_5") == 0, F.lit(None)).otherwise(F.col("volume_sma_5")),
    )

    # Cible à horizon : jointure sur window_start + horizon
    future = df.select(
        F.col("symbol").alias("_future_symbol"),
        F.col("window_start").alias("_future_window_start"),
        F.col("_close").alias("_future_close"),
    )
    df = df.join(
        future,
        (df["symbol"] == future["_future_symbol"])
        & (
            (df["window_start"] + F.expr(f"INTERVAL {args.horizon} MINUTES"))
            == future["_future_window_start"]
        ),
        "left",
    )
    df = df.withColumn(
        "target_return_5m",
        F.when(
            F.col("_future_close").isNotNull(),
            F.col("_future_close") / F.col("_close") - 1.0,
        ),
    )
    df = df.withColumn(
        "label_up_next",
        F.when(
            F.col("_future_close").isNotNull(),
            (F.col("_future_close") > F.col("_close")).cast("int"),
        ),
    )
    df = df.drop("_future_symbol", "_future_window_start", "_future_close")

    feature_cols = [
        "return_1m",
        "log_return_1m",
        "sma_5",
        "sma_15",
        "ema_5",
        "ema_15",
        "rsi_14",
        "volume_sma_5",
        "volume_ratio",
        "volatility_1m",
        "buy_sell_ratio",
        *optional,
        "trade_count",
    ]

    out = df.select(
        "symbol",
        "window_start",
        "close_price",
        "total_volume",
        *feature_cols,
        "target_return_5m",
        "label_up_next",
    )

    (
        out.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .partitionBy("symbol")
        .save(args.output_path)
    )

    # Contrôles simples
    check = spark.read.format("delta").load(args.output_path)
    total = check.count()
    labelled = check.filter(F.col("label_up_next").isNotNull()).count()
    print(f"OK features : {total:,} lignes -> {args.output_path}")
    print(f"    lignes avec label : {labelled:,}")
    print(f"    features : {', '.join(feature_cols)}")
    check.select("symbol", "window_start", "close_price", "rsi_14", "label_up_next").show(5, truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()
