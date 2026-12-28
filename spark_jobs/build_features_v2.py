"""Feature engineering enrichi pour le modèle réel Binance (v2).

À partir du Gold réel `real_market_metrics_1m_180d` :
  - features de prix et momentum multi-horizons ;
  - volatilité réalisée, ATR, Bollinger, RSI multi-périodes, MACD ;
  - volume / activité / pression acheteur ;
  - features de calendrier ;
  - features croisées : marché, BTC, breadth, dispersion ;
  - labels t+5 minutes par jointure exacte.

Toutes les features sont calculées uniquement avec t et le passé.
"""
from __future__ import annotations

import argparse

import numpy as np
import pandas as pd
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType, TimestampType

from common import get_spark

# Ordre stable des colonnes de features.
FEATURE_COLUMNS = [
    # base M2
    "return_1m", "log_return_1m",
    "sma_5", "sma_15", "ema_5", "ema_15",
    "rsi_14", "volume_sma_5", "volume_ratio",
    "volatility_1m", "buy_sell_ratio", "trade_count",
    # rendements multi-horizons
    "return_5m", "return_15m", "return_30m", "return_60m",
    # volatilité / range
    "volatility_5m", "volatility_15m", "volatility_60m",
    "atr_14", "high_low_range", "close_location",
    # momentum et bandes
    "rsi_7", "rsi_28", "macd", "macd_signal", "macd_hist",
    "bb_pctb_20", "bb_width_20",
    # volume / activité / pression
    "volume_sma_15", "volume_ratio_15", "volume_zscore_60",
    "trade_count_sma_15", "trade_count_ratio_15",
    "buy_sell_ratio_sma_5", "buy_volume_share", "vwap_gap",
    # calendrier
    "hour_sin", "hour_cos", "dow_sin", "dow_cos",
    # marché / cross-asset
    "market_return_1m", "market_return_15m", "market_volatility_15m",
    "market_rsi_14", "market_dispersion_1m",
    "breadth_up_1m", "breadth_up_15m",
    "btc_return_1m", "btc_return_15m", "btc_rsi_14", "btc_volatility_15m",
    "relative_return_1m", "relative_return_15m",
]

CROSS_ASSET_FEATURES = [
    "market_return_1m", "market_return_15m", "market_volatility_15m",
    "market_rsi_14", "market_dispersion_1m",
    "breadth_up_1m", "breadth_up_15m",
    "btc_return_1m", "btc_return_15m", "btc_rsi_14", "btc_volatility_15m",
    "relative_return_1m", "relative_return_15m",
]
PER_SYMBOL_FEATURES = [c for c in FEATURE_COLUMNS if c not in CROSS_ASSET_FEATURES]


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Features enrichies Binance v2")
    parser.add_argument("--input-path", default="s3a://lakehouse/gold/real_market_metrics_1m_180d")
    parser.add_argument("--output-path", default="s3a://lakehouse/gold/ml_features_real_v2_1m")
    parser.add_argument("--horizon", type=int, default=5)
    return parser.parse_args()


def rsi_series(close: pd.Series, period: int) -> pd.Series:
    delta = close.diff()
    gain = delta.clip(lower=0.0)
    loss = (-delta).clip(lower=0.0)
    avg_gain = gain.rolling(period, min_periods=period).mean()
    avg_loss = loss.rolling(period, min_periods=period).mean()
    rs = avg_gain / (avg_loss + 1e-12)
    out = 100.0 - 100.0 / (1.0 + rs)
    out = out.where(avg_loss != 0, 100.0)
    return out.where(avg_gain.notna())


def build_per_symbol(pdf: pd.DataFrame) -> pd.DataFrame:
    pdf = pdf.sort_values("window_start").copy()
    close = pdf["close_price"].astype(float)
    high = pdf["high_price"].astype(float)
    low = pdf["low_price"].astype(float)
    vol = pdf["total_volume"].astype(float)
    trade_count = pdf["trade_count"].astype(float)
    buy_vol = pdf["buy_volume"].astype(float)
    pdf["close_price"] = close
    pdf["total_volume"] = vol

    # Rendements
    pdf["return_1m"] = close / close.shift(1) - 1.0
    pdf["log_return_1m"] = np.log(close / close.shift(1))
    for h in (5, 15, 30, 60):
        pdf[f"return_{h}m"] = close / close.shift(h) - 1.0

    # Moyennes mobiles simples / exponentielles
    pdf["sma_5"] = close.rolling(5, min_periods=5).mean()
    pdf["sma_15"] = close.rolling(15, min_periods=15).mean()
    pdf["ema_5"] = close.ewm(span=5, adjust=False).mean()
    pdf["ema_15"] = close.ewm(span=15, adjust=False).mean()

    # RSI
    pdf["rsi_7"] = rsi_series(close, 7)
    pdf["rsi_14"] = rsi_series(close, 14)
    pdf["rsi_28"] = rsi_series(close, 28)

    # MACD
    ema12 = close.ewm(span=12, adjust=False).mean()
    ema26 = close.ewm(span=26, adjust=False).mean()
    pdf["macd"] = ema12 - ema26
    pdf["macd_signal"] = pdf["macd"].ewm(span=9, adjust=False).mean()
    pdf["macd_hist"] = pdf["macd"] - pdf["macd_signal"]

    # Bollinger 20
    mid20 = close.rolling(20, min_periods=20).mean()
    std20 = close.rolling(20, min_periods=20).std(ddof=0)
    upper = mid20 + 2.0 * std20
    lower = mid20 - 2.0 * std20
    pdf["bb_pctb_20"] = (close - lower) / (upper - lower + 1e-12)
    pdf["bb_width_20"] = (upper - lower) / (mid20 + 1e-12)

    # ATR 14 et range intra-barre
    prev_close = close.shift(1)
    tr = pd.concat([high - low, (high - prev_close).abs(), (low - prev_close).abs()], axis=1).max(axis=1)
    pdf["atr_14"] = tr.rolling(14, min_periods=14).mean() / (close + 1e-12)
    pdf["high_low_range"] = (high - low) / (close + 1e-12)
    pdf["close_location"] = (close - low) / (high - low + 1e-12)

    # Volatilité réalisée
    for h in (5, 15, 60):
        pdf[f"volatility_{h}m"] = pdf["log_return_1m"].rolling(h, min_periods=h).std()

    # Volume et activité
    vol_sma5 = vol.rolling(5, min_periods=5).mean()
    pdf["volume_sma_5"] = vol_sma5
    pdf["volume_ratio"] = vol / (vol_sma5 + 1e-12)
    vol_sma15 = vol.rolling(15, min_periods=15).mean()
    pdf["volume_sma_15"] = vol_sma15
    pdf["volume_ratio_15"] = vol / (vol_sma15 + 1e-12)
    vol_mean60 = vol.rolling(60, min_periods=60).mean()
    vol_std60 = vol.rolling(60, min_periods=60).std(ddof=0)
    pdf["volume_zscore_60"] = (vol - vol_mean60) / (vol_std60 + 1e-12)
    pdf["trade_count_sma_15"] = trade_count.rolling(15, min_periods=15).mean()
    pdf["trade_count_ratio_15"] = trade_count / (pdf["trade_count_sma_15"] + 1e-12)

    # Pression acheteur
    pdf["buy_sell_ratio"] = pdf["buy_sell_ratio"].astype(float)
    pdf["buy_sell_ratio_sma_5"] = pdf["buy_sell_ratio"].rolling(5, min_periods=5).mean()
    pdf["buy_volume_share"] = buy_vol / (vol + 1e-12)
    pdf["vwap_gap"] = close / (pdf["vwap"].astype(float) + 1e-12) - 1.0

    # Calendrier (UTC)
    hour = pdf["window_start"].dt.hour.astype(float)
    dow = pdf["window_start"].dt.dayofweek.astype(float)
    pdf["hour_sin"] = np.sin(2.0 * np.pi * hour / 24.0)
    pdf["hour_cos"] = np.cos(2.0 * np.pi * hour / 24.0)
    pdf["dow_sin"] = np.sin(2.0 * np.pi * dow / 7.0)
    pdf["dow_cos"] = np.cos(2.0 * np.pi * dow / 7.0)

    keep = ["symbol", "window_start", "close_price", "total_volume"] + PER_SYMBOL_FEATURES
    return pdf[keep]


def main() -> None:
    args = parse_args()
    spark = get_spark("build_features_v2")
    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.shuffle.partitions", "8")

    gold = spark.read.format("delta").load(args.input_path)
    print(f"Gold source : {gold.count():,} lignes")

    # Le callback retourne 4 colonnes de contexte + les 55 features.
    schema_fields = [
        StructField("symbol", StringType(), False),
        StructField("window_start", TimestampType(), False),
        StructField("close_price", DoubleType(), True),
        StructField("total_volume", DoubleType(), True),
    ]
    schema_fields += [StructField(c, DoubleType(), True) for c in PER_SYMBOL_FEATURES]
    out_schema = StructType(schema_fields)

    per_symbol = (
        gold.groupBy("symbol")
        .applyInPandas(build_per_symbol, schema=out_schema)
    )

    # ---- Features cross-asset, toutes calculées au timestamp t ----
    market = per_symbol.groupBy("window_start").agg(
        F.avg("return_1m").alias("market_return_1m"),
        F.avg("return_15m").alias("market_return_15m"),
        F.avg("volatility_15m").alias("market_volatility_15m"),
        F.avg("rsi_14").alias("market_rsi_14"),
        F.stddev_pop("return_1m").alias("market_dispersion_1m"),
        F.avg(F.when(F.col("return_1m") > 0, 1.0).otherwise(0.0)).alias("breadth_up_1m"),
        F.avg(F.when(F.col("return_15m") > 0, 1.0).otherwise(0.0)).alias("breadth_up_15m"),
    )
    btc = (
        per_symbol.filter(F.col("symbol") == "BTCUSDT")
        .select(
            "window_start",
            F.col("return_1m").alias("btc_return_1m"),
            F.col("return_15m").alias("btc_return_15m"),
            F.col("rsi_14").alias("btc_rsi_14"),
            F.col("volatility_15m").alias("btc_volatility_15m"),
        )
    )
    enriched = (
        per_symbol.join(market, on="window_start", how="left")
        .join(btc, on="window_start", how="left")
        .withColumn("relative_return_1m", F.col("return_1m") - F.col("market_return_1m"))
        .withColumn("relative_return_15m", F.col("return_15m") - F.col("market_return_15m"))
    )

    # ---- Label t+5 minutes ----
    future = enriched.select(
        F.col("symbol").alias("_future_symbol"),
        F.col("window_start").alias("_future_window_start"),
        F.col("close_price").alias("_future_close"),
    )
    enriched = (
        enriched.join(
            future,
            (enriched["symbol"] == future["_future_symbol"])
            & (
                (enriched["window_start"] + F.expr(f"INTERVAL {args.horizon} MINUTES"))
                == future["_future_window_start"]
            ),
            "left",
        )
        .withColumn(
            "target_return_5m",
            F.when(F.col("_future_close").isNotNull(), F.col("_future_close") / F.col("close_price") - 1.0),
        )
        .withColumn(
            "label_up_next",
            F.when(F.col("_future_close").isNotNull(), (F.col("_future_close") > F.col("close_price")).cast("int")),
        )
        .drop("_future_symbol", "_future_window_start", "_future_close")
    )

    (
        enriched.write.format("delta").mode("overwrite").option("overwriteSchema", "true")
        .partitionBy("symbol").save(args.output_path)
    )

    check = spark.read.format("delta").load(args.output_path)
    labelled = check.filter(F.col("label_up_next").isNotNull()).count()
    print(f"Lignes features v2 : {check.count():,} (avec label : {labelled:,})")
    print(f"Nombre de features : {len(FEATURE_COLUMNS)}")
    print("Colonnes :", ", ".join(FEATURE_COLUMNS))
    check.select("symbol", "window_start", "close_price", "rsi_14", "macd", "bb_pctb_20", "label_up_next").show(5, truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()
