"""[Membre 2] Silver -> Gold : métriques de marché 1 min et 5 min.

Deux modes :
  --mode reprocess  : lit tout Silver, recalcule tout Gold en batch (rejeu Kappa).
  --mode stream     : lit Silver en streaming Delta et met à jour Gold en continu.

Exemples :
  spark-submit build_gold_metrics.py \
      --input-path s3a://lakehouse/mock/silver/trades \
      --mode reprocess

  spark-submit build_gold_metrics.py \
      --input-path s3a://lakehouse/silver/trades \
      --mode stream

Sorties par défaut :
  s3a://lakehouse/gold/market_metrics_1m
  s3a://lakehouse/gold/market_metrics_5m
  s3a://lakehouse/gold/market_metrics_1h

Le mode stream utilise un watermark de 2 minutes : les événements arrivés après
la fermeture de la fenêtre + 2 min sont considérés comme trop tardifs et ignorés.
"""
from __future__ import annotations

import argparse
from dataclasses import dataclass

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from common import get_spark

DEFAULT_INPUT = "s3a://lakehouse/silver/trades"
DEFAULT_OUTPUT_1M = "s3a://lakehouse/gold/market_metrics_1m"
DEFAULT_OUTPUT_5M = "s3a://lakehouse/gold/market_metrics_5m"
DEFAULT_OUTPUT_1H = "s3a://lakehouse/gold/market_metrics_1h"
DEFAULT_DEPTH = "s3a://lakehouse/silver/depth"
DEFAULT_CHECKPOINT_ROOT = "s3a://lakehouse/gold/_checkpoints"

REQUIRED_COLUMNS = {
    "trade_id",
    "symbol",
    "price",
    "quantity",
    "quote_volume",
    "is_buyer_maker",
    "event_time",
}

DEPTH_COLUMNS = {
    "symbol",
    "event_time",
    "best_bid",
    "best_ask",
    "bid_volume",
    "ask_volume",
}

DEPTH_OUTPUT_COLUMNS = ("order_book_imbalance", "spread", "mid_price")


@dataclass(frozen=True)
class WindowSpec:
    label: str
    duration: str
    output_path: str
    volatility_column: str


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Construit les métriques Gold OHLCV / microstructure depuis Silver."
    )
    parser.add_argument(
        "--input-path",
        default=DEFAULT_INPUT,
        help=f"Table Silver Delta (défaut : {DEFAULT_INPUT})",
    )
    parser.add_argument(
        "--mode",
        choices=("stream", "reprocess"),
        default="reprocess",
        help="stream = continu ; reprocess = rejeu batch complet",
    )
    parser.add_argument(
        "--output-1m",
        default=DEFAULT_OUTPUT_1M,
        help=f"Sortie Delta 1 min (défaut : {DEFAULT_OUTPUT_1M})",
    )
    parser.add_argument(
        "--output-5m",
        default=DEFAULT_OUTPUT_5M,
        help=f"Sortie Delta 5 min (défaut : {DEFAULT_OUTPUT_5M})",
    )
    parser.add_argument(
        "--output-1h",
        default=DEFAULT_OUTPUT_1H,
        help=f"Sortie Delta 1 h (défaut : {DEFAULT_OUTPUT_1H})",
    )
    parser.add_argument(
        "--checkpoint-root",
        default=DEFAULT_CHECKPOINT_ROOT,
        help=f"Racine des checkpoints streaming (défaut : {DEFAULT_CHECKPOINT_ROOT})",
    )
    parser.add_argument(
        "--input-format",
        choices=("auto", "delta", "parquet"),
        default="auto",
        help="auto : Delta sauf si le chemin finit par .parquet",
    )
    parser.add_argument(
        "--depth-path",
        default=DEFAULT_DEPTH,
        help=f"Table Silver depth (défaut : {DEFAULT_DEPTH})",
    )
    parser.add_argument(
        "--depth-format",
        choices=("auto", "delta", "parquet"),
        default="auto",
        help="Format de la table depth",
    )
    parser.add_argument(
        "--no-depth",
        action="store_true",
        help="Ignore le carnet d'ordres : order_book_imbalance/spread/mid_price = NULL",
    )
    parser.add_argument(
        "--watermark",
        default="2 minutes",
        help="Tolérance aux événements tardifs en streaming (défaut : 2 minutes)",
    )
    parser.add_argument(
        "--trigger",
        default="1 minute",
        help="Intervalle de micro-batch en streaming (défaut : 1 minute)",
    )
    parser.add_argument(
        "--once",
        action="store_true",
        help="En streaming : traite uniquement les données disponibles puis s'arrête "
        "(utile pour les tests et la démo).",
    )
    return parser.parse_args(argv)


def resolve_format(path: str, requested: str) -> str:
    if requested != "auto":
        return requested
    return "parquet" if path.lower().rstrip("/").endswith(".parquet") else "delta"


def read_silver(spark, path: str, fmt: str, streaming: bool) -> DataFrame:
    reader = spark.readStream if streaming else spark.read
    df = reader.format(fmt).load(path)

    missing = REQUIRED_COLUMNS - set(df.columns)
    if missing:
        raise ValueError(
            f"Colonnes manquantes dans {path} : {sorted(missing)}. "
            f"Colonnes trouvées : {df.columns}"
        )
    return df


def read_depth(spark, path: str, fmt: str, streaming: bool) -> DataFrame:
    reader = spark.readStream if streaming else spark.read
    df = reader.format(fmt).load(path)
    missing = DEPTH_COLUMNS - set(df.columns)
    if missing:
        raise ValueError(
            f"Colonnes depth manquantes dans {path} : {sorted(missing)}. "
            f"Colonnes trouvées : {df.columns}"
        )
    return df


def build_depth_metrics(depth: DataFrame, duration: str) -> DataFrame:
    """Agrège le carnet par (symbol, fenêtre).

    Le carnet est supposé fourni par Silver depth avec les meilleures limites :
    best_bid, best_ask, bid_volume, ask_volume.
    """
    window = F.window("event_time", duration)
    spread = F.col("best_ask") - F.col("best_bid")
    mid = (F.col("best_ask") + F.col("best_bid")) / F.lit(2)
    imbalance = (F.col("bid_volume") - F.col("ask_volume")) / (
        F.col("bid_volume") + F.col("ask_volume") + F.lit(1e-9)
    )
    return (
        depth.withColumn("_spread", spread)
        .withColumn("_mid", mid)
        .withColumn("_imbalance", imbalance)
        .groupBy("symbol", window)
        .agg(
            F.avg("_imbalance").alias("order_book_imbalance"),
            F.avg("_spread").alias("spread"),
            F.avg("_mid").alias("mid_price"),
        )
        .withColumn("window_start", F.col("window.start"))
        .withColumn("window_end", F.col("window.end"))
        .drop("window")
    )


def build_metrics(
    silver: DataFrame,
    duration: str,
    volatility_column: str,
    depth: DataFrame | None = None,
    join_watermark: str | None = None,
) -> DataFrame:
    """Agrège les trades par (symbol, fenêtre temporelle).

    - open/close sont déterminés par (event_time, trade_id), pas par l'ordre
      d'arrivée : le résultat est donc déterministe et rejouable.
    - buy_volume = acheteur agressif (is_buyer_maker == False).
    - sell_volume = vendeur agressif (is_buyer_maker == True).
    - volatility = stddev des log-prix de la fenêtre (proxy de volatilité).
    """
    window = F.window("event_time", duration)
    ordering = F.struct(F.col("event_time"), F.col("trade_id"))

    buy_volume = F.sum(
        F.when(~F.col("is_buyer_maker"), F.col("quantity")).otherwise(
            F.lit(0).cast("decimal(18,8)")
        )
    )
    sell_volume = F.sum(
        F.when(F.col("is_buyer_maker"), F.col("quantity")).otherwise(
            F.lit(0).cast("decimal(18,8)")
        )
    )
    notional = F.sum(F.col("price") * F.col("quantity"))

    agg = (
        silver.groupBy("symbol", window)
        .agg(
            F.min_by("price", ordering).alias("open_price"),
            F.max("price").alias("high_price"),
            F.min("price").alias("low_price"),
            F.max_by("price", ordering).alias("close_price"),
            F.sum("quantity").alias("total_volume"),
            F.sum("quote_volume").alias("quote_volume"),
            (notional / F.sum("quantity")).alias("vwap"),
            buy_volume.alias("buy_volume"),
            sell_volume.alias("sell_volume"),
            F.count("trade_id").alias("trade_count"),
            F.coalesce(F.stddev(F.log("price")), F.lit(0.0)).alias(
                volatility_column
            ),
        )
        .withColumn("window_start", F.col("window.start"))
        .withColumn("window_end", F.col("window.end"))
        .withColumn(
            "buy_sell_ratio",
            F.col("buy_volume") / (F.col("sell_volume") + F.lit(1e-9)),
        )
        .drop("window")
    )

    trade_metrics = agg.select(
        "symbol",
        "window_start",
        "window_end",
        "open_price",
        "high_price",
        "low_price",
        "close_price",
        "total_volume",
        "quote_volume",
        "vwap",
        "buy_volume",
        "sell_volume",
        "buy_sell_ratio",
        volatility_column,
        "trade_count",
    )

    if depth is not None:
        depth_metrics = build_depth_metrics(depth, duration)
        if join_watermark:
            # En streaming, le join stream-stream exige un watermark sur la clé
            # de jointure. On utilise window_end, commun aux deux agrégats.
            trade_metrics = trade_metrics.withWatermark(
                "window_end", join_watermark
            )
            depth_metrics = depth_metrics.withWatermark(
                "window_end", join_watermark
            )
        trade_metrics = trade_metrics.join(
            depth_metrics,
            on=["symbol", "window_start", "window_end"],
            how="left",
        )
    else:
        for column in DEPTH_OUTPUT_COLUMNS:
            trade_metrics = trade_metrics.withColumn(
                column, F.lit(None).cast("double")
            )

    return trade_metrics.select(
        "symbol",
        "window_start",
        "window_end",
        "open_price",
        "high_price",
        "low_price",
        "close_price",
        "total_volume",
        "quote_volume",
        "vwap",
        "buy_volume",
        "sell_volume",
        "buy_sell_ratio",
        volatility_column,
        "order_book_imbalance",
        "spread",
        "mid_price",
        "trade_count",
    )


def run_reprocess(spark, args, windows: list[WindowSpec]) -> None:
    silver = read_silver(
        spark,
        args.input_path,
        resolve_format(args.input_path, args.input_format),
        streaming=False,
    )
    depth = None
    if not args.no_depth:
        depth = read_depth(
            spark,
            args.depth_path,
            resolve_format(args.depth_path, args.depth_format),
            streaming=False,
        )
        depth.cache()
        print(
            f"[reprocess] {depth.count():,} snapshots de carnet lus depuis "
            f"{args.depth_path}"
        )
    silver.cache()
    try:
        total = silver.count()
        print(f"[reprocess] {total:,} trades lus depuis {args.input_path}")
        if total == 0:
            raise RuntimeError("Silver est vide : rien à agréger")

        for spec in windows:
            metrics = build_metrics(
                silver,
                spec.duration,
                spec.volatility_column,
                depth=depth,
            )
            (
                metrics.write.format("delta")
                .mode("overwrite")
                .option("overwriteSchema", "true")
                .partitionBy("symbol")
                .save(spec.output_path)
            )
            n = spark.read.format("delta").load(spec.output_path).count()
            print(
                f"[reprocess] {spec.label} -> {spec.output_path} "
                f"({n:,} lignes, partitionné par symbol)"
            )
    finally:
        silver.unpersist()
        if depth is not None:
            depth.unpersist()


def run_stream(spark, args, windows: list[WindowSpec]) -> None:
    silver = read_silver(
        spark,
        args.input_path,
        resolve_format(args.input_path, args.input_format),
        streaming=True,
    )
    silver = silver.withWatermark("event_time", args.watermark)

    depth = None
    if not args.no_depth:
        depth = read_depth(
            spark,
            args.depth_path,
            resolve_format(args.depth_path, args.depth_format),
            streaming=True,
        ).withWatermark("event_time", args.watermark)

    queries = []
    for spec in windows:
        metrics = build_metrics(
            silver,
            spec.duration,
            spec.volatility_column,
            depth=depth,
            join_watermark=args.watermark,
        )
        checkpoint = f"{args.checkpoint_root.rstrip('/')}/{spec.label}"
        writer = (
            metrics.writeStream.format("delta")
            .outputMode("append")
            .option("checkpointLocation", checkpoint)
            .partitionBy("symbol")
        )
        if args.once:
            writer = writer.trigger(availableNow=True)
        else:
            writer = writer.trigger(processingTime=args.trigger)

        query = writer.start(spec.output_path)
        queries.append(query)
        print(
            f"[stream] {spec.label} démarré : {spec.output_path} "
            f"(checkpoint {checkpoint}, watermark {args.watermark})"
        )

    if args.once:
        for query in queries:
            query.awaitTermination()
        print("[stream] traitement availableNow terminé")
    else:
        spark.streams.awaitAnyTermination()


def main(argv: list[str] | None = None) -> None:
    args = parse_args(argv)
    spark = get_spark(f"build_gold_metrics_{args.mode}")
    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.shuffle.partitions", "8")

    windows = [
        WindowSpec("market_metrics_1m", "1 minute", args.output_1m, "volatility_1m"),
        WindowSpec("market_metrics_5m", "5 minutes", args.output_5m, "volatility_5m"),
        WindowSpec("market_metrics_1h", "1 hour", args.output_1h, "volatility_1h"),
    ]

    print(f"Mode          : {args.mode}")
    print(f"Input         : {args.input_path}")
    print(
        f"Depth         : {'désactivé' if args.no_depth else args.depth_path}"
    )
    print(f"Watermark     : {args.watermark}")
    print(
        f"Sorties       : {args.output_1m} | {args.output_5m} | {args.output_1h}"
    )

    if args.mode == "stream":
        run_stream(spark, args, windows)
    else:
        run_reprocess(spark, args, windows)

    spark.stop()


if __name__ == "__main__":
    main()
