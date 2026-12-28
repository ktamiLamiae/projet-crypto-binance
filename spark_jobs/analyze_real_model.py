"""Analyse détaillée d'un modèle réel (test chronologique, importance, backtest).

Ce script complète `train_ml_model.py` sans modifier son comportement :
  - retrouve le même split chronologique 70/15/15 ;
  - calcule la matrice de confusion et les métriques de classification ;
  - affiche l'importance des features du modèle MLlib ;
  - calcule un backtest long-only égal-pondéré plus lisible que le backtest
    historique (qui compose toutes les lignes de 4 symboles).

Il nécessite les features et les prédictions batch du modèle.
"""
from __future__ import annotations

import argparse
import math
from pathlib import Path

from pyspark.ml import PipelineModel
from pyspark.sql import functions as F

from common import get_spark
from train_ml_model import classification_metrics, split_time


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Analyse détaillée du modèle réel")
    parser.add_argument("--features-path", required=True)
    parser.add_argument("--predictions-path", required=True)
    parser.add_argument("--model-path", required=True)
    parser.add_argument("--output-json", default=None)
    parser.add_argument("--cost-bps", type=float, default=1.0)
    parser.add_argument("--test-start", default=None, help="Date UTC début test explicite")
    parser.add_argument("--test-end", default=None, help="Date UTC fin test explicite")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    spark = get_spark("analyze_real_model")
    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.shuffle.partitions", "8")

    model = PipelineModel.load(args.model_path)
    feature_cols = model.stages[0].getInputCols()
    print(f"Modèle : {args.model_path}")
    print(f"Features du modèle ({len(feature_cols)}) : {', '.join(feature_cols)}")

    features = spark.read.format("delta").load(args.features_path)
    predictions = spark.read.format("delta").load(args.predictions_path)
    df = (
        features.withColumn("label", F.col("label_up_next").cast("int"))
        .dropna(subset=feature_cols + ["label"])
    )
    if args.test_start:
        test = df.filter(F.col("window_start") >= F.lit(args.test_start))
        if args.test_end:
            test = test.filter(F.col("window_start") <= F.lit(args.test_end))
        print(f"Test explicite : {args.test_start} -> {args.test_end}")
    else:
        train, validation, test = split_time(df, 0.7, 0.15)
        for label, part in (("train", train), ("validation", validation), ("test", test)):
            bounds = part.agg(
                F.min("window_start").alias("debut"), F.max("window_start").alias("fin")
            ).first()
            print(f"Plage {label} : {bounds['debut']} -> {bounds['fin']}")
    test_pred = test.join(
        predictions.select("symbol", "window_start", "prediction", "probability"),
        on=["symbol", "window_start"],
        how="inner",
    )
    print(f"Lignes de test avec prédiction : {test_pred.count():,}")

    cm = classification_metrics(test_pred)
    print("Matrice de confusion et métriques :")
    for key in ("tp", "fp", "fn", "tn", "precision", "recall", "f1", "accuracy"):
        print(f"  {key}={cm[key]}")
    baseline = test_pred.groupBy("label").count().orderBy("count", ascending=False).first()["count"] / test_pred.count()
    print(f"Baseline majoritaire : {baseline:.4f}")

    importance = model.stages[-1].featureImportances
    print("Importance des features :")
    imp = sorted(zip(feature_cols, importance.toArray()), key=lambda x: x[1], reverse=True)
    for name, value in imp:
        print(f"  {name}={value:.6f}")

    # Backtest long-only, égal-pondéré sur les symboles prédits à la hausse,
    # uniquement aux minutes multiples de 5 (pas de chevauchement par symbole).
    rows = (
        test_pred.filter(F.minute("window_start") % 5 == 0)
        .filter(F.col("target_return_5m").isNotNull())
        .select("window_start", "symbol", "prediction", "target_return_5m")
        .orderBy("window_start", "symbol")
        .toPandas()
    )
    if rows.empty:
        print("Aucune ligne pour le backtest.")
        spark.stop()
        return

    cost = args.cost_bps / 10_000.0
    equity = 1.0
    bh_equity = 1.0
    trades = 0
    wins = 0
    period_returns = []
    for _, group in rows.groupby("window_start", sort=True):
        all_ret = group["target_return_5m"].mean()
        bh_equity *= 1.0 + all_ret
        selected = group[group["prediction"] == 1]
        if selected.empty:
            period_returns.append(0.0)
            continue
        rets = selected["target_return_5m"].to_numpy()
        trades += len(rets)
        wins += int((rets > 0).sum())
        period_returns.append(float(rets.mean() - cost))
        equity *= 1.0 + float(rets.mean() - cost)

    arr = __import__("numpy").array(period_returns, dtype=float)
    std = arr.std(ddof=1) if len(arr) > 1 else 0.0
    sharpe = arr.mean() / std * math.sqrt(len(arr)) if std > 0 else 0.0
    peak = 1.0
    max_drawdown = 0.0
    running = 1.0
    for r in period_returns:
        running *= 1.0 + r
        peak = max(peak, running)
        if peak > 0:
            max_drawdown = min(max_drawdown, running / peak - 1.0)

    print("Backtest égal-pondéré (test, positions uniquement si prediction=1) :")
    print(f"  périodes de rebalancement : {len(period_returns)}")
    print(f"  signaux/trades : {trades}")
    print(f"  hit rate : {wins / trades if trades else 0.0:.4f}")
    print(f"  rendement stratégie : {equity - 1.0:.4%}")
    print(f"  buy & hold égal-pondéré : {bh_equity - 1.0:.4%}")
    print(f"  Sharpe (non annualisé) : {sharpe:.4f}")
    print(f"  max drawdown : {max_drawdown:.4%}")

    if args.output_json:
        import json
        payload = {
            "model_path": args.model_path,
            "features": feature_cols,
            "features_count": len(feature_cols),
            "confusion": {k: cm[k] for k in ("tp", "fp", "fn", "tn")},
            "precision": cm["precision"],
            "recall": cm["recall"],
            "f1": cm["f1"],
            "accuracy": cm["accuracy"],
            "baseline_majority": baseline,
            "importance": {name: float(value) for name, value in imp},
            "backtest": {
                "periods": len(period_returns),
                "trades": trades,
                "hit_rate": wins / trades if trades else 0.0,
                "strategy_return": equity - 1.0,
                "buy_hold_equal_weight_return": bh_equity - 1.0,
                "sharpe": sharpe,
                "max_drawdown": max_drawdown,
            },
            "test_rows": test_pred.count(),
            "test_period": [
                str(test.agg(F.min("window_start")).first()[0]),
                str(test.agg(F.max("window_start")).first()[0]),
            ],
        }
        Path(args.output_json).write_text(json.dumps(payload, indent=2), encoding="utf-8")
        print(f"JSON écrit : {args.output_json}")
    spark.stop()


if __name__ == "__main__":
    main()
