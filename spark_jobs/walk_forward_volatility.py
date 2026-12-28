"""Validation walk-forward du modèle de risque : volatilité future à 15 min.

Cible : volatilité réalisée des 15 prochains retours 1 minute
(close t+1 ... t+15), classée « élevée » au-dessus du 75e percentile du train.

Protocole :
  - mêmes 180 jours de features v2 ;
  - purge de 15 minutes entre train et validation/test ;
  - 3 folds walk-forward de validation ;
  - test final de 30 jours jamais utilisé pour les choix ;
  - comparaison de configs GBT et de la baseline de persistance
    (volatilité passée `volatility_15m`).
"""
from __future__ import annotations

import argparse
import json
from datetime import datetime, timedelta, timezone

from pyspark.ml import Pipeline
from pyspark.ml.classification import GBTClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import VectorAssembler
from pyspark.sql import Window
from pyspark.sql import functions as F

from build_features_v2 import FEATURE_COLUMNS
from common import get_spark
from train_ml_model import METRICS_SCHEMA, classification_metrics

CONFIGS = [
    {"name": "risk_gbt_50", "maxIter": 50, "maxDepth": 5, "stepSize": 0.1},
    {"name": "risk_gbt_deep", "maxIter": 100, "maxDepth": 6, "stepSize": 0.08},
]
TARGET_COL = "future_vol_15m"
LABEL_COL = "label_high_vol"


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Walk-forward risque / volatilité")
    parser.add_argument("--features-path", default="s3a://lakehouse/gold/ml_features_real_v2_1m")
    parser.add_argument("--output-json", default="/opt/data/walk_forward_volatility_results.json")
    parser.add_argument("--model-version", default="risk_gbt_vol15_v1")
    parser.add_argument("--model-path", default="s3a://lakehouse/models/risk_gbt_vol15_v1")
    parser.add_argument("--metrics-table", default="s3a://lakehouse/gold/ml_runs_risk_vol_v1")
    return parser.parse_args()


def make_pipeline(features: list[str], config: dict) -> Pipeline:
    assembler = VectorAssembler(inputCols=features, outputCol="features", handleInvalid="skip")
    clf = GBTClassifier(
        labelCol=LABEL_COL,
        featuresCol="features",
        maxIter=config.get("maxIter", 50),
        maxDepth=config.get("maxDepth", 5),
        stepSize=config.get("stepSize", 0.1),
        seed=42,
    )
    return Pipeline(stages=[assembler, clf])


def evaluate(model, part, evaluator):
    pred = model.transform(part)
    auc = evaluator.evaluate(pred)
    # classification_metrics attend une colonne label
    m = classification_metrics(pred.withColumnRenamed(LABEL_COL, "label"))
    return auc, m


def main() -> None:
    args = parse_args()
    spark = get_spark("walk_forward_volatility")
    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.shuffle.partitions", "16")

    df = spark.read.format("delta").load(args.features_path)
    w = Window.partitionBy("symbol").orderBy("window_start")
    df = df.withColumn("_ret", F.log(F.col("close_price") / F.lag("close_price").over(w)))
    df = df.withColumn(TARGET_COL, F.stddev("_ret").over(w.rowsBetween(1, 15)))
    df = df.dropna(subset=FEATURE_COLUMNS + [TARGET_COL]).select(
        "symbol", "window_start", "close_price", TARGET_COL, *FEATURE_COLUMNS
    ).cache()
    total = df.count()
    print(f"Lignes modélisables (features + target vol 15m) : {total:,}")

    bounds = df.agg(F.min("window_start").alias("min_ts"), F.max("window_start").alias("max_ts")).first()
    max_ts = bounds["max_ts"]
    test_start = max_ts - timedelta(days=30) + timedelta(minutes=1)
    # Le target utilise 15 retours futurs : on ne garde que les lignes dont la
    # fenêtre est complète avant le max_ts.
    test_end = max_ts - timedelta(minutes=15)
    dev_end = test_start - timedelta(minutes=16)
    print(f"test_start={test_start} | test_end={test_end} | dev_end={dev_end} | max_ts={max_ts}")

    folds = []
    # 3 blocs de validation de 20 jours, immédiatement avant le test.
    blocks = [
        (dev_end - timedelta(days=20) + timedelta(minutes=1), dev_end),
        (dev_end - timedelta(days=40) + timedelta(minutes=1), dev_end - timedelta(days=20)),
        (dev_end - timedelta(days=60) + timedelta(minutes=1), dev_end - timedelta(days=40)),
    ]
    for idx, (val_start, val_end) in enumerate(reversed(blocks), start=1):
        folds.append(
            {
                "name": f"fold{idx}",
                "train_end": val_start - timedelta(minutes=16),
                "val_start": val_start,
                "val_end": val_end,
            }
        )
    for f in folds:
        print(f"{f['name']}: train <= {f['train_end']} | val {f['val_start']} -> {f['val_end']}")

    evaluator = BinaryClassificationEvaluator(
        labelCol=LABEL_COL, rawPredictionCol="rawPrediction", metricName="areaUnderROC"
    )
    results = []

    for config in CONFIGS:
        print(f"\n=== {config['name']} ===")
        fold_results = []
        for fold in folds:
            train = df.filter(
                (F.col("window_start") >= F.lit(bounds["min_ts"]))
                & (F.col("window_start") <= F.lit(fold["train_end"]))
            )
            val = df.filter(
                (F.col("window_start") >= F.lit(fold["val_start"]))
                & (F.col("window_start") <= F.lit(fold["val_end"]))
            )
            # Le seuil « vol élevée » est calculé uniquement sur le train du fold.
            threshold = train.approxQuantile(TARGET_COL, [0.75], 0.001)[0]
            train = train.withColumn(LABEL_COL, (F.col(TARGET_COL) > F.lit(threshold)).cast("int"))
            val = val.withColumn(LABEL_COL, (F.col(TARGET_COL) > F.lit(threshold)).cast("int"))
            model = make_pipeline(FEATURE_COLUMNS, config).fit(train)
            auc, metrics = evaluate(model, val, evaluator)
            row = {
                "fold": fold["name"],
                "threshold": float(threshold),
                "auc": float(auc),
                "accuracy": float(metrics["accuracy"]),
                "f1": float(metrics["f1"]),
                "precision": float(metrics["precision"]),
                "recall": float(metrics["recall"]),
                "val_rows": int(val.count()),
                "positive_rate": float(val.agg(F.avg(LABEL_COL)).first()[0]),
            }
            fold_results.append(row)
            print(f"  {fold['name']} : AUC={auc:.5f} acc={metrics['accuracy']:.5f} "
                  f"F1={metrics['f1']:.5f} pos_rate={row['positive_rate']:.4f} threshold={threshold:.7f}")

        mean_auc = sum(r["auc"] for r in fold_results) / len(fold_results)
        mean_acc = sum(r["accuracy"] for r in fold_results) / len(fold_results)
        results.append(
            {
                "config": config,
                "features_count": len(FEATURE_COLUMNS),
                "mean_validation_auc": float(mean_auc),
                "mean_validation_accuracy": float(mean_acc),
                "folds": fold_results,
            }
        )
        print(f"  MOYENNE AUC={mean_auc:.5f} accuracy={mean_acc:.5f}")

    # Baseline de persistance : score = volatilité passée des 15 dernières minutes.
    persistence = []
    for fold in folds:
        train = df.filter(F.col("window_start") <= F.lit(fold["train_end"]))
        val = df.filter(
            (F.col("window_start") >= F.lit(fold["val_start"]))
            & (F.col("window_start") <= F.lit(fold["val_end"]))
        )
        threshold = train.approxQuantile(TARGET_COL, [0.75], 0.001)[0]
        val = val.withColumn(LABEL_COL, (F.col(TARGET_COL) > F.lit(threshold)).cast("int"))
        score = val.select(F.col("volatility_15m").cast("double").alias("rawPrediction"), F.col(LABEL_COL))
        auc = evaluator.evaluate(score.dropna())
        persistence.append({"fold": fold["name"], "auc": float(auc), "threshold": float(threshold)})
        print(f"  Baseline persistance {fold['name']} : AUC={auc:.5f}")
    mean_persistence = sum(r["auc"] for r in persistence) / len(persistence)
    print(f"MOYENNE baseline persistance AUC={mean_persistence:.5f}")

    best = max(results, key=lambda r: r["mean_validation_auc"])
    best_config = best["config"]
    print(f"\nMeilleur config : {best_config['name']} mean val AUC={best['mean_validation_auc']:.5f}")

    # Final : seuil et entraînement sur tout le développement (<= dev_end).
    train_final = df.filter(F.col("window_start") <= F.lit(dev_end))
    test_final = df.filter(
        (F.col("window_start") >= F.lit(test_start)) & (F.col("window_start") <= F.lit(test_end))
    )
    threshold_final = train_final.approxQuantile(TARGET_COL, [0.75], 0.001)[0]
    train_final = train_final.withColumn(LABEL_COL, (F.col(TARGET_COL) > F.lit(threshold_final)).cast("int"))
    test_final = test_final.withColumn(LABEL_COL, (F.col(TARGET_COL) > F.lit(threshold_final)).cast("int"))
    model_final = make_pipeline(FEATURE_COLUMNS, best_config).fit(train_final)
    auc_test, test_metrics = evaluate(model_final, test_final, evaluator)
    print(f"TEST FINAL : AUC={auc_test:.5f} accuracy={test_metrics['accuracy']:.5f} "
          f"F1={test_metrics['f1']:.5f} precision={test_metrics['precision']:.5f} "
          f"recall={test_metrics['recall']:.5f} rows={test_final.count():,}")

    model_final.write().overwrite().save(args.model_path)
    importance = {}
    try:
        imp = model_final.stages[-1].featureImportances
        importance = {name: float(v) for name, v in zip(FEATURE_COLUMNS, imp.toArray())}
    except Exception:
        pass

    run_id = f"{args.model_version}_{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}"
    metrics_row = {
        "run_id": run_id,
        "run_timestamp": datetime.now(timezone.utc),
        "model_type": "gbt",
        "model_version": args.model_version,
        "model_path": args.model_path,
        "features": ",".join(FEATURE_COLUMNS),
        "train_rows": int(train_final.count()),
        "validation_rows": int(sum(f["val_rows"] for f in best["folds"])),
        "test_rows": int(test_final.count()),
        "auc_validation": float(best["mean_validation_auc"]),
        "auc_test": float(auc_test),
        "f1_test": float(test_metrics["f1"]),
        "precision_test": float(test_metrics["precision"]),
        "recall_test": float(test_metrics["recall"]),
        "accuracy_test": float(test_metrics["accuracy"]),
        "backtest_strategy_return": None,
        "backtest_buy_hold_return": None,
        "backtest_trades": None,
        "backtest_hit_rate": None,
        "backtest_sharpe": None,
    }
    spark.createDataFrame([metrics_row], schema=METRICS_SCHEMA).write.format("delta").mode("append").option(
        "mergeSchema", "true"
    ).save(args.metrics_table)

    payload = {
        "protocol": {
            "features_path": args.features_path,
            "target": "standard deviation of next 15 one-minute log returns",
            "target_column": TARGET_COL,
            "label": "future_vol_15m > training 75th percentile",
            "purge_minutes": 15,
            "rows_model": int(total),
            "dev_end": str(dev_end),
            "test_start": str(test_start),
            "test_end": str(test_end),
            "threshold_final": float(threshold_final),
            "folds": [{**f, "train_end": str(f["train_end"]), "val_start": str(f["val_start"]), "val_end": str(f["val_end"])} for f in folds],
        },
        "configs": results,
        "persistence_baseline": persistence,
        "persistence_mean_auc": float(mean_persistence),
        "selected_config": best_config,
        "selected_mean_validation_auc": best["mean_validation_auc"],
        "selected_mean_validation_accuracy": best["mean_validation_accuracy"],
        "final_test": {
            "run_id": run_id,
            "model_path": args.model_path,
            "threshold": float(threshold_final),
            "auc": float(auc_test),
            "precision": float(test_metrics["precision"]),
            "recall": float(test_metrics["recall"]),
            "f1": float(test_metrics["f1"]),
            "accuracy": float(test_metrics["accuracy"]),
            "rows": int(test_final.count()),
            "positive_rate": float(test_final.agg(F.avg(LABEL_COL)).first()[0]),
            "confusion": {k: int(test_metrics[k]) for k in ("tp", "fp", "fn", "tn")},
        },
        "feature_importance": importance,
    }
    if args.output_json:
        with open(args.output_json, "w", encoding="utf-8") as handle:
            json.dump(payload, handle, indent=2, ensure_ascii=False)
        print(f"JSON écrit : {args.output_json}")
    spark.stop()


if __name__ == "__main__":
    main()
