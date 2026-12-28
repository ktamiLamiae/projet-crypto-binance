"""Validation walk-forward et sélection d'un modèle GBT réel enrichi (v2).

Protocole :
  - 180 jours de features v2 ;
  - 30 derniers jours gardés comme test final ;
  - 3 folds de validation walk-forward (20 jours chacun) sur les 150 premiers jours ;
  - purge de 6 minutes entre train et validation/test pour les labels t+5 ;
  - sélection du config sur l'AUC moyenne de validation ;
  - entraînement final sur les 150 jours, évaluation unique sur le test.

Le test final n'est jamais utilisé pour choisir le modèle.
"""
from __future__ import annotations

import argparse
import json
from datetime import timedelta

from pyspark.ml import Pipeline
from pyspark.ml.classification import GBTClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import VectorAssembler
from pyspark.sql import functions as F

from build_features_v2 import FEATURE_COLUMNS
from common import get_spark
from train_ml_model import METRICS_SCHEMA, classification_metrics

CONFIGS = [
    {"name": "gbt_base12", "features": "base12", "family": "gbt", "maxIter": 50, "maxDepth": 5, "stepSize": 0.1},
    {"name": "gbt_v2_50", "features": "v2", "family": "gbt", "maxIter": 50, "maxDepth": 5, "stepSize": 0.1},
    {"name": "gbt_v2_deep", "features": "v2", "family": "gbt", "maxIter": 100, "maxDepth": 6, "stepSize": 0.08},
]


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Walk-forward réel v2")
    parser.add_argument("--features-path", default="s3a://lakehouse/gold/ml_features_real_v2_1m")
    parser.add_argument("--output-json", default="/opt/data/walk_forward_real_results.json")
    parser.add_argument("--final-model-version", default="gbt_real_v2")
    parser.add_argument("--final-model-path", default="s3a://lakehouse/models/gbt_real_v2")
    parser.add_argument("--metrics-table", default="s3a://lakehouse/gold/ml_runs_real_v2")
    return parser.parse_args()


def make_pipeline(features: list[str], config: dict) -> Pipeline:
    assembler = VectorAssembler(inputCols=features, outputCol="features", handleInvalid="skip")
    classifier = GBTClassifier(
        labelCol="label",
        featuresCol="features",
        maxIter=config.get("maxIter", 50),
        maxDepth=config.get("maxDepth", 5),
        stepSize=config.get("stepSize", 0.1),
        seed=42,
    )
    return Pipeline(stages=[assembler, classifier])


def eval_part(model, part, evaluator):
    predictions = model.transform(part)
    auc = evaluator.evaluate(predictions)
    metrics = classification_metrics(predictions)
    return auc, metrics


def main() -> None:
    args = parse_args()
    spark = get_spark("walk_forward_real")
    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.shuffle.partitions", "16")

    df = spark.read.format("delta").load(args.features_path)
    # On garde exactement les mêmes lignes pour tous les configs afin que la
    # comparaison base12 / v2 soit équitable.
    df = df.withColumn("label", F.col("label_up_next").cast("int"))
    df = df.dropna(subset=FEATURE_COLUMNS + ["label"]).select(
        "symbol", "window_start", "close_price", "target_return_5m", "label", *FEATURE_COLUMNS
    ).cache()
    total = df.count()
    print(f"Lignes modélisables (features complètes + label) : {total:,}")

    bounds = df.agg(F.min("window_start").alias("min_ts"), F.max("window_start").alias("max_ts")).first()
    dev_start = bounds["min_ts"]
    max_ts = bounds["max_ts"]
    test_start = max_ts - timedelta(days=30) + timedelta(minutes=1)
    dev_end = test_start - timedelta(minutes=6)
    print(f"dev_start={dev_start} | dev_end={dev_end} | test_start={test_start} | max_ts={max_ts}")

    # Trois blocs de validation de 20 jours, à la fin des 150 jours de dev.
    folds = []
    # fold 3: les 20 jours qui précèdent test_start
    blocks = [
        (dev_end - timedelta(days=20) + timedelta(minutes=1), dev_end),
        (dev_end - timedelta(days=40) + timedelta(minutes=1), dev_end - timedelta(days=20)),
        (dev_end - timedelta(days=60) + timedelta(minutes=1), dev_end - timedelta(days=40)),
    ]
    # Remettre dans l'ordre chronologique : fold 1 (il y a 60-40 jours), puis 40-20, puis 20-0.
    for idx, (val_start, val_end) in enumerate(reversed(blocks), start=1):
        train_end = val_start - timedelta(minutes=6)
        folds.append({"name": f"fold{idx}", "train_end": train_end, "val_start": val_start, "val_end": val_end})

    print("Folds walk-forward :")
    for f in folds:
        print(f"  {f['name']}: train <= {f['train_end']} | val {f['val_start']} -> {f['val_end']}")

    base12 = FEATURE_COLUMNS[:12]
    evaluator = BinaryClassificationEvaluator(
        labelCol="label", rawPredictionCol="rawPrediction", metricName="areaUnderROC"
    )
    results = []

    for config in CONFIGS:
        features = base12 if config["features"] == "base12" else FEATURE_COLUMNS
        print(f"\n=== {config['name']} ({len(features)} features) ===")
        fold_results = []
        for fold in folds:
            train = df.filter(
                (F.col("window_start") >= F.lit(dev_start))
                & (F.col("window_start") <= F.lit(fold["train_end"]))
            )
            val = df.filter(
                (F.col("window_start") >= F.lit(fold["val_start"]))
                & (F.col("window_start") <= F.lit(fold["val_end"]))
            )
            model = make_pipeline(features, config).fit(train)
            auc, metrics = eval_part(model, val, evaluator)
            row = {
                "fold": fold["name"],
                "auc": float(auc),
                "accuracy": float(metrics["accuracy"]),
                "f1": float(metrics["f1"]),
                "precision": float(metrics["precision"]),
                "recall": float(metrics["recall"]),
                "val_rows": int(val.count()),
            }
            fold_results.append(row)
            print(f"  {fold['name']} : AUC={auc:.5f} acc={metrics['accuracy']:.5f} "
                  f"F1={metrics['f1']:.5f} val_rows={row['val_rows']:,}")

        mean_auc = sum(r["auc"] for r in fold_results) / len(fold_results)
        mean_acc = sum(r["accuracy"] for r in fold_results) / len(fold_results)
        result = {
            "config": config,
            "features_count": len(features),
            "mean_validation_auc": float(mean_auc),
            "mean_validation_accuracy": float(mean_acc),
            "folds": fold_results,
        }
        results.append(result)
        print(f"  MOYENNE validation AUC={mean_auc:.5f} accuracy={mean_acc:.5f}")

    best = max(results, key=lambda r: r["mean_validation_auc"])
    best_config = best["config"]
    best_features = base12 if best_config["features"] == "base12" else FEATURE_COLUMNS
    print(f"\nMeilleur config : {best_config['name']} (mean val AUC={best['mean_validation_auc']:.5f})")

    # ---- Entraînement final sur dev, évaluation unique sur test ----
    train_final = df.filter(F.col("window_start") <= F.lit(dev_end))
    test_final = df.filter(F.col("window_start") >= F.lit(test_start))
    model_final = make_pipeline(best_features, best_config).fit(train_final)
    auc_test, test_metrics = eval_part(model_final, test_final, evaluator)
    print(f"TEST FINAL : AUC={auc_test:.5f} accuracy={test_metrics['accuracy']:.5f} "
          f"F1={test_metrics['f1']:.5f} precision={test_metrics['precision']:.5f} "
          f"recall={test_metrics['recall']:.5f} rows={test_final.count():,}")

    model_path = args.final_model_path
    model_final.write().overwrite().save(model_path)

    # Importance des features du modèle final.
    importance = {}
    try:
        importances = model_final.stages[-1].featureImportances
        importance = {name: float(value) for name, value in zip(best_features, importances.toArray())}
    except Exception:
        pass

    print(f"Modèle final sauvegardé : {model_path}")

    # Table de métriques compatible avec log_mlflow.py
    from datetime import datetime, timezone
    run_id = f"{args.final_model_version}_{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}"
    metrics_row = {
        "run_id": run_id,
        "run_timestamp": datetime.now(timezone.utc),
        "model_type": "gbt",
        "model_version": args.final_model_version,
        "model_path": model_path,
        "features": ",".join(best_features),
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
    metrics_df = spark.createDataFrame([metrics_row], schema=METRICS_SCHEMA)
    metrics_df.write.format("delta").mode("append").option("mergeSchema", "true").save(args.metrics_table)

    payload = {
        "protocol": {
            "features_path": args.features_path,
            "rows_model": int(total),
            "dev_start": str(dev_start),
            "dev_end": str(dev_end),
            "test_start": str(test_start),
            "test_end": str(max_ts),
            "purge_minutes": 5,
            "folds": [{**f, "train_end": str(f["train_end"]), "val_start": str(f["val_start"]), "val_end": str(f["val_end"])} for f in folds],
        },
        "configs": results,
        "selected_config": best_config,
        "selected_mean_validation_auc": best["mean_validation_auc"],
        "selected_mean_validation_accuracy": best["mean_validation_accuracy"],
        "final_test": {
            "run_id": run_id,
            "model_path": model_path,
            "auc": float(auc_test),
            **{k: float(v) for k, v in test_metrics.items() if k in ("precision", "recall", "f1", "accuracy")},
            "confusion": {k: int(test_metrics[k]) for k in ("tp", "fp", "fn", "tn")},
            "rows": int(test_final.count()),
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
