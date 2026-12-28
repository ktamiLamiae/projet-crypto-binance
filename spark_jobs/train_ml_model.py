"""[Membre 2] Entraînement, évaluation et backtest Spark MLlib.

Le script est autonome : il n'importe pas MLflow. M3 peut l'appeler depuis
Airflow et enregistrer les runs/métriques/modèles dans MLflow.

Pipeline :
  gold.ml_features_1m
    -> split chronologique train / validation / test
    -> VectorAssembler
    -> GBTClassifier ou RandomForestClassifier
    -> AUC, F1, précision, rappel, accuracy
    -> backtest long-only sur les prédictions de test
    -> modèle Delta + ligne de métriques dans gold.ml_runs

Exemple :
  spark-submit train_ml_model.py \
    --features-path s3a://lakehouse/gold/ml_features_1m \
    --model-type gbt \
    --model-version gbt_v1
"""
from __future__ import annotations

import argparse
import math
from datetime import datetime, timezone

from pyspark.ml import Pipeline
from pyspark.ml.classification import GBTClassifier, RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import VectorAssembler
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from build_features_v2 import FEATURE_COLUMNS
from common import get_spark

# Le modèle v2 réel utilise les features enrichies. Les anciennes features de
# carnet (order_book_imbalance/spread) restent prises en compte si elles
# existent dans la table (mock), sinon elles sont ignorées par select_features.
ALL_FEATURES = FEATURE_COLUMNS + ["order_book_imbalance", "spread"]

METRICS_SCHEMA = StructType(
    [
        StructField("run_id", StringType()),
        StructField("run_timestamp", TimestampType()),
        StructField("model_type", StringType()),
        StructField("model_version", StringType()),
        StructField("model_path", StringType()),
        StructField("features", StringType()),
        StructField("train_rows", IntegerType()),
        StructField("validation_rows", IntegerType()),
        StructField("test_rows", IntegerType()),
        StructField("auc_validation", DoubleType()),
        StructField("auc_test", DoubleType()),
        StructField("f1_test", DoubleType()),
        StructField("precision_test", DoubleType()),
        StructField("recall_test", DoubleType()),
        StructField("accuracy_test", DoubleType()),
        StructField("backtest_strategy_return", DoubleType()),
        StructField("backtest_buy_hold_return", DoubleType()),
        StructField("backtest_trades", IntegerType()),
        StructField("backtest_hit_rate", DoubleType()),
        StructField("backtest_sharpe", DoubleType()),
    ]
)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Entraînement + évaluation + backtest MLlib")
    parser.add_argument("--features-path", default="s3a://lakehouse/gold/ml_features_1m")
    parser.add_argument("--model-type", choices=("gbt", "rf"), default="gbt")
    parser.add_argument("--model-version", default="gbt_v1")
    parser.add_argument("--model-path", default=None)
    parser.add_argument("--metrics-path", default="s3a://lakehouse/gold/ml_runs")
    parser.add_argument("--train-fraction", type=float, default=0.7)
    parser.add_argument("--validation-fraction", type=float, default=0.15)
    parser.add_argument("--max-iter", type=int, default=50)
    parser.add_argument("--max-depth", type=int, default=5)
    parser.add_argument("--num-trees", type=int, default=60)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--cost-bps", type=float, default=1.0, help="Coût par trade en points de base")
    parser.add_argument(
        "--min-non-null-ratio",
        type=float,
        default=0.5,
        help="Une feature est gardée si elle est non nulle sur au moins ce ratio",
    )
    return parser.parse_args()


def split_time(df, train_fraction: float, validation_fraction: float):
    """Split chronologique basé sur les window_start distincts."""
    times = [
        row["window_start"]
        for row in df.select("window_start").distinct().orderBy("window_start").collect()
    ]
    n = len(times)
    if n < 10:
        raise ValueError(f"Pas assez de fenêtres pour un split : {n}")
    train_end = times[max(1, int(n * train_fraction)) - 1]
    val_end = times[max(2, int(n * (train_fraction + validation_fraction))) - 1]

    train = df.filter(F.col("window_start") <= F.lit(train_end))
    validation = df.filter(
        (F.col("window_start") > F.lit(train_end))
        & (F.col("window_start") <= F.lit(val_end))
    )
    test = df.filter(F.col("window_start") > F.lit(val_end))
    return train, validation, test


def select_features(df) -> list[str]:
    count = df.count()
    if count == 0:
        raise ValueError("Table de features vide")
    available = [c for c in ALL_FEATURES if c in df.columns]
    if not available:
        raise ValueError("Aucune feature connue trouvée")
    counts = df.agg(*(F.count(F.col(c)).alias(c) for c in available)).first().asDict()
    selected = [
        c for c in available if counts[c] / count >= 0.5
    ]
    if not selected:
        raise ValueError("Aucune feature suffisamment renseignée")
    return selected


def classification_metrics(predictions) -> dict[str, float]:
    tp = predictions.filter((F.col("prediction") == 1) & (F.col("label") == 1)).count()
    fp = predictions.filter((F.col("prediction") == 1) & (F.col("label") == 0)).count()
    fn = predictions.filter((F.col("prediction") == 0) & (F.col("label") == 1)).count()
    tn = predictions.filter((F.col("prediction") == 0) & (F.col("label") == 0)).count()
    precision = tp / (tp + fp) if (tp + fp) else 0.0
    recall = tp / (tp + fn) if (tp + fn) else 0.0
    f1 = 2 * precision * recall / (precision + recall) if (precision + recall) else 0.0
    accuracy = (tp + tn) / (tp + fp + fn + tn) if (tp + fp + fn + tn) else 0.0
    return {
        "tp": tp,
        "fp": fp,
        "fn": fn,
        "tn": tn,
        "precision": precision,
        "recall": recall,
        "f1": f1,
        "accuracy": accuracy,
    }


def backtest(predictions, cost_bps: float) -> dict[str, float]:
    """Backtest long-only, non chevauchant (une position toutes les 5 minutes).

    On considère que le signal est pris sur les bougies dont la minute est un
    multiple de 5, pour éviter de compter 5 fois le même rendement à 5 minutes.
    """
    rows = (
        predictions.filter(F.minute("window_start") % 5 == 0)
        .filter(F.col("target_return_5m").isNotNull())
        .select(
            "window_start",
            "symbol",
            "prediction",
            "target_return_5m",
            "probability",
        )
        .orderBy("window_start", "symbol")
        .collect()
    )
    if not rows:
        return {
            "strategy_return": 0.0,
            "buy_hold_return": 0.0,
            "trades": 0,
            "hit_rate": 0.0,
            "sharpe": 0.0,
        }

    cost = cost_bps / 10_000.0
    strategy_equity = 1.0
    buy_hold_equity = 1.0
    strategy_returns: list[float] = []
    trades = 0
    wins = 0
    for row in rows:
        ret = float(row["target_return_5m"])
        pred = int(row["prediction"])
        # buy & hold : on suit le marché sur chaque période
        buy_hold_equity *= 1.0 + ret
        if pred == 1:
            strat_ret = ret - cost
            trades += 1
            if ret > 0:
                wins += 1
            strategy_equity *= 1.0 + strat_ret
            strategy_returns.append(strat_ret)

    if len(strategy_returns) >= 2:
        mean = sum(strategy_returns) / len(strategy_returns)
        variance = sum((x - mean) ** 2 for x in strategy_returns) / (len(strategy_returns) - 1)
        sharpe = mean / math.sqrt(variance) * math.sqrt(len(strategy_returns)) if variance > 0 else 0.0
    else:
        sharpe = 0.0

    return {
        "strategy_return": strategy_equity - 1.0,
        "buy_hold_return": buy_hold_equity - 1.0,
        "trades": trades,
        "hit_rate": wins / trades if trades else 0.0,
        "sharpe": sharpe,
    }


def main() -> None:
    args = parse_args()
    spark = get_spark("train_ml_model")
    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.shuffle.partitions", "8")

    df = spark.read.format("delta").load(args.features_path)
    if "label_up_next" not in df.columns:
        raise ValueError("label_up_next absent de la table de features")

    features = select_features(df)
    print(f"Features retenues ({len(features)}) : {', '.join(features)}")

    df = df.withColumn("label", F.col("label_up_next").cast("int"))
    df = df.dropna(subset=features + ["label"])
    if df.count() == 0:
        raise ValueError("Aucune ligne complète après suppression des NULL")

    train, validation, test = split_time(
        df, args.train_fraction, args.validation_fraction
    )
    train_count, val_count, test_count = train.count(), validation.count(), test.count()
    print(f"Split : train={train_count}, validation={val_count}, test={test_count}")
    if train_count == 0 or val_count == 0 or test_count == 0:
        raise ValueError("Split vide : ajuster les fractions ou charger plus d'historique")

    print(
        "Distribution du label (train) : "
        f"{train.groupBy('label').count().orderBy('label').collect()}"
    )

    assembler = VectorAssembler(
        inputCols=features, outputCol="features", handleInvalid="skip"
    )
    if args.model_type == "gbt":
        classifier = GBTClassifier(
            labelCol="label",
            featuresCol="features",
            maxIter=args.max_iter,
            maxDepth=args.max_depth,
            seed=args.seed,
        )
    else:
        classifier = RandomForestClassifier(
            labelCol="label",
            featuresCol="features",
            numTrees=args.num_trees,
            maxDepth=args.max_depth,
            seed=args.seed,
        )

    pipeline = Pipeline(stages=[assembler, classifier])
    model = pipeline.fit(train)

    auc_evaluator = BinaryClassificationEvaluator(
        labelCol="label", rawPredictionCol="rawPrediction", metricName="areaUnderROC"
    )
    val_pred = model.transform(validation)
    test_pred = model.transform(test)
    auc_val = auc_evaluator.evaluate(val_pred)
    auc_test = auc_evaluator.evaluate(test_pred)
    cls = classification_metrics(test_pred)
    bt = backtest(test_pred, args.cost_bps)

    print(f"AUC validation : {auc_val:.4f}")
    print(f"AUC test       : {auc_test:.4f}")
    print(
        "Test : "
        f"F1={cls['f1']:.4f} precision={cls['precision']:.4f} "
        f"recall={cls['recall']:.4f} accuracy={cls['accuracy']:.4f}"
    )
    print(
        "Backtest : "
        f"stratégie={bt['strategy_return']:.4%} buy&hold={bt['buy_hold_return']:.4%} "
        f"trades={bt['trades']} hit_rate={bt['hit_rate']:.4f} sharpe={bt['sharpe']:.4f}"
    )

    model_path = args.model_path or f"s3a://lakehouse/models/{args.model_version}"
    model.write().overwrite().save(model_path)
    print(f"Modèle sauvegardé : {model_path}")

    run_id = f"{args.model_version}_{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}"
    metrics_row = {
        "run_id": run_id,
        "run_timestamp": datetime.now(timezone.utc),
        "model_type": args.model_type,
        "model_version": args.model_version,
        "model_path": model_path,
        "features": ",".join(features),
        "train_rows": train_count,
        "validation_rows": val_count,
        "test_rows": test_count,
        "auc_validation": float(auc_val),
        "auc_test": float(auc_test),
        "f1_test": float(cls["f1"]),
        "precision_test": float(cls["precision"]),
        "recall_test": float(cls["recall"]),
        "accuracy_test": float(cls["accuracy"]),
        "backtest_strategy_return": float(bt["strategy_return"]),
        "backtest_buy_hold_return": float(bt["buy_hold_return"]),
        "backtest_trades": int(bt["trades"]),
        "backtest_hit_rate": float(bt["hit_rate"]),
        "backtest_sharpe": float(bt["sharpe"]),
    }
    metrics_df = spark.createDataFrame([metrics_row], schema=METRICS_SCHEMA)
    (
        metrics_df.write.format("delta")
        .mode("append")
        .option("mergeSchema", "true")
        .save(args.metrics_path)
    )
    print(f"Métriques enregistrées : {args.metrics_path} (run_id={run_id})")
    spark.stop()


if __name__ == "__main__":
    main()
