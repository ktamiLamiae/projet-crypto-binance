# Step 3 — Feature engineering, MLlib, évaluation et backtest

> **AVERTISSEMENT (28/12/2026).** Les scores historiques affichés dans ce
> document (mock GBT/RF, 0,7420/0,7853 AUC) ont été calculés avant la correction
> d'une erreur de jointure du label : le futur `t+5` pointait en réalité vers
> `t-5`. Ils sont **invalides** et ne doivent pas être utilisés. Le pipeline est
> corrigé dans `build_features.py` ; le modèle réel testé proprement est décrit
> dans [REAL_MODEL_TRAINING_REPORT.md](REAL_MODEL_TRAINING_REPORT.md).

> Tous les scores de ce document sont calculés sur les données **mock**. Pour la
> procédure d'entraînement sur les données réelles collectées par NiFi, voir
> [REAL_DATA_ML.md](REAL_DATA_ML.md). Le premier entraînement réel (klines
> Binance, 60 jours) est dans
> [REAL_MODEL_TRAINING_REPORT.md](REAL_MODEL_TRAINING_REPORT.md).

**Rôle** : Membre 2 — Analytics & ML  
**Périmètre** : `build_features.py`, `train_ml_model.py`, `batch_inference.py`  
**Hors périmètre M2** : déploiement MLflow, logging des runs MLflow, Model Registry et DAG Airflow (M3).

---

## 1. Vue d'ensemble

```text
gold.market_metrics_1m
        │
        │  build_features.py
        ▼
gold.ml_features_1m
        │
        │  train_ml_model.py
        │   - split chronologique
        │   - GBTClassifier / RandomForestClassifier
        │   - AUC, F1, précision, rappel
        │   - backtest long-only
        ▼
s3a://lakehouse/models/<version>      +   gold.ml_runs
        │
        │  batch_inference.py
        ▼
gold.ml_predictions
```

M3 peut ensuite :

- appeler ces scripts depuis Airflow ;
- enregistrer les paramètres, métriques et modèles dans MLflow ;
- versionner les modèles dans le Model Registry ;
- comparer plusieurs runs et promouvoir le meilleur.

---

## 2. Feature engineering

### 2.1. Entrée

`build_features.py` lit :

```text
s3a://lakehouse/gold/market_metrics_1m
```

Colonnes utilisées : `symbol`, `window_start`, `close_price`, `total_volume`,
`trade_count`, `volatility_1m`, `buy_sell_ratio`, `order_book_imbalance`, `spread`.

### 2.2. Features calculées

| Feature | Formule | Rôle |
|---|---|---|
| `return_1m` | `close / lag(close) - 1` | rendement simple |
| `log_return_1m` | `log(close / lag(close))` | rendement logarithmique |
| `sma_5` | moyenne de `close` sur 5 bougies | tendance court terme |
| `sma_15` | moyenne de `close` sur 15 bougies | tendance moyenne |
| `ema_5` | EMA 5 (alpha = 2/6) | tendance réactive |
| `ema_15` | EMA 15 (alpha = 2/16) | tendance lissée |
| `rsi_14` | 100 − 100 / (1 + moyenne gains / moyenne pertes) | surachat/survente |
| `volume_sma_5` | moyenne de `total_volume` sur 5 bougies | volume normal |
| `volume_ratio` | `total_volume / volume_sma_5` | pic de volume |
| `volatility_1m` | fournie par Gold | volatilité |
| `buy_sell_ratio` | fourni par Gold | pression acheteur/vendeur |
| `order_book_imbalance` | fourni par Gold | pression du carnet |
| `spread` | fourni par Gold | coût implicite de transaction |
| `trade_count` | fourni par Gold | activité |

### 2.3. Cible

La cible n'est pas calculée avec un simple `lead()` sur les lignes : elle est obtenue par
une jointure sur `window_start + 5 minutes`.

```text
future_close = close_price à window_start + 5 min
target_return_5m = future_close / close_price - 1
label_up_next = 1 si future_close > close_price, sinon 0
```

Cette méthode est plus robuste : si une bougie manque, la ligne n'est pas étiquetée avec
le mauvais futur.

### 2.4. Gestion des valeurs manquantes

- RSI : NULL tant qu'on n'a pas 14 périodes ;
- EMA : NULL au tout début de l'historique ;
- label : NULL pour les 5 dernières minutes de chaque symbole.

Résultat sur le mock :

```text
1 656 lignes de features
1 636 lignes avec un label
```

---

## 3. Split chronologique

Jamais de `randomSplit` sur une série temporelle : cela mélange passé et futur.

Le script découpe les `window_start` distincts :

```text
train       : 70 % des fenêtres les plus anciennes
validation  : 15 % suivantes
test        : 15 % les plus récentes
```

Sur le mock :

```text
train=1128  validation=240  test=232
```

Le modèle est entraîné sur `train`, l'AUC de validation sert à comparer les modèles, et
le test n'est utilisé qu'à la fin.

---

## 4. Modèles

### 4.1. GBTClassifier

```python
GBTClassifier(
    labelCol="label",
    featuresCol="features",
    maxIter=50,
    maxDepth=5,
    seed=42,
)
```

### 4.2. RandomForestClassifier

```python
RandomForestClassifier(
    labelCol="label",
    featuresCol="features",
    numTrees=60,
    maxDepth=5,
    seed=42,
)
```

Le choix se fait avec `--model-type gbt|rf`.

---

## 5. Résultats sur le mock

### 5.1. GBT

```text
AUC validation : 0.7941
AUC test       : 0.7420
F1             : 0.6810
Precision      : 0.6371
Recall         : 0.7315
Accuracy       : 0.6810
```

Le run local précédent donnait AUC test 0,7434 et F1 0,6838 : de légères
variations sont normales lors d'un entraînement distribué (ordre des
partitions). Les deux runs confirment le même niveau de performance.

Backtest long-only, coût 1 bp, positions non chevauchantes toutes les 5 minutes :

```text
Stratégie        : +1.4734 %
Buy & hold       : +0.4157 %
Trades           : 23
Hit rate         : 0.6522
Sharpe (échant.) : 2.2479
```

### 5.2. Random Forest

```text
AUC validation : 0.8168
AUC test       : 0.7853
F1             : 0.7022
Precision      : 0.6752
Recall         : 0.7315
Accuracy       : 0.7112
```

Backtest :

```text
Stratégie        : +1.4025 %
Buy & hold       : +0.4157 %
Trades           : 21
Hit rate         : 0.6667
Sharpe (échant.) : 2.0547
```

### 5.3. Avertissement important

Ces scores sont obtenus sur le **mock synthétique**. Ils ne constituent pas une preuve de
performance sur le marché réel. Les prix du mock sont générés par une marche aléatoire
avec une autocorrélation locale ; le modèle peut donc apprendre des régularités
artificielles. Les vrais chiffres devront être recalculés sur les données Binance réelles.

---

## 6. Backtest

Le backtest est volontairement simple :

- on ne prend une position que sur les bougies dont la minute est un multiple de 5 ;
- si `prediction = 1`, on est long sur les 5 minutes suivantes ;
- rendement de la stratégie = `target_return_5m - coût` ;
- si `prediction = 0`, on reste hors marché ;
- le buy & hold suit le marché sur les mêmes périodes ;
- les rendements sont composés pour donner le rendement cumulé ;
- le Sharpe est un Sharpe par trade, annualisé approximativement par `sqrt(n_trades)`.

Limites :

- pas de short ;
- pas de slippage réaliste ;
- coût fixe en points de base ;
- positions non chevauchantes ;
- pas de gestion de portefeuille multi-actifs ;
- Sharpe non annualisé proprement.

Le but est de fournir une **baseline reproductible**, pas un backtest de production.

---

## 7. Inférence batch

`batch_inference.py` :

1. charge le modèle Spark MLlib ;
2. lit `gold.ml_features_1m` ;
3. applique le pipeline ;
4. écrit `s3a://lakehouse/gold/ml_predictions`.

Schéma produit :

| Colonne | Type | Note |
|---|---|---|
| `symbol` | string | partition |
| `window_start` | timestamp | moment de la prédiction |
| `prediction` | int | 0/1 |
| `probability` | double | probabilité de la classe 1 |
| `close_price` | decimal | prix de référence |
| `model_version` | string | ex. `gbt_v1` |
| `prediction_time` | timestamp | heure d'inférence |

Sur le mock : 1 600 prédictions. Les 56 premières lignes (14 par symbole) sont exclues
car RSI/EMA ne sont pas encore disponibles.

---

## 8. Commandes

```powershell
# Pipeline complet features -> train -> inférence
powershell.exe -NoProfile -ExecutionPolicy Bypass -File scripts/run_ml_pipeline.ps1 `
  -ModelType gbt -ModelVersion gbt_v1

# Variante Random Forest
powershell.exe -NoProfile -ExecutionPolicy Bypass -File scripts/run_ml_pipeline.ps1 `
  -ModelType rf -ModelVersion rf_v1
```

Scripts autonomes :

```powershell
docker run --rm --network projet-bigdata-binance_bigdata-net `
  -e MINIO_ROOT_USER=minioadmin -e MINIO_ROOT_PASSWORD=minioadmin123 `
  -v "${PWD}/spark_jobs:/opt/spark_jobs:ro" lakehouse-spark:3.5.1 `
  /opt/spark/bin/spark-submit --master local[2] `
  --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension `
  --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog `
  /opt/spark_jobs/build_features.py
```

Remplacer le script par `train_ml_model.py` ou `batch_inference.py` pour les autres étapes.

---

## 9. Interface M3 / MLflow / Airflow

M2 fournit :

- des scripts CLI autonomes ;
- un modèle Spark MLlib sur un chemin S3A ;
- une table Delta `gold.ml_runs` avec les métriques ;
- les paramètres et features utilisés dans chaque run.

M3 peut :

- lancer `scripts/run_ml_pipeline.ps1` ou les scripts directement ;
- logger les paramètres/métriques/modèles dans MLflow ;
- enregistrer le modèle dans le Registry ;
- créer les DAGs Airflow ;
- comparer les versions et promouvoir la meilleure.

M2 n'importe pas MLflow dans les scripts.

---

## 10. Fichiers

| Fichier | Rôle |
|---|---|
| `spark_jobs/build_features.py` | feature engineering |
| `spark_jobs/train_ml_model.py` | entraînement + évaluation + backtest |
| `spark_jobs/batch_inference.py` | inférence batch |
| `scripts/run_ml_pipeline.ps1` | orchestration locale des 3 étapes |
| `docker/spark/Dockerfile` | image Spark + Delta + S3A + numpy |
