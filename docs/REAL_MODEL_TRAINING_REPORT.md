# Rapport d'entraînement du modèle sur données réelles Binance

**Date du run :** 27/12/2026 (UTC)  
**Modèle retenu :** GBT `gbt_real_v1`  
**Données :** klines Binance 1 minute, 60 jours, 4 paires  
**Résultat principal :** accuracy test **70,92 %**, ROC AUC **0,7879**, F1 **0,6973**

> **Version vulgarisée / vue d'ensemble :**
> [RAPPORT_GENERAL_ENTRAINEMENT_REEL.md](RAPPORT_GENERAL_ENTRAINEMENT_REEL.md).
> Le présent document est l'annexe technique détaillée.

> Ce rapport décrit l'intégralité de la démarche : collecte, construction Gold,
> features, labels, split chronologique, entraînement, évaluation, backtest,
> MLflow, limites et commandes de reproduction.
>
> Les scores mock précédents (GBT : accuracy 68,10 %, AUC 0,7420) restent valables
> pour les données simulées. Ce rapport concerne un **nouveau modèle**, entraîné
> sur des **prix réels Binance**.

---

## 1. Pourquoi ne pas avoir utilisé les 35 814 trades NiFi ?

Le flux NiFi a été réellement validé sur 35 814 trades Binance, mais sur seulement
**8 minutes**. Cela représente **28 bougies Gold 1 minute**, très loin de ce qu'il
faut pour un split chronologique train/validation/test crédible.

Pour ce run, la source réelle retenue est donc l'**historique officiel de klines
1 minute de l'API publique Binance**. Le flux NiFi reste validé séparément pour
l'ingestion temps réel ; il n'a pas servi à l'entraînement de ce modèle.

---

## 2. Collecte des données réelles

### 2.1. Source

- API : `https://api.binance.com/api/v3/klines`
- Intervalle : `1m`
- Paires : `BTCUSDT`, `ETHUSDT`, `BNBUSDT`, `SOLUSDT`
- Profondeur : **60 jours**
- Fin : fin de la dernière minute complète au moment du run
- Début : **2026-10-28 20:12 UTC**
- Fin : **2026-12-27 20:11 UTC**

Script : [scripts/fetch_binance_klines.py](../scripts/fetch_binance_klines.py)

Commande exécutée :

```powershell
python scripts\fetch_binance_klines.py --days 60 --output data\binance_klines_1m.parquet
```

### 2.2. Volume

| Symbole | Bougies | Début | Fin |
|---|---:|---|---|
| BTCUSDT | 86 400 | 2026-10-28 20:12 | 2026-12-27 20:11 |
| ETHUSDT | 86 400 | idem | idem |
| BNBUSDT | 86 400 | idem | idem |
| SOLUSDT | 86 400 | idem | idem |
| **Total** | **345 600** | | |

- 86 400 minutes = 60 jours × 1 440 minutes ;
- aucune duplication `(symbol, open_time)` ;
- fichier local : `data/binance_klines_1m.parquet` (`data/` est ignoré par Git) ;
- copie Delta brute dans MinIO : `s3a://lakehouse/real/klines_1m`.

### 2.3. Pagination et fiabilité

- 87 appels API par symbole, 1 000 bougies par appel ;
- reprise en cas de HTTP 429/5xx ;
- pauses courtes entre appels ;
- les timestamps sont convertis en UTC naïf pour Spark ;
- la dernière minute incomplète est exclue.

---

## 3. Construction de la table Gold réelle

Script : [spark_jobs/klines_to_gold_metrics.py](../spark_jobs/klines_to_gold_metrics.py)

Commande exécutée :

```powershell
docker run --rm --network projet-bigdata-binance_bigdata-net `
  -e MINIO_ROOT_USER=minioadmin -e MINIO_ROOT_PASSWORD=minioadmin123 `
  -e MINIO_ENDPOINT=http://minio:9000 `
  -v "${PWD}\spark_jobs:/opt/spark_jobs:ro" `
  -v "${PWD}\data:/opt/data:ro" `
  lakehouse-spark:3.5.1 /opt/spark/bin/spark-submit --master local[4] `
  --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension `
  --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog `
  /opt/spark_jobs/klines_to_gold_metrics.py `
  --input-path /opt/data/binance_klines_1m.parquet
```

Tables produites :

- brute : `s3a://lakehouse/real/klines_1m` (345 600 lignes) ;
- Gold compatible M2 : `s3a://lakehouse/gold/real_market_metrics_1m`
  (345 600 lignes, partitionnée par `symbol`).

### 3.1. Correspondance kline → Gold

| Colonne Gold | Calcul |
|---|---|
| `window_start` | `open_time` de la kline |
| `window_end` | `window_start + 1 minute` |
| `open_price`, `high_price`, `low_price`, `close_price` | champs OHLC de la kline |
| `total_volume` | volume en actif de base |
| `quote_volume` | volume en USDT |
| `vwap` | `quote_volume / total_volume` |
| `buy_volume` | `taker_buy_base_volume` (achats agresseurs) |
| `sell_volume` | `max(total_volume - buy_volume, 0)` |
| `buy_sell_ratio` | `buy_volume / (sell_volume + 1e-9)` |
| `trade_count` | nombre de trades de la kline |
| `volatility_1m` | estimateur de Parkinson (voir ci-dessous) |
| `order_book_imbalance`, `spread`, `mid_price` | `NULL` — pas de carnet d'ordres réel |

### 3.2. Volatilité 1 minute

Les klines ne permettent pas de reproduire exactement la volatilité du Gold mock
(écart-type des log-prix des trades individuels). Pour ce run réel :

```text
volatility_1m = sqrt( (ln(high_price / low_price))² / (4 × ln(2)) )
```

C'est l'estimateur de Parkinson sur une barre de 1 minute. Il utilise le range
high/low et reste cohérent avec une volatilité intra-barre. C'est une différence
méthodologique importante par rapport aux Gold M2 basés sur les trades.

### 3.3. Contrôles qualité du Gold réel

| Contrôle | Résultat |
|---|---:|
| Lignes Gold | 345 600 |
| Symboles | 4 |
| Bougies par symbole | 86 400 |
| Doublons `(symbol, window_start)` | 0 |
| OHLC incohérents | 0 |
| Volumes négatifs | 0 |
| Plage | 2026-10-28 20:12 → 2026-12-27 20:11 UTC |

---

## 4. Feature engineering

Script : [spark_jobs/build_features.py](../spark_jobs/build_features.py)

Commande exécutée :

```powershell
docker run --rm --network projet-bigdata-binance_bigdata-net `
  -e MINIO_ROOT_USER=minioadmin -e MINIO_ROOT_PASSWORD=minioadmin123 `
  -e MINIO_ENDPOINT=http://minio:9000 `
  -v "${PWD}\spark_jobs:/opt/spark_jobs:ro" `
  lakehouse-spark:3.5.1 /opt/spark/bin/spark-submit --master local[4] `
  --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension `
  --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog `
  /opt/spark_jobs/build_features.py `
  --input-path s3a://lakehouse/gold/real_market_metrics_1m `
  --output-path s3a://lakehouse/gold/ml_features_real_1m `
  --horizon 5
```

Sortie : `s3a://lakehouse/gold/ml_features_real_1m`

### 4.1. Features candidates

| Feature | Calcul | Rôle |
|---|---|---|
| `return_1m` | `close_t / close_{t-1} - 1` | rendement simple |
| `log_return_1m` | `ln(close_t / close_{t-1})` | rendement composé |
| `sma_5`, `sma_15` | moyenne mobile 5 / 15 bougies | tendance courte/moyenne |
| `ema_5`, `ema_15` | moyenne exponentielle `alpha=2/(span+1)` | tendance lissée |
| `rsi_14` | RSI sur gains/pertes moyens 14 période | momentum |
| `volume_sma_5` | moyenne volume 5 bougies | volume normal |
| `volume_ratio` | volume courant / volume SMA 5 | pic d'activité |
| `volatility_1m` | Parkinson 1 minute | volatilité |
| `buy_sell_ratio` | volume acheteur agresseur / vendeur | pression d'achat |
| `order_book_imbalance` | **toutes valeurs nulles** | carnet absent sur klines |
| `spread` | **toutes valeurs nulles** | carnet absent sur klines |
| `trade_count` | nombre de trades de la bougie | activité |

Deux features sur 14 (`order_book_imbalance`, `spread`) sont 100 % nulles pour ces
données. Le script d'entraînement retire automatiquement les features non nulles
sur moins de 50 % des lignes. Le modèle réel utilise donc **12 features** :

```text
return_1m, log_return_1m, sma_5, sma_15, ema_5, ema_15,
rsi_14, volume_sma_5, volume_ratio, volatility_1m,
buy_sell_ratio, trade_count
```

### 4.2. Optimisation de l'EMA

L'ancienne implémentation calculait l'EMA avec un UDF Python sur
`collect_list(...).over(Window.unboundedPreceding)`. Pour chaque ligne, elle
recalculait l'EMA depuis le début : coût quadratique, intenable sur 86 400
bougies par symbole.

Elle a été remplacée par un calcul pandas par groupe :

```python
pdf = pdf.sort_values("window_start")
pdf["ema_5"] = pdf["_close"].ewm(span=5, adjust=False).mean()
pdf["ema_15"] = pdf["_close"].ewm(span=15, adjust=False).mean()
```

via `groupBy("symbol").applyInPandas(...)`.

Validation de non-régression : sur les 1 656 lignes du mock, la différence
maximale entre les anciennes et nouvelles valeurs EMA est **0.0**.

### 4.3. Labels

Pour chaque ligne `(symbol, t)` :

```text
target_return_5m = close(t + 5 minutes) / close(t) - 1
label_up_next    = 1 si close(t + 5) > close(t), sinon 0
```

- horizon : **5 minutes** ;
- jointure exacte sur `window_start + 5 minutes`, pas de `lead()` simple ;
- aucune donnée future n'entre dans les features ;
- les 5 dernières minutes de chaque symbole n'ont pas de label ;
- 345 580 lignes labellisées sur 345 600.

Après suppression des lignes sans label et des 56 lignes dont le RSI est NULL
(les 14 premières lignes de chaque symbole), le dataset de modélisation contient
**345 544 lignes**.

---

## 5. Split chronologique

Script : [spark_jobs/train_ml_model.py](../spark_jobs/train_ml_model.py)

Le split est effectué sur les **timestamps distincts** triés, pas sur des lignes
mélangées :

```text
train      : 70 % des timestamps les plus anciens
validation : 15 % suivants
test       : 15 % les plus récents
```

Aucun `randomSplit`, aucun mélange passé/futur.

| Ensemble | Période UTC | Lignes |
|---|---|---:|
| Train | 2026-10-28 20:26 → 2026-12-09 20:15 | 241 880 |
| Validation | 2026-12-09 20:16 → 2026-12-18 20:13 | 51 832 |
| Test | 2026-12-18 20:14 → 2026-12-27 20:11 | 51 832 |

- Distribution train : **118 909** labels 0, **122 971** labels 1.
- Distribution test : **27 203** labels 0, **24 629** labels 1.
- Baseline « toujours la classe majoritaire » sur le test : **52,48 %**.
- Le test contient 12 958 minutes par symbole, soit environ **9 jours**.

Le test n'a été utilisé ni pour choisir les hyperparamètres ni pour choisir le
modèle.

---

## 6. Modèles entraînés

Deux modèles Spark MLlib ont été entraînés avec les mêmes features et le même
split.

Pipeline :

```text
features (12 colonnes)
  → VectorAssembler
  → GBTClassifier OU RandomForestClassifier
  → prédiction binaire à seuil 0.5
```

- Pas de normalisation : les arbres sont invariants aux échelles.
- `handleInvalid="skip"` sur le VectorAssembler.
- Aucune recherche d'hyperparamètres n'a été faite : ce sont les paramètres par
  défaut du script, utilisés comme baseline reproductible.

### 6.1. GBT `gbt_real_v1`

```text
maxIter  = 50
maxDepth = 5
seed     = 42
coût     = 1 bp par trade dans le backtest
```

### 6.2. Random Forest `rf_real_v1`

```text
numTrees = 60
maxDepth = 5
seed     = 42
coût     = 1 bp par trade dans le backtest
```

### 6.3. Sélection du modèle

Sélection sur **AUC de validation** :

| Modèle | AUC validation | AUC test |
|---|---:|---:|
| GBT | **0,7856** | **0,7879** |
| Random Forest | 0,7750 | 0,7774 |

Le GBT a été retenu. Les métriques de test sont reportées une fois le choix fait ;
elles n'ont pas servi à sélectionner le modèle.

---

## 7. Résultats sur le test chronologique

### 7.1. Métriques

| Métrique | GBT `gbt_real_v1` | Random Forest `rf_real_v1` |
|---|---:|---:|
| Accuracy test | **0,7092** | 0,7067 |
| ROC AUC test | **0,7879** | 0,7774 |
| F1 test | 0,6973 | **0,6988** |
| Précision test | **0,6899** | 0,6824 |
| Rappel test | 0,7048 | **0,7161** |
| Baseline majoritaire | 0,5248 | 0,5248 |

### 7.2. Matrices de confusion

GBT :

| | Prédit 0 | Prédit 1 |
|---|---:|---:|
| Réel 0 | 19 401 | 7 802 |
| Réel 1 | 7 270 | 17 359 |

Random Forest :

| | Prédit 0 | Prédit 1 |
|---|---:|---:|
| Réel 0 | 18 994 | 8 209 |
| Réel 1 | 6 992 | 17 637 |

### 7.3. Importance des features

GBT (`featureImportances` Spark MLlib) :

| Feature | Importance |
|---|---:|
| `rsi_14` | 0,5601 |
| `return_1m` | 0,1952 |
| `buy_sell_ratio` | 0,0795 |
| `volume_ratio` | 0,0678 |
| `volume_sma_5` | 0,0347 |
| `trade_count` | 0,0281 |
| `volatility_1m` | 0,0236 |
| `sma_15` | 0,0034 |
| `sma_5` | 0,0028 |
| `ema_15` | 0,0024 |
| `ema_5` | 0,0023 |
| `log_return_1m` | 0,0000 |

Random Forest :

| Feature | Importance |
|---|---:|
| `rsi_14` | 0,6694 |
| `return_1m` | 0,1548 |
| `log_return_1m` | 0,1328 |
| `buy_sell_ratio` | 0,0363 |
| `volume_ratio` | 0,0044 |
| autres | < 0,002 chacun |

Les deux modèles s'appuient principalement sur le RSI et le rendement 1 minute.
Le signal est donc surtout un signal de **momentum court terme**.

---

## 8. Backtest : attention aux chiffres

### 8.1. Limite du backtest historique

La colonne `backtest_strategy_return` écrite par `train_ml_model.py` dans
`gold/ml_runs_real` provient de l'ancien backtest simplifié. Il parcourt toutes
les lignes de 4 symboles à chaque pas de 5 minutes et compose leurs rendements
séquentiellement. Cela produit des chiffres trompeurs :

```text
GBT legacy backtest : +2656,29 %
GBT legacy buy&hold : -24,12 %
```

**Ces valeurs ne doivent pas être présentées comme la performance du modèle.**
Elles sont conservées dans la table de métriques pour l'historique, mais un
avertissement a été ajouté aux tags MLflow.

### 8.2. Backtest diagnostique égal-pondéré

Le script [spark_jobs/analyze_real_model.py](../spark_jobs/analyze_real_model.py)
recalcule un backtest long-only plus lisible :

- uniquement sur le test ;
- une position par symbole toutes les 5 minutes (minutes multiples de 5) ;
- on n'investit que dans les symboles prédits `1` ;
- pondération égale entre les symboles sélectionnés à chaque période ;
- coût de **1 bp** retiré par trade ;
- si aucun signal : cash ;
- les rendements sont composés dans le temps, période par période.

Résultats GBT :

| Élément | Valeur |
|---|---:|
| Périodes de rebalancement | 2 592 |
| Signaux / trades | 4 919 |
| Taux de trades gagnants | 70,52 % |
| Rendement stratégie | **+150,50 %** |
| Buy & hold égal-pondéré | **-6,63 %** |
| Sharpe (non annualisé) | 15,61 |
| Max drawdown | -0,70 % |

Random Forest : rendement **+147,16 %**, 5 070 signaux, hit rate 69,86 %, max
drawdown -0,69 %.

### 8.3. Pourquoi ces résultats restent à prendre avec des pincettes

Les chiffres de backtest sont **très optimistes** et ne constituent pas une
preuve de rentabilité :

- test court : seulement ~9 jours ;
- labels à horizon 5 min **chevauchants** entre lignes voisines ; les 51 832
  lignes de test ne sont pas 51 832 observations indépendantes ;
- un seul découpage temporel, pas de walk-forward sur plusieurs périodes ;
- pas de slippage, latence, carnet d'ordres, profondeur, frais de financement ;
- coût simplifié à 1 bp ;
- le modèle n'utilise pas le depth (pas ingéré) ;
- période de test unique, qui peut contenir un régime de marché particulier ;
- l'accuracy très élevée pour une direction à 5 min doit être vérifiée sur
  d'autres périodes et par une validation externe.

Le backtest corrigé est donc un **diagnostic**, pas une stratégie de production.

---

## 9. MLflow

Le modèle GBT retenu a été enregistré dans MLflow :

```text
Expérience MLflow   : binance_direction_real
Run MLflow          : 2de1692de76745ba80706e69218d32b7
Modèle enregistré   : binance_direction_gbt_real
Version             : 1
Statut              : READY
Chemin modèle S3A   : s3a://lakehouse/models/gbt_real_v1
```

Commande utilisée :

```powershell
docker run --rm --network projet-bigdata-binance_bigdata-net `
  -e MINIO_ROOT_USER=minioadmin -e MINIO_ROOT_PASSWORD=minioadmin123 `
  -e MINIO_ENDPOINT=http://minio:9000 `
  -v "${PWD}\spark_jobs:/opt/spark_jobs:ro" `
  -v projet-bigdata-binance_mlflow-data:/mlflow `
  lakehouse-spark:3.5.1 /opt/spark/bin/spark-submit --master local[2] `
  --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension `
  --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog `
  /opt/spark_jobs/log_mlflow.py `
  --tracking-uri http://mlflow:5000 `
  --experiment binance_direction_real `
  --metrics-table s3a://lakehouse/gold/ml_runs_real `
  --run-id gbt_real_v1_20261227T201759Z `
  --model-path s3a://lakehouse/models/gbt_real_v1 `
  --model-version gbt_real_v1 `
  --registered-model binance_direction_gbt_real
```

Les métriques corrigées `ew_*` (equal-weight) ont été ajoutées au run MLflow.
L'ancien backtest reste visible dans les colonnes `backtest_*` : se référer au
tag `backtest_note` du run. Le rapport Markdown et les deux JSON de métriques
sont aussi attachés comme artefacts du run.

Interface : **http://localhost:5000**

---

## 10. Inférence batch

Deux tables de prédictions ont été produites :

- `s3a://lakehouse/gold/ml_predictions_real_gbt` : 345 544 lignes ;
- `s3a://lakehouse/gold/ml_predictions_real_rf` : 345 544 lignes.

Exemple pour le modèle retenu :

```powershell
docker run --rm --network projet-bigdata-binance_bigdata-net `
  -e MINIO_ROOT_USER=minioadmin -e MINIO_ROOT_PASSWORD=minioadmin123 `
  -e MINIO_ENDPOINT=http://minio:9000 `
  -v "${PWD}\spark_jobs:/opt/spark_jobs:ro" `
  lakehouse-spark:3.5.1 /opt/spark/bin/spark-submit --master local[4] `
  --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension `
  --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog `
  /opt/spark_jobs/batch_inference.py `
  --features-path s3a://lakehouse/gold/ml_features_real_1m `
  --model-path s3a://lakehouse/models/gbt_real_v1 `
  --model-version gbt_real_v1 `
  --output-path s3a://lakehouse/gold/ml_predictions_real_gbt
```

Les prédictions sont **batch**. Il n'y a pas encore de scoring en ligne.

---

## 11. Reproduction complète

```powershell
# 1. Télécharger 60 jours de klines réelles
python scripts\fetch_binance_klines.py --days 60 --output data\binance_klines_1m.parquet

# 2. Construire le Gold réel
docker run --rm --network projet-bigdata-binance_bigdata-net `
  -e MINIO_ROOT_USER=minioadmin -e MINIO_ROOT_PASSWORD=minioadmin123 `
  -e MINIO_ENDPOINT=http://minio:9000 `
  -v "${PWD}\spark_jobs:/opt/spark_jobs:ro" -v "${PWD}\data:/opt/data:ro" `
  lakehouse-spark:3.5.1 /opt/spark/bin/spark-submit --master local[4] `
  --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension `
  --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog `
  /opt/spark_jobs/klines_to_gold_metrics.py `
  --input-path /opt/data/binance_klines_1m.parquet

# 3. Construire les features
docker run --rm --network projet-bigdata-binance_bigdata-net `
  -e MINIO_ROOT_USER=minioadmin -e MINIO_ROOT_PASSWORD=minioadmin123 `
  -e MINIO_ENDPOINT=http://minio:9000 `
  -v "${PWD}\spark_jobs:/opt/spark_jobs:ro" `
  lakehouse-spark:3.5.1 /opt/spark/bin/spark-submit --master local[4] `
  --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension `
  --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog `
  /opt/spark_jobs/build_features.py `
  --input-path s3a://lakehouse/gold/real_market_metrics_1m `
  --output-path s3a://lakehouse/gold/ml_features_real_1m --horizon 5
```

Puis entraîner GBT (remplacer `gbt` par `rf` pour le challenger) :

```powershell
docker run --rm --network projet-bigdata-binance_bigdata-net `
  -e MINIO_ROOT_USER=minioadmin -e MINIO_ROOT_PASSWORD=minioadmin123 `
  -e MINIO_ENDPOINT=http://minio:9000 `
  -v "${PWD}\spark_jobs:/opt/spark_jobs:ro" `
  lakehouse-spark:3.5.1 /opt/spark/bin/spark-submit --master local[4] `
  --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension `
  --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog `
  /opt/spark_jobs/train_ml_model.py `
  --features-path s3a://lakehouse/gold/ml_features_real_1m `
  --model-type gbt --model-version gbt_real_v1 `
  --model-path s3a://lakehouse/models/gbt_real_v1 `
  --metrics-path s3a://lakehouse/gold/ml_runs_real `
  --cost-bps 1.0
```

Analyse détaillée :

```powershell
docker run --rm --user 0:0 --network projet-bigdata-binance_bigdata-net `
  -e MINIO_ROOT_USER=minioadmin -e MINIO_ROOT_PASSWORD=minioadmin123 `
  -e MINIO_ENDPOINT=http://minio:9000 `
  -v "${PWD}\spark_jobs:/opt/spark_jobs:ro" -v "${PWD}\data:/opt/data" `
  lakehouse-spark:3.5.1 /opt/spark/bin/spark-submit --master local[4] `
  --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension `
  --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog `
  /opt/spark_jobs/analyze_real_model.py `
  --features-path s3a://lakehouse/gold/ml_features_real_1m `
  --predictions-path s3a://lakehouse/gold/ml_predictions_real_gbt `
  --model-path s3a://lakehouse/models/gbt_real_v1 `
  --output-json /opt/data/real_model_analysis_gbt.json
```

---

## 12. Fichiers et tables produits

### Code

- [scripts/fetch_binance_klines.py](../scripts/fetch_binance_klines.py) — collecte API Binance.
- [spark_jobs/klines_to_gold_metrics.py](../spark_jobs/klines_to_gold_metrics.py) — klines → Gold.
- [spark_jobs/build_features.py](../spark_jobs/build_features.py) — features (avec EMA pandas).
- [spark_jobs/train_ml_model.py](../spark_jobs/train_ml_model.py) — entraînement / évaluation.
- [spark_jobs/batch_inference.py](../spark_jobs/batch_inference.py) — inférence batch.
- [spark_jobs/analyze_real_model.py](../spark_jobs/analyze_real_model.py) — analyse détaillée.
- [spark_jobs/log_mlflow.py](../spark_jobs/log_mlflow.py) — MLflow avec `--run-id`.

### Données MinIO

```text
s3a://lakehouse/real/klines_1m                  # klines brutes réelles
s3a://lakehouse/gold/real_market_metrics_1m     # Gold compatible M2
s3a://lakehouse/gold/ml_features_real_1m        # features + labels
s3a://lakehouse/gold/ml_runs_real               # métriques des 2 modèles
s3a://lakehouse/models/gbt_real_v1              # modèle GBT sélectionné
s3a://lakehouse/models/rf_real_v1               # challenger RF
s3a://lakehouse/gold/ml_predictions_real_gbt    # prédictions GBT
s3a://lakehouse/gold/ml_predictions_real_rf     # prédictions RF
```

### Preuves JSON

- [real_model_metrics_gbt.json](real_model_metrics_gbt.json) : matrice de confusion,
  importances, backtest égal-pondéré GBT ;
- [real_model_metrics_rf.json](real_model_metrics_rf.json) : idem Random Forest.

---

## 13. Limites et prochaines étapes

1. **Valider sur plusieurs périodes** : le test couvre seulement ~9 jours ; il faut
   un walk-forward ou plusieurs fenêtres hors échantillon.
2. **Corriger le chevauchement des labels** : les cibles à 5 min se chevauchent ;
   envisager des échantillons non chevauchants ou une évaluation par blocs.
3. **Backtest plus réaliste** : slippage, latence, profondeur, frais, capital
   limité, contrainte de position et exécution.
4. **Ajouter le depth réel** via NiFi pour utiliser `order_book_imbalance` et
   `spread` ; ces features sont absentes dans ce run.
5. **Réentraîner avec les trades NiFi** une fois un historique suffisant collecté,
   pour comparer les deux sources (trades vs klines).
6. **Étendre la gouvernance** : ajouter les nouvelles tables `real/*` et
   `*_real_*` au catalogue et aux règles qualité.
7. **Ne pas utiliser les métriques legacy `backtest_*`** pour une conclusion ;
   utiliser les métriques `ew_*` et surtout les métriques de classification.
8. **Ne pas conclure à une rentabilité** à partir de ce run : les résultats sont
   très prometteurs mais doivent être reproduits sur d'autres périodes.

---

## 14. Conclusion

Un modèle a bien été entraîné sur des **données Binance réelles** (60 jours,
4 paires, 345 600 klines 1 minute), avec un pipeline reproductible et sans
mélange temporel :

```text
API Binance → parquet → Delta real/klines_1m → Gold réel
→ features + label t+5 → split 70/15/15
→ GBT / RF → évaluation → MLflow → prédictions batch
```

Modèle retenu : **GBT `gbt_real_v1`**, enregistré dans MLflow sous
`binance_direction_gbt_real` version 1.

```text
Accuracy test   : 70,92 %
ROC AUC test    : 0,7879
F1 test         : 0,6973
Précision test  : 68,99 %
Rappel test     : 70,48 %
Baseline        : 52,48 %
```

Les résultats mock précédents restent des résultats mock. Ce rapport constitue la
première expérimentation réelle, avec des résultats à valider hors échantillon
avant toute utilisation sérieuse.
