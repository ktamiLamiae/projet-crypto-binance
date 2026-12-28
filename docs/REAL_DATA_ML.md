# Entraîner et évaluer le modèle sur des données réelles

> **Run réel corrigé du 28/12/2026 :** 180 jours de klines Binance
> (1 036 800 lignes), validation walk-forward, GBT `gbt_real_v2` avec
> accuracy test **51,73 %** et ROC AUC **0,5237**. Le modèle précédent
> (70,92 % / 0,7879) était invalide à cause d'un label qui pointait vers
> `t-5` au lieu de `t+5`. Voir le rapport complet :
> [REAL_MODEL_TRAINING_REPORT.md](REAL_MODEL_TRAINING_REPORT.md). Le présent
> document reste le runbook pour un historique NiFi `@trade` ; le run réel
> corrigé décrit dans le rapport utilise les klines officielles Binance.

**État actuel : pas encore assez de données réelles.**

Le dernier test NiFi a collecté **35 814 trades réels** sur environ 8 minutes,
soit seulement **28 lignes Gold 1 min**. C'est suffisant pour valider l'ingestion,
mais pas pour entraîner ou évaluer un modèle de façon crédible.

Les anciens scores mock (GBT : accuracy 68,10 %, AUC 0,7420) sont également
**invalides** : ils ont été calculés avec le même bug de label inversé et ne
doivent plus être présentés comme performance du modèle.

---

## 1. Ce qu'il faut avant de réentraîner

1. Une historical réelle suffisante de trades ou de bougies 1 minute.
2. Des données continues par symbole : le label est calculé à partir de la
   fenêtre future `t + 5 min`.
3. Les tables Silver réelles disponibles dans :

```text
s3a://lakehouse/silver/trades
```

Le plus simple est de laisser le flux NiFi et les consommateurs Bronze/Silver
tourner plusieurs jours. Il faudra ensuite recalculer les Gold réels.

Combien de données ?

- 4 paires × 1 440 bougies par jour = **5 760 bougies 1 min par jour** ;
- 7 jours ≈ 40 000 bougies avant perte des 5 dernières par symbole ;
- 30 jours ≈ 172 800 bougies.

Pour une première analyse : **7 à 14 jours minimum**. Pour un rapport sérieux :
**30 jours ou plus**, avec idéalement plusieurs régimes de marché.

> Le stream NiFi actuel est `@trade` : laisser tourner 30 jours produit beaucoup
> de trades bruts (plusieurs millions). Pour un backfill historique plus léger,
> il faudra ajouter une ingestion de klines (non implémentée aujourd'hui).

---

## 2. Collecter les données réelles

Démarrer le flux et les consommateurs :

```powershell
docker compose --profile core up -d nifi
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\scripts\nifi_flow.ps1 -Action start
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\scripts\realtime_consumers.ps1 -Action start
```

Surveiller de temps en temps :

```powershell
docker exec projet-bigdata-binance-kafka-1 /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic binance.trades.raw
```

Quand la période collectée est suffisante, arrêter le flux puis les
consommateurs (laisser 45 secondes pour que Bronze/Silver rattrapent) :

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\scripts\nifi_flow.ps1 -Action stop
Start-Sleep -Seconds 45
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\scripts\realtime_consumers.ps1 -Action stop
```

---

## 3. Recalculer les Gold réels

Les Gold NiFi sont séparés des Gold mocks :

```text
gold/nifi_market_metrics_1m
gold/nifi_market_metrics_5m
gold/nifi_market_metrics_1h
```

Recalculer les trois tables :

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\scripts\run_gold.ps1 `
  -Mode reprocess `
  -InputPath s3a://lakehouse/silver/trades `
  -NoDepth `
  -Output1m s3a://lakehouse/gold/nifi_market_metrics_1m `
  -Output5m s3a://lakehouse/gold/nifi_market_metrics_5m `
  -Output1h s3a://lakehouse/gold/nifi_market_metrics_1h
```

`-NoDepth` est nécessaire tant que le depth réel n'est pas ingéré. Les colonnes
`order_book_imbalance`, `spread` et `mid_price` seront nulles.

Vérifier le nombre de lignes :

```powershell
docker exec -e HOME=/tmp projet-bigdata-binance-spark-thrift-1 `
  /opt/spark/bin/beeline `
  -u "jdbc:hive2://localhost:10000/default" -n spark --silent=true `
  -e 'SELECT COUNT(*) AS n FROM delta.`s3a://lakehouse/gold/nifi_market_metrics_1m`;'
```

---

## 4. Entraîner et inférer sur les données réelles

Le wrapper `run_ml_pipeline.ps1` accepte maintenant des chemins dédiés, pour ne
pas écraser les tables et modèles mocks :

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\scripts\run_ml_pipeline.ps1 `
  -ModelType gbt `
  -ModelVersion gbt_nifi_v1 `
  -InputGoldPath s3a://lakehouse/gold/nifi_market_metrics_1m `
  -FeaturesPath s3a://lakehouse/gold/ml_features_nifi_1m `
  -MetricsPath s3a://lakehouse/gold/ml_runs_nifi `
  -ModelPath s3a://lakehouse/models/gbt_nifi_v1 `
  -PredictionsPath s3a://lakehouse/gold/ml_predictions_nifi
```

Pour Random Forest :

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\scripts\run_ml_pipeline.ps1 `
  -ModelType rf -ModelVersion rf_nifi_v1 `
  -InputGoldPath s3a://lakehouse/gold/nifi_market_metrics_1m `
  -FeaturesPath s3a://lakehouse/gold/ml_features_nifi_1m `
  -MetricsPath s3a://lakehouse/gold/ml_runs_nifi `
  -ModelPath s3a://lakehouse/models/rf_nifi_v1 `
  -PredictionsPath s3a://lakehouse/gold/ml_predictions_nifi
```

Le pipeline fait :

```text
Gold réel 1 min
  → features + label t+5
  → split chronologique 70 / 15 / 15
  → GBT ou Random Forest
  → AUC / F1 / accuracy / précision / rappel
  → backtest long-only
  → prédictions batch dans ml_predictions_nifi
```

> Ne pas passer `-UseRbac` avec ces nouveaux chemins : la politique `mlops`
> autorise seulement les préfixes définis pour les tables mocks. Utiliser le
> compte root ou étendre explicitement la politique RBAC.

---

## 5. Lire les métriques réelles

```powershell
docker exec -e HOME=/tmp projet-bigdata-binance-spark-thrift-1 `
  /opt/spark/bin/beeline `
  -u "jdbc:hive2://localhost:10000/default" -n spark --silent=true `
  -e 'SELECT run_id, model_type, ROUND(accuracy_test,4) AS accuracy, ROUND(auc_test,4) AS auc, ROUND(f1_test,4) AS f1, ROUND(backtest_strategy_return,6) AS backtest, backtest_trades FROM delta.`s3a://lakehouse/gold/ml_runs_nifi` ORDER BY run_timestamp DESC LIMIT 5;'
```

Ce que tu dois regarder :

- `accuracy_test` : part de prédictions correctes sur le **test chronologique** ;
- `auc_test` : capacité de classement, plus robuste qu'accuracy si les classes
  sont déséquilibrées ;
- `f1_test` : compromis précision/rappel pour la classe « hausse » ;
- `backtest_strategy_return` : performance après coûts, à comparer au buy & hold
  (`backtest_buy_hold_return`) ;
- `backtest_trades` : nombre de trades ; un backtest avec 2 trades n'est pas
  significatif.

Le backtest actuel est volontairement simple : long-only, coût 1 bp, positions
non chevauchantes. Ce n'est pas une stratégie de production.

---

## 6. Optionnel : enregistrer le modèle réel dans MLflow

Le script `log_mlflow.py` accepte les chemins en arguments :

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
  --experiment binance_direction_nifi `
  --metrics-table s3a://lakehouse/gold/ml_runs_nifi `
  --model-path s3a://lakehouse/models/gbt_nifi_v1 `
  --model-version gbt_nifi_v1 `
  --registered-model binance_direction_gbt_nifi
```

---

## 7. Ce qu'il ne faut pas faire

- Ne pas lancer le DAG Airflow `binance_pipeline` avec `USE_MOCKS=0` en croyant
  entraîner le modèle réel : le DAG est encore câblé pour les mocks et exécute
  `bronze_to_silver` comme une tâche batch, alors que c'est un job streaming.
- Ne pas entraîner sur les 8 minutes actuelles : le split chronologique et les
  labels t+5 n'auront pas assez de lignes, et les scores ne seront pas
  interprétables.
- Ne pas utiliser les anciens scores de 68,10 % (mock) ou 70,92 % (réel v1) :
  ils provenaient du bug de label inversé. Le run réel corrigé est décrit dans
  [REAL_MODEL_TRAINING_REPORT.md](REAL_MODEL_TRAINING_REPORT.md).
- Ne pas oublier que les Gold réels sont sans depth pour l'instant.

---

## 8. Résumé

```text
1. Laisser NiFi + Bronze + Silver collecter ≥ 7–14 jours de trades réels
2. Arrêter proprement le flux et les consommateurs
3. Recalculer nifi_market_metrics_1m/5m/1h avec --no-depth
4. Lancer run_ml_pipeline.ps1 avec les chemins *_nifi_*
5. Lire accuracy_test, auc_test, f1_test et le backtest
```

Tant que ces étapes ne sont pas faites, **les anciens scores mock/réels doivent
être considérés comme invalides**. Le seul résultat corrigé concret est le run
walk-forward sur klines décrit dans le rapport.
