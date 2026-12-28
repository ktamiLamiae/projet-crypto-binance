# Guide de démarrage et de test complet — machine locale

Ce guide permet de tester toi-même toute la plateforme sur cette machine, dans l'ordre :

```text
Docker → MinIO/Kafka/Spark → mocks → Gold → Thrift → ML → Gouvernance
→ Airflow → MLflow → Superset → Grafana/Prometheus
```

Toutes les commandes sont à exécuter dans **PowerShell**, depuis la racine du projet.

---

## 0. Vérifier que Docker Desktop est démarré

Sur cette machine, Docker Desktop n'est pas toujours lancé au démarrage.

```powershell
docker info --format "{{.ServerVersion}} {{.OSType}}"
```

Attendu : une version et `linux`.

Si la commande échoue :

1. ouvrir **Docker Desktop** ;
2. attendre que le moteur soit vert ;
3. relancer la commande.

---

## 1. Vérifier la branche et l'état du dépôt

```powershell
git branch --show-current
git status -sb
git log -3 --oneline
```

Attendu :

```text
integration/m1-m2-m3
```

Derniers commits attendus :

```text
a2e475e feat(mlops): add MLflow registry task, Superset bootstrap, Grafana monitoring and RBAC-driven runs
135ccec fix(airflow): limit Thrift cores and validate end-to-end DAGs
5d93aef feat(governance): add metadata catalog, lineage, quality checks, RBAC and GDPR PIA
```

---

## 2. Démarrer les services

### 2.1. Socle données

```powershell
docker compose --profile core up -d minio kafka spark-master spark-worker spark-thrift nifi
```

### 2.2. MLOps

```powershell
docker compose --profile mlops up -d mlflow airflow
```

### 2.3. Monitoring et BI

```powershell
docker compose --profile viz up -d prometheus cadvisor kafka-exporter grafana superset
```

> NiFi est inclus et son flux a été validé le 22/12/2026. Son image est lourde (~3 Go) : le premier démarrage peut prendre plusieurs minutes. Voir [docs/NIFI.md](docs/NIFI.md).

### 2.4. Vérifier les conteneurs

```powershell
docker compose --profile core --profile mlops --profile viz ps
```

Services attendus :

```text
minio, kafka, spark-master, spark-worker, spark-thrift, nifi,
mlflow, airflow,
grafana, prometheus, cadvisor, kafka-exporter, superset
```

Attendre 30 à 60 secondes après le démarrage. Superset peut rester quelques secondes en `health: starting`.

---

## 3. Vérifier les interfaces

| Service | URL | Identifiants locaux |
|---|---|---|
| MinIO | http://localhost:9001 | `minioadmin / minioadmin123` |
| Spark UI | http://localhost:8081 | — |
| Spark Thrift | `localhost:10000` | — |
| NiFi | https://localhost:8443/nifi | `admin / adminadminadmin` |
| Airflow | http://localhost:8080 | voir logs / fichier de mot de passe |
| MLflow | http://localhost:5000 | — |
| Superset | http://localhost:8088 | `admin / admin` |
| Grafana | http://localhost:3000 | `admin / admin` |
| Prometheus | http://localhost:9090 | — |

Vérification rapide :

```powershell
curl.exe -s -o NUL -w "minio=%{http_code}`n" http://localhost:9001/
curl.exe -s -o NUL -w "mlflow=%{http_code}`n" http://localhost:5000/
curl.exe -s -o NUL -w "superset=%{http_code}`n" http://localhost:8088/login
curl.exe -s -o NUL -w "grafana=%{http_code}`n" http://localhost:3000/login
curl.exe -s -o NUL -w "prometheus=%{http_code}`n" http://localhost:9090/-/healthy
```

---

## 4. Test rapide du cœur M2

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\scripts\demo_m2.ps1
```

Attendu :

```text
Gold 1 min : 1656
Gold 5 min : 333
Gold 1 h   : 28
Prédictions : 1600
```

Le script interroge Spark Thrift et affiche :

- le nombre de lignes Gold ;
- un extrait Gold 5 min ;
- les runs ML ;
- les prédictions.

---

## 5. Tester Gold toi-même

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\scripts\run_gold.ps1 `
  -Mode reprocess `
  -InputPath s3a://lakehouse/mock/silver/trades `
  -DepthPath s3a://lakehouse/mock/silver/depth
```

Attendu :

```text
market_metrics_1m -> ... (1,656 lignes)
market_metrics_5m -> ... (333 lignes)
market_metrics_1h -> ... (28 lignes)
```

Avec le compte RBAC `etl` (après avoir exécuté `setup_minio_rbac.ps1`) :

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\scripts\run_gold.ps1 `
  -Mode reprocess `
  -InputPath s3a://lakehouse/mock/silver/trades `
  -DepthPath s3a://lakehouse/mock/silver/depth `
  -UseRbac
```

---

## 6. Tester le Cube Spark SQL

```powershell
docker exec -e HOME=/tmp projet-bigdata-binance-spark-thrift-1 `
  /opt/spark/bin/beeline `
  -u "jdbc:hive2://localhost:10000/default" -n spark --silent=true `
  -e 'SELECT symbol, COUNT(*) AS n FROM delta.`s3a://lakehouse/gold/market_metrics_5m` GROUP BY symbol ORDER BY symbol;'
```

Attendu :

```text
BNBUSDT  83
BTCUSDT  84
ETHUSDT  84
SOLUSDT  82
```

Autres requêtes utiles :

```sql
SELECT COUNT(*) FROM delta.`s3a://lakehouse/gold/market_metrics_1m`;

SELECT COUNT(*), COUNT(order_book_imbalance)
FROM delta.`s3a://lakehouse/gold/market_metrics_5m`;
```

---

## 7. Tester le pipeline Machine Learning

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\scripts\run_ml_pipeline.ps1 `
  -ModelType gbt -ModelVersion gbt_v1
```

Ce script exécute :

1. `build_features.py` ;
2. `train_ml_model.py` ;
3. `batch_inference.py`.

Attendu approximatif :

```text
gold.ml_features_1m : 1 656 lignes (1 636 avec label)
gold.ml_runs        : une ligne de métriques
gold.ml_predictions : 1 600 lignes
```

Avec le compte RBAC `mlops` :

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\scripts\run_ml_pipeline.ps1 `
  -ModelType gbt -ModelVersion gbt_v1 -UseRbac
```

Pour tester Random Forest :

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\scripts\run_ml_pipeline.ps1 `
  -ModelType rf -ModelVersion rf_v1
```

---

## 8. Tester la gouvernance

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\scripts\setup_minio_rbac.ps1
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\scripts\run_governance.ps1
```

Attendu :

```text
24 PASS
 2 SKIPPED
 0 FAIL
catalogue : 15 datasets
lignage   : 37 edges
```

Les 2 contrôles `SKIPPED` sont les règles Bronze/Silver réelles optionnelles.

Vérifier le RBAC avec `analyst` :

```powershell
docker run --rm --network projet-bigdata-binance_bigdata-net `
  --entrypoint /bin/sh bitnamilegacy/minio:latest -c `
  "export MC_CONFIG_DIR=/tmp/.mc; mc alias set analyst http://minio:9000 analyst analyst-local-2026 >/dev/null 2>&1; mc ls analyst/lakehouse/gold"
```

Attendu : le dossier `gold/` est listé.

Tester qu'il ne peut pas écrire :

```powershell
docker run --rm --network projet-bigdata-binance_bigdata-net `
  --entrypoint /bin/sh bitnamilegacy/minio:latest -c `
  "export MC_CONFIG_DIR=/tmp/.mc; mc alias set analyst http://minio:9000 analyst analyst-local-2026 >/dev/null 2>&1; echo x >/tmp/x; mc cp /tmp/x analyst/lakehouse/gold/x"
```

Attendu : `Insufficient permissions`.

Tester la rétention (une table) :

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\scripts\run_retention.ps1 `
  -Only gold.market_metrics_5m
```

---

## 9. Tester Airflow de bout en bout

### DAG gouvernance

```powershell
docker exec projet-bigdata-binance-airflow-1 bash -lc `
  "airflow dags test binance_governance 2026-12-22T02:00:00+00:00 2>&1 | tail -15"
```

Attendu : `state=success`.

### DAG pipeline M2 complet

```powershell
docker exec projet-bigdata-binance-airflow-1 bash -lc `
  "airflow dags test binance_pipeline 2026-12-22T03:00:00+00:00 2>&1 | tail -20"
```

Ce DAG exécute :

```text
skip_bronze → build_gold_metrics → build_features → train_ml_model → log_mlflow → batch_inference
```

Attendu : `state=success`.

> Ces tests prennent plusieurs minutes. Ils ajoutent une nouvelle version du modèle dans MLflow.

---

## 10. Tester MLflow

Ouvrir : **http://localhost:5000**

Vérifier le Model Registry :

```powershell
$m = Invoke-RestMethod 'http://localhost:5000/api/2.0/mlflow/registered-models/get?name=binance_direction_gbt'
$m.registered_model.latest_versions | Select-Object name, version, status
```

Attendu : un modèle `binance_direction_gbt` avec une version et `READY`.

Après le dernier DAG testé, la dernière version attendue est supérieure ou égale à 3.

---

## 11. Tester Superset

1. ouvrir **http://localhost:8088** ;
2. se connecter avec `admin / admin` ;
3. ouvrir le dashboard :

**http://localhost:8088/superset/dashboard/1/**

Le dashboard contient le chart `Gold 5 min - extrait`.

Tester SQL Lab :

- base : **Spark Thrift** ;
- requête :

```sql
SELECT symbol, window_start, close_price, vwap, buy_sell_ratio,
       volatility_5m, order_book_imbalance, trade_count
FROM delta.`s3a://lakehouse/gold/market_metrics_5m`
ORDER BY window_start DESC
LIMIT 20;
```

---

## 12. Tester Prometheus et Grafana

Prometheus : **http://localhost:9090**

```powershell
$r = Invoke-RestMethod 'http://localhost:9090/api/v1/targets'
$r.data.activeTargets | Select-Object job, health | Format-Table
```

Attendu : 3 cibles `up`.

Grafana : **http://localhost:3000** (`admin / admin`)

Dashboard provisionné :

**http://localhost:3000/d/binance-platform**

Attendu : panneaux brokers, partitions, lag, CPU, mémoire, réseau.

---

## 13. Vérifier MinIO

Console : **http://localhost:9001** (`minioadmin / minioadmin123`)

Parcourir :

```text
lakehouse
├── mock/silver/trades
├── mock/silver/depth
├── bronze/trades                 (si test réel)
├── silver/trades                 (si test réel)
└── gold
    ├── market_metrics_1m
    ├── market_metrics_5m
    ├── market_metrics_1h
    ├── ml_features_1m
    ├── ml_runs
    └── ml_predictions
```

---

## 14. Tester NiFi réel : WebSocket Binance → Kafka → Bronze → Silver → Gold

Le flux NiFi est déjà importé dans le volume Docker sous le groupe `Binance_Ingestion`. Ses processeurs sont volontairement arrêtés pour ne pas remplir le disque.

### 14.1. Démarrer NiFi et le flux

```powershell
docker compose --profile core up -d nifi
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\scripts\nifi_flow.ps1 -Action start
```

Interface : **https://localhost:8443/nifi** (`admin / adminadminadmin`).

### 14.2. Démarrer les consommateurs Bronze et Silver

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\scripts\realtime_consumers.ps1 -Action start
```

Attendre 1 à 2 minutes.

### 14.3. Vérifier Kafka

```powershell
docker exec projet-bigdata-binance-kafka-1 /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic binance.trades.raw
docker exec projet-bigdata-binance-kafka-1 timeout 10 /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic binance.trades.raw --max-messages 2
```

Tu dois voir des messages réels `{"stream":"...@trade","data":{...}}`.

### 14.4. Vérifier Bronze, Silver et les 4 symboles

```powershell
docker exec -e HOME=/tmp projet-bigdata-binance-spark-thrift-1 /opt/spark/bin/beeline `
  -u "jdbc:hive2://localhost:10000/default" -n spark --silent=true `
  -e 'SELECT (SELECT COUNT(*) FROM delta.`s3a://lakehouse/bronze/trades`) AS bronze, (SELECT COUNT(*) FROM delta.`s3a://lakehouse/silver/trades`) AS silver;'

docker exec -e HOME=/tmp projet-bigdata-binance-spark-thrift-1 /opt/spark/bin/beeline `
  -u "jdbc:hive2://localhost:10000/default" -n spark --silent=true `
  -e 'SELECT symbol, COUNT(*) AS n FROM delta.`s3a://lakehouse/silver/trades` GROUP BY symbol ORDER BY symbol;'
```

Attendu : compteurs Bronze et Silver égaux, 4 symboles (`BNBUSDT`, `BTCUSDT`, `ETHUSDT`, `SOLUSDT`).

### 14.5. Arrêter proprement

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\scripts\nifi_flow.ps1 -Action stop
Start-Sleep -Seconds 45
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\scripts\realtime_consumers.ps1 -Action stop
```

Le test de validation du 22/12/2026 a produit **35 814 trades réels** : topic Kafka à l'offset 35 814, Bronze = Silver = 35 814, Gold NiFi dédié 28 lignes en 1 min / 12 en 5 min / 4 en 1 h. Détails : [docs/NIFI.md](docs/NIFI.md).

> Ces 8 minutes de données réelles ne suffisent pas pour entraîner le modèle. Pour collecter un historique réel, recalculer les Gold réels et lancer l'entraînement sur les tables `*_nifi_*`, voir [docs/REAL_DATA_ML.md](docs/REAL_DATA_ML.md).

---

## 15. Test avancé M1 : injection manuelle Kafka → Bronze → Silver

Ce test utilise un seul trade, puis nettoie les données. Il prouve que M1 fonctionne réellement avec Kafka.

### 15.1. Produire un trade

```powershell
$payload = '{"e":"trade","E":1735689600123,"s":"BTCUSDT","t":999000001,"p":"96000.12000000","q":"0.01500000","T":1735689600110,"m":false}'
$payload | docker exec -i projet-bigdata-binance-kafka-1 /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic binance.trades.raw
```

### 15.2. Lancer Bronze puis Silver

```powershell
docker rm -f m1-bronze-test m1-silver-test 2>$null | Out-Null

docker run -d --name m1-bronze-test --network projet-bigdata-binance_bigdata-net `
  -e MINIO_ROOT_USER=minioadmin -e MINIO_ROOT_PASSWORD=minioadmin123 `
  -e MINIO_ENDPOINT=http://minio:9000 -e KAFKA_BOOTSTRAP=kafka:9092 `
  -v "${PWD}/spark_jobs:/opt/spark_jobs:ro" lakehouse-spark:3.5.1 `
  /opt/spark/bin/spark-submit --master local[2] `
  --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension `
  --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog `
  /opt/spark_jobs/bronze_ingest.py | Out-Null

Start-Sleep -Seconds 35

docker run -d --name m1-silver-test --network projet-bigdata-binance_bigdata-net `
  -e MINIO_ROOT_USER=minioadmin -e MINIO_ROOT_PASSWORD=minioadmin123 `
  -e MINIO_ENDPOINT=http://minio:9000 `
  -v "${PWD}/spark_jobs:/opt/spark_jobs:ro" lakehouse-spark:3.5.1 `
  /opt/spark/bin/spark-submit --master local[2] `
  --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension `
  --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog `
  /opt/spark_jobs/bronze_to_silver.py | Out-Null

Start-Sleep -Seconds 40
docker logs m1-bronze-test --tail 10
docker logs m1-silver-test --tail 15
```

Attendu dans les logs Silver :

```text
Bronze -> Silver démarré (GX=non installé, règles Spark seules)
published to Silver
```

Vérifier la ligne :

```powershell
docker exec -e HOME=/tmp projet-bigdata-binance-spark-thrift-1 /opt/spark/bin/beeline `
  -u "jdbc:hive2://localhost:10000/default" -n spark --silent=true `
  -e 'SELECT trade_id, symbol, price, quantity, event_time FROM delta.`s3a://lakehouse/silver/trades` LIMIT 3;'
```

### 15.3. Nettoyer le test

```powershell
docker stop m1-bronze-test m1-silver-test | Out-Null
docker rm m1-bronze-test m1-silver-test | Out-Null

docker run --rm --network projet-bigdata-binance_bigdata-net `
  -e "MC_HOST_local=http://minioadmin:minioadmin123@minio:9000" `
  --entrypoint /opt/bitnami/minio-client/bin/mc bitnamilegacy/minio:latest `
  rm --recursive --force local/lakehouse/bronze local/lakehouse/silver local/lakehouse/quarantine local/lakehouse/_checkpoints | Out-Null

docker exec projet-bigdata-binance-kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic binance.trades.raw
Start-Sleep -Seconds 5
docker exec projet-bigdata-binance-kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic binance.trades.raw --partitions 1 --replication-factor 1
```

> Ne pas lancer ce test si tu veux conserver les tables Bronze/Silver réelles.

---

## 16. Arrêter les services

```powershell
docker compose --profile core --profile mlops --profile viz down
```

Les volumes restent : les données et dashboards seront toujours là au prochain démarrage.

---

## 17. Réinitialisation complète (optionnel, destructif)

À ne faire que si tu veux repartir de zéro :

```powershell
docker compose --profile core --profile mlops --profile viz down -v
```

Cela supprime notamment :

- les données MinIO (mocks, Gold, ML, gouvernance) ;
- la base Superset et le dashboard ;
- la base MLflow et le Model Registry ;
- les volumes Grafana/Airflow.

Après un reset, il faut refaire :

- `step1_mock_to_minio.ps1` ;
- `run_gold.ps1` ;
- `run_ml_pipeline.ps1` ;
- `setup_minio_rbac.ps1` et `run_governance.ps1` ;
- initialisation Superset ;
- chown du volume MLflow et reconstruction éventuelle des images.
- réimport du flux NiFi `nifi/NiFi_Flow.json` et activation des deux services SSL/WebSocket.

---

## 18. Ordre de test recommandé

1. `docker info`
2. démarrer les trois profils
3. `scripts\demo_m2.ps1`
4. `scripts\run_gold.ps1 -Mode reprocess ...`
5. requête Beeline Thrift
6. `scripts\run_ml_pipeline.ps1`
7. `scripts\setup_minio_rbac.ps1` + `scripts\run_governance.ps1`
8. test RBAC analyst
9. `airflow dags test binance_governance`
10. `airflow dags test binance_pipeline`
11. MLflow UI
12. Superset dashboard
13. Grafana dashboard
14. `scripts\nifi_flow.ps1` + `scripts\realtime_consumers.ps1` (NiFi réel)
15. MinIO console

---

## 19. Problèmes fréquents

| Problème | Cause | Solution |
|---|---|---|
| `failed to connect to docker API` | Docker Desktop arrêté | démarrer Docker Desktop |
| `lakehouse-spark:3.5.1` introuvable | image non construite | `docker build -t lakehouse-spark:3.5.1 -f docker\spark\Dockerfile .` |
| Superset `Connection refused` | conteneur encore en démarrage | attendre, vérifier `docker compose ps` |
| Superset page blanche / base absente | volume réinitialisé | relancer `superset db upgrade`, créer l'admin, `superset init` (voir `docs/SUPERSET.md`) |
| `Permission denied /mlflow` | volume MLflow recréé | chown du volume vers `50000:0`, puis redémarrer MLflow |
| DAG bloqué | Thrift monopolise les cœurs | vérifier `spark.cores.max=2` dans le compose, recréer `spark-thrift` |
| Thrift ne répond plus | master/worker recréés | `docker compose --profile core up -d --force-recreate spark-thrift` |
| `AccessDenied` sur `localhost:9000` | c'est l'API S3 | utiliser la console `localhost:9001` |
| `-UseRbac` échoue | politiques RBAC absentes | lancer `scripts\setup_minio_rbac.ps1` |
| `ModuleNotFoundError: mlflow` dans un job | ancienne image Spark | reconstruire `lakehouse-spark:3.5.1` |
| Les 2 dernières minutes manquent en streaming | watermark | comportement normal |

---

## 20. Documentation de référence

- [README.md](README.md)
- [INTEGRATION.md](INTEGRATION.md)
- [docs/GOVERNANCE.md](docs/GOVERNANCE.md)
- [docs/MLFLOW.md](docs/MLFLOW.md)
- [docs/NIFI.md](docs/NIFI.md)
- [docs/REAL_DATA_ML.md](docs/REAL_DATA_ML.md)
- [Rapport technique — modèle réel Binance v2 corrigé](docs/REAL_MODEL_TRAINING_REPORT.md)
- [docs/SUPERSET.md](docs/SUPERSET.md)
- [docs/MONITORING.md](docs/MONITORING.md)
- [docs/SECURITY.md](docs/SECURITY.md)
- [docs/PIA_RGPD.md](docs/PIA_RGPD.md)
- [docs/RETENTION_POLICY.md](docs/RETENTION_POLICY.md)
- [docs/DATA_LINEAGE.md](docs/DATA_LINEAGE.md)
- [docs/STEP2_GOLD.md](docs/STEP2_GOLD.md)
- [docs/STEP3_ML.md](docs/STEP3_ML.md)
