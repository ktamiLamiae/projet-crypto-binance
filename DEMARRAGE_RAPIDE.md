# Démarrage rapide — ce qui a été fait jusqu'ici

**Périmètre** : mock Silver → MinIO Delta → tables Gold 1 min / 5 min.  
**Temps** : ~10 min la première fois (téléchargements Docker/Maven), ~2 min ensuite.

---

## 1. Prérequis

- **Docker Desktop** installé et démarré, en mode conteneurs Linux.
- **Python 3.11+** avec `pandas`, `numpy`, `pyarrow`.
- Le projet ouvert dans :

```text
D:\EMSI-RelatedGeneralFiles-S9\Processus Décisionnel en Big Data\project Data
```

Vérification :

```powershell
docker info --format "{{.ServerVersion}} {{.OSType}}"
python -c "import pandas, numpy, pyarrow; print('Python OK')"
```

Résultat attendu : une version Docker et `linux`, puis `Python OK`.

> Kafka, NiFi, Airflow, MLflow, Superset et Grafana sont intégrés et validés ; pour le mock + Gold seul, ils ne sont pas nécessaires. Voir [docs/NIFI.md](docs/NIFI.md) pour l'ingestion réelle.

---

## 2. Créer le fichier `.env`

À la racine du projet :

```powershell
Copy-Item .env.example .env
```

Vérifier que `.env` contient :

```env
MINIO_ROOT_USER=minioadmin
MINIO_ROOT_PASSWORD=minioadmin123
MINIO_ENDPOINT=http://minio:9000
```

`.env` est ignoré par Git : ne pas le commiter.

---

## 3. Générer le mock Silver

```powershell
python mocks\generate_silver_mock.py
python mocks\generate_depth_mock.py
```

Résultat attendu :

```text
OK  mocks/silver_trades.parquet  (50,000 lignes, ~2372 Kio)
symboles  : BNBUSDT=12,500, BTCUSDT=12,500, ETHUSDT=12,500, SOLUSDT=12,500
```

Cela produit 50 000 trades au schéma :

```text
trade_id, symbol, price, quantity, quote_volume,
is_buyer_maker, event_time, ingestion_time
```

et 9 928 snapshots de carnet dans `mocks/silver_depth.parquet` :

```text
symbol, event_time, best_bid, best_ask, bid_volume, ask_volume, ingestion_time
```

---

## 4. Démarrer MinIO + Spark et uploader le mock en Delta

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\scripts\step1_mock_to_minio.ps1
```

Ce script :

1. démarre `minio`, `spark-master`, `spark-worker` ;
2. attend que MinIO soit prêt ;
3. crée le bucket `lakehouse` ;
4. construit l'image `lakehouse-spark:3.5.1` (Spark + Delta + S3A + numpy) si absente ;
5. écrit le mock trades en Delta dans :
   `s3a://lakehouse/mock/silver/trades` ;
6. écrit le mock depth dans `s3a://lakehouse/mock/silver/depth` ;
7. relit les tables pour vérifier.

Résultat attendu :

```text
Lignes lues   : 50,000
OK Delta écrit et relu : 50,000 lignes
...
OK Delta depth écrit et relu : 9,928 lignes
```

La première exécution peut prendre plusieurs minutes : téléchargement des images et
des jars (Delta, AWS SDK). Les fois suivantes sont beaucoup plus rapides.

---

## 5. Construire les tables Gold

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\scripts\run_gold.ps1 `
  -Mode reprocess `
  -InputPath s3a://lakehouse/mock/silver/trades `
  -DepthPath s3a://lakehouse/mock/silver/depth
```

Résultat attendu :

```text
[reprocess] 50,000 trades lus depuis s3a://lakehouse/mock/silver/trades
[reprocess] 9,928 snapshots de carnet lus depuis s3a://lakehouse/mock/silver/depth
[reprocess] market_metrics_1m -> ... (1,656 lignes, partitionné par symbol)
[reprocess] market_metrics_5m -> ... (333 lignes, partitionné par symbol)
[reprocess] market_metrics_1h -> ... (28 lignes, partitionné par symbol)
```

Les tables contiennent `order_book_imbalance`, `spread` et `mid_price`.

Tables créées :

```text
s3a://lakehouse/gold/market_metrics_1m
s3a://lakehouse/gold/market_metrics_5m
s3a://lakehouse/gold/market_metrics_1h
```

### 5b. Démarrer le Cube Spark Thrift

```powershell
docker compose --profile core up -d spark-thrift
```

Le serveur écoute sur `localhost:10000`. Test :

```powershell
docker exec projet-bigdata-binance-spark-thrift-1 /opt/spark/bin/beeline `
  -u "jdbc:hive2://localhost:10000/default" -n spark --silent=true `
  -e 'SELECT symbol, COUNT(*) FROM delta.`s3a://lakehouse/gold/market_metrics_5m` GROUP BY symbol ORDER BY symbol;'
```

### 5c. Features, MLlib et prédictions

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\scripts\run_ml_pipeline.ps1 `
  -ModelType gbt -ModelVersion gbt_v1
```

Résultat attendu :

```text
gold.ml_features_1m : 1 656 lignes (1 636 avec label)
gold.ml_runs        : métriques du run
gold.ml_predictions : 1 600 lignes
```

### 5d. Gouvernance (qualité, catalogue, lignage, RBAC)

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\scripts\run_governance.ps1
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\scripts\setup_minio_rbac.ps1
```

Résultats :

```text
governance.quality_results : 24 PASS, 2 SKIPPED, 0 FAIL
governance.catalog         : 15 datasets
governance.lineage         : 37 edges
```

Documentation : [docs/GOVERNANCE.md](docs/GOVERNANCE.md).

Exécution des DAGs Airflow (mode mocks) :

```powershell
docker exec projet-bigdata-binance-airflow-1 bash -lc `
  "airflow dags test binance_governance 2026-12-21T02:00:00+00:00"
docker exec projet-bigdata-binance-airflow-1 bash -lc `
  "airflow dags test binance_pipeline 2026-12-21T03:00:00+00:00"
```

### 5e. Interfaces de démonstration

| Interface | URL | Identifiants locaux |
|---|---|---|
| MinIO | http://localhost:9001 | minioadmin / minioadmin123 |
| Spark UI | http://localhost:8081 | — |
| Spark Thrift | localhost:10000 | — |
| NiFi | https://localhost:8443/nifi | admin / adminadminadmin |
| Airflow | http://localhost:8080 | admin (mot de passe généré au démarrage) |
| MLflow | http://localhost:5000 | — |
| Superset | http://localhost:8088 | admin / admin |
| Grafana | http://localhost:3000 | admin / admin |
| Prometheus | http://localhost:9090 | — |

---

## 6. Vérifier dans MinIO

Console :

**<http://localhost:9001>**

Identifiants :

```text
minioadmin / minioadmin123
```

Parcours :

```text
lakehouse
├── mock/silver/trades          → _delta_log + Parquet
└── gold
    ├── market_metrics_1m       → symbol=BNBUSDT, BTCUSDT, ...
    ├── market_metrics_5m       → symbol=BNBUSDT, BTCUSDT, ...
    └── market_metrics_1h       → symbol=BNBUSDT, BTCUSDT, ...
```

> **Ne pas ouvrir <http://localhost:9000> dans le navigateur.**  
> C'est l'API S3, pas la console. Elle renvoie `AccessDenied` pour une requête non signée, ce qui est normal.

---

## 7. Tester le streaming (optionnel)

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\scripts\run_gold.ps1 `
  -Mode stream -Once `
  -InputPath s3a://lakehouse/mock/silver/trades
```

`-Once` traite les données disponibles puis s'arrête. Pour un vrai flux continu, retirer `-Once`.

Résultat attendu :

```text
stream_1m : ~1 651 lignes
stream_5m : ~328 lignes
```

Pourquoi moins que le reprocess ? Le watermark de 2 minutes ne valide pas encore les dernières fenêtres. C'est normal.

---

## 8. Arrêter l'environnement

```powershell
docker compose --profile core down
```

Les données restent dans les volumes Docker. Pour tout supprimer (attention) :

```powershell
docker compose --profile core down -v
```

---

## Commandes utiles

| Action | Commande |
|---|---|
| Voir les conteneurs | `docker compose --profile core ps` |
| Voir les logs MinIO | `docker logs projet-bigdata-binance-minio-1 --tail 50` |
| Voir les logs Spark master | `docker logs projet-bigdata-binance-spark-master-1 --tail 50` |
| Régénérer les mocks | `python mocks\generate_silver_mock.py` puis `python mocks\generate_depth_mock.py` |
| Refaire l'upload Delta | `powershell.exe -File scripts\step1_mock_to_minio.ps1` |
| Refaire Gold | `powershell.exe -File scripts\run_gold.ps1 -Mode reprocess -InputPath s3a://lakehouse/mock/silver/trades -DepthPath s3a://lakehouse/mock/silver/depth` |
| Refaire le ML | `powershell.exe -File scripts\run_ml_pipeline.ps1 -ModelType gbt -ModelVersion gbt_v1` |
| Cube SQL | `docker compose --profile core up -d spark-thrift` |
| Aide du job Gold | `spark-submit build_gold_metrics.py --help` |

---

## Problèmes fréquents

| Problème | Cause | Solution |
|---|---|---|
| `failed to connect to docker API` | Docker Desktop arrêté | démarrer Docker Desktop |
| `pull access denied minio/minio` | image retirée de Docker Hub | le compose utilise déjà `bitnamilegacy/minio` |
| `AccessDenied` sur `localhost:9000` | API S3, pas la console | utiliser `localhost:9001` |
| Console 9001 ne charge pas | ancien conteneur | `docker compose --profile core up -d --force-recreate minio` |
| `ModuleNotFoundError: numpy` | image Spark sans NumPy | reconstruire `lakehouse-spark:3.5.1` |
| `ClassNotFoundException: DeltaCatalog` | jars absents de l'image | utiliser `lakehouse-spark:3.5.1` pour driver/worker/Thrift |
| Thrift ne répond plus après un redémarrage de master/worker | l'application Thrift a perdu le cluster | `docker compose --profile core up -d --force-recreate spark-thrift` |
| Les 2 dernières minutes manquent en stream | watermark | comportement normal ; utiliser `reprocess` pour un snapshot complet |
| Le job Gold échoue avec `trade_time` | ancien code | utiliser le nouveau `build_gold_metrics.py` |

---

## Ce qui n'est pas encore validé ou démarré

Les briques principales (Kafka, NiFi, Airflow, MLflow, Superset, Grafana et Prometheus) sont opérationnelles. Restent :

- les streams NiFi `@kline` et `@depth` (le stream `@trade` est validé) ;
- Great Expectations comme moteur actif ;
- OpenMetadata complet ;
- alertes Prometheus/Alertmanager et métriques JMX Spark ;
- TLS MinIO, KMS/Vault et rotation des secrets.

---

## Documentation détaillée

- [Compte rendu Step 1](COMPTE_RENDU_STEP1.md)
- [Runbook Step 1](docs/STEP1_RUNBOOK.md)
- [Technologies utilisées](docs/TECHNOLOGIES.md)
- [Explication du Step 2 Gold](docs/STEP2_GOLD.md)
- [Explication du Step 3 ML](docs/STEP3_ML.md)
