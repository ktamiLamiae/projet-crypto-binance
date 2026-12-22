# Intégration M1 + M2 + M3

**Branche d'intégration** : `integration/m1-m2-m3`  
**Sauvegarde M2 avant fusion** : tag `backup-m2-before-integration` / branche `feat/m2-gold-ml`  
**Branches fusionnées** :

- `origin/feature/bronze-silver-pipeline` (M1) ;
- `origin/feature/loubna-infrastructure` (M3).

---

## 1. Ce qui a été intégré

| Sujet | Origine | État dans l'intégration |
|---|---|---|
| Gold 1 min / 5 min / 1 h | M2 | conservé |
| Order book imbalance / spread | M2 | conservé |
| Spark Thrift Server | M2 | conservé (service unique, celui de M3 retiré) |
| Features, MLlib, backtest, inférence | M2 | conservés |
| Mock trades + mock depth | M2 | conservés |
| Kafka → Bronze Delta | M1 | adapté à l'architecture lakehouse |
| Bronze → Silver Delta | M1 | adapté au contrat M2 |
| Great Expectations | M1 | fichier conservé, exécution optionnelle |
| Template NiFi | M1 | conservé, topic et symboles alignés |
| Airflow (Dockerfile + DAG) | M3 | intégré, DAG adapté aux scripts M2 |
| MLflow | M3 | service conservé |
| Prometheus + cAdvisor | M3 | services conservés |
| Superset / Grafana | M2/M3 | services conservés, pas testés de bout en bout |
| Governance (qualité, catalogue, lignage, RBAC, RGPD) | M2/M3 | ajoutée, testée sur le mock |

---

## 2. Conflits rencontrés et résolutions

### 2.1. `docker-compose.yml`

**Conflits** : MinIO, image Spark, service Thrift, blocs Airflow/MLflow/Prometheus.

**Résolution** :

- MinIO : conservé la version M2 (`bitnamilegacy/minio`, console 9001) ;
- Spark : conservé l'image M2 `lakehouse-spark:3.5.1` ;
- Spark Thrift : conservé le service M2, supprimé le doublon M3 ;
- Airflow : conservé le build M3, adapté au Spark du projet ;
- MLflow, Prometheus, cAdvisor : conservés depuis M3 ;
- volumes : ajout de `model-data` (M3).

Validation : `docker compose --profile core --profile mlops --profile viz config --quiet` OK.

### 2.2. `docker/spark/Dockerfile`

**Conflit** : M2 utilisait Spark 3.5.1 + Delta 3.1.0 ; M1 proposait Spark 4.3.0 + connecteurs Kafka.

**Décision** : conserver Spark 3.5.1, car toute la chaîne M2 (Gold, Thrift, MLlib) est validée avec cette version.

**Ajout** : connecteurs Kafka 3.5.1 (`spark-sql-kafka`, `spark-token-provider-kafka`, `kafka-clients`, `commons-pool2`) pour permettre à Bronze de lire Kafka.

### 2.3. Schéma Silver

**Problème** : M1 produisait `quote_qty`, `trade_time`, `double`, `ingestion_ts`, avec seulement 3 symboles ; M2 attend `quote_volume`, `event_time`, `DECIMAL(18,8)`, `ingestion_time`, 4 symboles.

**Résolution** : `spark_jobs/bronze_to_silver.py` a été adapté au contrat M2 :

```text
trade_id, symbol, price, quantity, quote_volume,
is_buyer_maker, event_time, ingestion_time
```

- symboles : BTCUSDT, ETHUSDT, BNBUSDT, SOLUSDT ;
- types : `DECIMAL(18,8)` et timestamps ;
- écriture en Delta Lake dans `s3a://lakehouse/silver/trades` ;
- quarantaine Delta dans `s3a://lakehouse/quarantine/trades`.

### 2.4. Bronze M1

`bronze_ingest.py` a été adapté pour :

- lire le topic `binance.trades.raw` par défaut ;
- écrire en Delta dans `s3a://lakehouse/bronze/trades` ;
- ajouter `ingestion_timestamp`, `source`, `kafka_offset`, `kafka_partition`, `kafka_topic` ;
- utiliser un checkpoint S3A.

### 2.5. Great Expectations

M1 utilise `great_expectations==1.25.0`, qui exige Python ≥ 3.10. L'image Spark 3.5.1 du projet utilise Python 3.8. GX n'est donc pas installé dans l'image.

Conséquence : `bronze_to_silver.py` importe GX **de manière optionnelle**. Si GX est absent, les règles Spark de base restent actives et le job fonctionne. Pour activer GX, construire une image Spark avec Python ≥ 3.10 et GX 1.25.0.

### 2.6. `spark_jobs/common.py`

Conservé la version M2 (chemins `s3a://lakehouse/...`, config S3A complète), en ajoutant les constantes M1 :

```text
QUARANTINE_PATH, BRONZE_CHECKPOINT, SILVER_CHECKPOINT, INVALID_CHECKPOINT
```

### 2.7. NiFi

Le template M1 a été conservé et corrigé :

- topic `binance.trades.raw` ;
- 4 paires `@trade` dans l'URI WebSocket (`BTC`, `ETH`, `BNB`, `SOL`) ;
- services SSL et WebSocket recréés avec des identifiants valides ;
- propriétés optionnelles vides supprimées ;
- Kafka `acks=all` ;
- services du template corrigés et exportés dans `nifi/NiFi_Flow.json`.

Le flux a été **exécuté réellement** : WebSocket Binance → Kafka → Bronze → Silver → Gold dédié. Voir [docs/NIFI.md](docs/NIFI.md).

### 2.8. MLflow et scripts M2

M3 avait ajouté `mlflow.spark.log_model` dans l'ancien `train_ml_model.py`, et avait modifié `batch_inference.py` et `common.py`. Ces modifications étaient incompatibles avec le nouveau pipeline M2.

**Décision** : conserver les scripts M2 autonomes. M3 branche MLflow via Airflow/DAG ou un wrapper, sans réécrire les scripts.

### 2.9. Airflow

- Dockerfile M3 modifié pour copier Spark depuis `lakehouse-spark:3.5.1` (jars Delta/S3A/Kafka + numpy) ;
- DAG `binance_pipeline` adapté :
  - saute Bronze/Silver si `USE_MOCKS=1` ;
  - Gold en mode `reprocess` sur les mocks ;
  - ajout de `build_features` ;
  - entraînement et inférence avec les arguments M2 ;
  - suppression des `--packages` Delta 3.2.0 devenus inutiles.
- Le DAG a été importé avec succès : `airflow tasks list binance_pipeline` retourne les 7 tâches.
- DAG `binance_governance` ajouté (qualité → catalogue/lignage) ;
- premier essai d'exécution Airflow bloqué : le Spark Thrift Server monopolisait les 12 cœurs du worker. Ajout de `spark.cores.max=2` au service Thrift, puis les deux DAGs ont été exécutés avec succès.

### 2.10. Mocks

Les mocks M2 (trades 50k, depth 9 928) ont été conservés. Les versions M3 des mocks, basées sur l'ancien schéma, ont été écartées.

---

## 3. Tests effectués après fusion

| Test | Résultat |
|---|---|
| `docker compose ... config --quiet` | OK |
| Build image `lakehouse-spark:3.5.1` | OK |
| Build image Airflow | OK |
| `airflow dags list` | `binance_pipeline` présent |
| `airflow tasks list binance_pipeline` | 7 tâches |
| Démo M2 (Gold 1m/5m/1h, features, prédictions) | OK |
| Gold 1m / 5m / 1h | 1 656 / 333 / 28 lignes |
| Prédictions | 1 600 lignes |
| Kafka → Bronze (1 trade test) | OK, écriture Delta |
| Bronze → Silver (même trade) | OK, schéma M2 respecté |
| Contrôles qualité | 24 PASS, 2 SKIPPED, 0 FAIL |
| Catalogue / lignage | 15 datasets / 37 edges |
| RBAC analyst | lecture Gold OK, Bronze et écriture refusés |
| `airflow dags test binance_governance` | SUCCESS (qualité + catalogue) |
| `airflow dags test binance_pipeline` | SUCCESS (Gold → features → train → MLflow → inférence) |
| MLflow `log_mlflow` | run créé + modèle `binance_direction_gbt` enregistré (READY) |
| RBAC `etl` / `mlops` | Gold et pipeline ML exécutés avec les comptes techniques |
| Prometheus + cAdvisor + Kafka Exporter | cibles 3/3 UP, dashboard Grafana provisionné |
| Superset | connexion Spark Thrift testée OK, dataset + chart + dashboard créés |
| NiFi → Kafka (WebSocket Binance réel) | OK, 4 paires, 35 814 messages |
| Kafka → Bronze → Silver (NiFi) | OK, 35 814 lignes des deux côtés |
| Gold NiFi dédié (sans depth) | 28 / 12 / 4 lignes (1 min / 5 min / 1 h) |

Non testé de bout en bout :

- validation visuelle complète des dashboards dans un navigateur ;

Le test manuel initial à un trade a été nettoyé. Le test NiFi réel du
22/12/2026 a laissé 35 814 trades réels dans `bronze/trades` et `silver/trades`
et les tables dédiées `gold/nifi_market_metrics_*`. Les mocks et les tables
Gold/ML initiaux restent intacts.

---

## 4. Commandes pour utiliser la branche d'intégration

```powershell
git fetch origin
git switch integration/m1-m2-m3
```

Construire les images :

```powershell
docker build -t lakehouse-spark:3.5.1 -f docker\spark\Dockerfile .
docker compose --profile mlops build airflow
```

Démarrer le socle :

```powershell
docker compose --profile core up -d minio spark-master spark-worker spark-thrift
```

Charger les mocks puis exécuter Gold et ML :

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\scripts\step1_mock_to_minio.ps1
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\scripts\run_gold.ps1 `
  -Mode reprocess `
  -InputPath s3a://lakehouse/mock/silver/trades `
  -DepthPath s3a://lakehouse/mock/silver/depth
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\scripts\run_ml_pipeline.ps1
```

Démo :

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\scripts\demo_m2.ps1
```

Services supplémentaires :

```powershell
docker compose --profile mlops up -d airflow mlflow
```

- Airflow : http://localhost:8080
- MLflow : http://localhost:5000

---

## 5. Limites à connaître

- Le DAG Airflow est configuré en mode mocks (`USE_MOCKS=1`). Pour le réel, passer `USE_MOCKS=0` et fournir les tables Silver réelles.
- La tâche `bronze_to_silver` du DAG est un job streaming ; en mode réel elle doit tourner comme service permanent, pas comme tâche batch.
- GX n'est pas actif dans l'image Spark actuelle.
- NiFi/Kafka ont été validés sur le stream `@trade` réel ; il est arrêté par défaut après le test pour éviter une accumulation disque. Les klines/depth réels ne passent pas encore par NiFi.
- Les branches M1 et M3 restent disponibles pour comparaison ; l'intégration est dans `integration/m1-m2-m3`.
- La gouvernance est implémentée en mode catalogue JSON/Delta + contrôles Spark ; OpenMetadata n'est pas déployé et GX n'est pas actif dans l'image Spark actuelle.
