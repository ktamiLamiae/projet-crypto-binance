# Step 1 — Mock Silver + MinIO Delta (30 min)

> Objectif : disposer d'un jeu de 50 000 trades **au schéma exact du contrat**, puis prouver
> qu'il est lisible en **Delta Lake via S3A** dans MinIO. On ne construit pas encore Gold/ML.

> **Mise à jour** : le script `step1_mock_to_minio.ps1` génère/upload aussi le mock depth
> (`mocks/silver_depth.parquet`, 9 928 snapshots) vers `s3a://lakehouse/mock/silver/depth`
> et utilise l'image `lakehouse-spark:3.5.1`. Les commandes ci-dessous restent valables.

## 0. Ce qu'il faut comprendre (3 min)

| Notion | Pourquoi c'est important ici |
|---|---|
| **Mock** | Permet de développer Gold/ML sans attendre NiFi, Kafka ni Membre 1. Le mock n'est pas une vérité métier : c'est un **test de contrat**. |
| **Delta Lake** | Un simple dossier Parquet n'est pas Delta. Delta = Parquet + `_delta_log/` (transactions, schéma, time travel). |
| **S3A** | Connecteur Hadoop qui parle à MinIO via l'API S3. Le chemin `s3a://lakehouse/...` est le même qu'en prod. |
| **`overwriteSchema`** | Autorise le remplacement du schéma au premier chargement ; à retirer en prod pour éviter les dérives silencieuses. |
| **Écart de contrat** | Le squelette du repo utilise `quote_qty` / `trade_time` / `ingestion_ts` ; le schéma demandé utilise `quote_volume` / `event_time` / `ingestion_time`. **Il faut trancher avec Membre 1 avant Gold.** |

## 1. Prérequis (2 min)

- Docker Desktop démarré (moteur Linux).
- Python 3.11+ avec `pandas`, `numpy`, `pyarrow`.
- Le fichier `.env` à la racine (créé depuis `.env.example`), avec :
  `MINIO_ROOT_USER=minioadmin` et `MINIO_ROOT_PASSWORD=minioadmin123`.

```powershell
docker info --format "{{.ServerVersion}} {{.OSType}}"   # doit afficher ... linux
python -c "import pandas, numpy, pyarrow; print('ok')"
```

## 2. Générer le mock (5 min)

```powershell
python mocks/generate_silver_mock.py
```

Sortie attendue :

```text
OK  mocks/silver_trades.parquet  (50,000 lignes, ~2372 Kio)
période   : 2025-01-01 00:00:00+00:00 -> 2025-01-01 06:56:46+00:00
symboles  : BNBUSDT=12,500, BTCUSDT=12,500, ETHUSDT=12,500, SOLUSDT=12,500
```

Contrôles intégrés au script : 50 000 lignes, `trade_id` unique, prix/volumes > 0,
`quote_volume = price * quantity`, `ingestion_time >= event_time`.

Le script sauvegarde l'ancien mock dans `mocks/silver_trades_legacy.parquet` avant d'écraser.
Pour changer le volume : `python mocks/generate_silver_mock.py --rows 100000`.

## 3. Uploader en Delta dans MinIO (10 min)

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File scripts/step1_mock_to_minio.ps1
```

Le script :

1. démarre `minio`, `spark-master`, `spark-worker` (profil `core`) ;
2. attend `http://localhost:9000/minio/health/live` ;
3. crée le bucket `lakehouse` si absent ;
4. lance `spark-submit` dans un conteneur `apache/spark:3.5.1` avec Delta 3.1.0 + `hadoop-aws` ;
5. écrit `s3a://lakehouse/mock/silver/trades` puis **relit** la table pour vérifier.

> MinIO n'est plus publié sur Docker Hub sous `minio/minio` ; le compose utilise
> `bitnamilegacy/minio:latest` (image locale/legacy). Si l'image manque :
> `docker pull bitnamilegacy/minio:latest`.

## 4. Vérifier (5 min)

### a) Console MinIO

<http://localhost:9001> → `minioadmin` / `minioadmin123` → bucket `lakehouse` →
`mock/silver/trades/` doit contenir :

```text
_delta_log/00000000...json
part-00000-....snappy.parquet
...
```

> **Ne pas ouvrir <http://localhost:9000> dans le navigateur.** Le port 9000 est l'API S3,
> pas l'interface web : elle répond `<Error><Code>AccessDenied</Code>` pour toute requête
> non signée, et c'est **normal**. L'interface d'administration est sur **9001**.

### b) Ligne de commande

```powershell
docker run --rm --network projet-bigdata-binance_bigdata-net `
  -e "MC_HOST_local=http://minioadmin:minioadmin123@minio:9000" `
  --entrypoint /opt/bitnami/minio-client/bin/mc bitnamilegacy/minio:latest `
  ls --recursive local/lakehouse/mock/silver/trades
```

### c) Relecture Spark

```powershell
docker run --rm --network projet-bigdata-binance_bigdata-net `
  -e MINIO_ROOT_USER=minioadmin -e MINIO_ROOT_PASSWORD=minioadmin123 `
  -v "${PWD}/spark_jobs:/opt/spark_jobs:ro" apache/spark:3.5.1 `
  /opt/spark/bin/spark-submit --master local[2] `
  --packages io.delta:delta-spark_2.12:3.1.0,org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262 `
  --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension `
  --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog `
  -c "print('OK')"
```

Le plus simple reste le script : il fait déjà la relecture et affiche `OK Delta écrit et relu`.

## 5. Critères de sortie du Step 1

- [ ] `mocks/silver_trades.parquet` : 50 000 lignes, 8 colonnes, types exacts.
- [ ] `s3a://lakehouse/mock/silver/trades/_delta_log/` existe.
- [ ] Spark relit 50 000 lignes depuis MinIO.
- [ ] Le schéma est confirmé par écrit avec Membre 1 (surtout les noms de colonnes).
- [ ] `docker compose ps` montre `minio`, `spark-master`, `spark-worker` en `Up`.

## 6. Pièges fréquents

| Symptôme | Cause probable | Correctif |
|---|---|---|
| `pull access denied for minio/minio` | image retirée de Docker Hub | utiliser `bitnamilegacy/minio` (déjà dans le compose) |
| `Connection refused localhost:9000` | MinIO pas encore prêt | attendre le healthcheck, vérifier `docker logs` |
| `ClassNotFoundException Delta` | jars Delta absents | garder `--packages io.delta:...` |
| `No FileSystem for scheme s3a` | `hadoop-aws` absent | ajouter `org.apache.hadoop:hadoop-aws:3.3.4` |
| `403` MinIO | mauvais user/password | aligner `.env` et les variables passées au conteneur |
| `AnalysisException: column trade_time` | mock au nouveau schéma, job Gold à l'ancien | renommer dans le job ou figer le contrat |

## 7. Suite immédiate (hors 30 min)

- Adapter `build_gold_metrics.py` aux colonnes `event_time` / `quote_volume` (ou figer l'inverse).
- Ajouter `spark-thrift` au compose (service absent aujourd'hui) avec les mêmes jars Delta.
- Brancher `USE_MOCKS=0` et `SILVER_PATH=s3a://lakehouse/silver/trades` pour l'intégration Membre 1.
