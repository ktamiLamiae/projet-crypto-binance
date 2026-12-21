# Charger et exécuter tout le projet M2 — pas à pas

Ce guide part du dépôt GitHub et va jusqu'aux tables Gold, au Cube SQL et aux prédictions ML.
Toutes les commandes sont à exécuter dans **PowerShell**, depuis la racine du projet.

---

## 0. Récupérer le code

```powershell
git fetch origin
git switch feat/m2-gold-ml
git pull --ff-only
```

Vérifier :

```powershell
git branch --show-current
git log -1 --oneline
```

Attendu :

```text
feat/m2-gold-ml
bac1956 feat(m2): gold 1m/5m/1h, orderbook, thrift, features, MLlib, backtest, inference
```

---

## 1. Vérifier les prérequis

### Docker Desktop

Démarrer Docker Desktop, puis vérifier :

```powershell
docker info --format "{{.ServerVersion}} {{.OSType}}"
```

Attendu : une version et `linux`.

### Python

```powershell
python --version
python -c "import pandas, numpy, pyarrow; print('Python OK')"
```

Si les libs manquent :

```powershell
pip install pandas numpy pyarrow
```

---

## 2. Créer le fichier `.env`

```powershell
Copy-Item .env.example .env
```

Vérifier / adapter `.env` :

```env
MINIO_ROOT_USER=minioadmin
MINIO_ROOT_PASSWORD=minioadmin123
MINIO_ENDPOINT=http://minio:9000
```

Le fichier `.env` est ignoré par Git : ne pas le commiter.

---

## 3. Générer les mocks

```powershell
python mocks\generate_silver_mock.py
python mocks\generate_depth_mock.py
```

Attendu :

```text
mocks/silver_trades.parquet : 50 000 lignes
mocks/silver_depth.parquet  : 9 928 snapshots
```

---

## 4. Construire l'image Spark du projet

```powershell
docker build -t lakehouse-spark:3.5.1 -f docker\spark\Dockerfile .
```

Cette image contient :

- Spark 3.5.1 ;
- Delta Lake 3.1.0 ;
- hadoop-aws 3.3.4 ;
- AWS SDK ;
- NumPy.

Le script `step1_mock_to_minio.ps1` construit l'image automatiquement si elle manque,
mais le faire explicitement permet de voir les erreurs plus clairement.

---

## 5. Démarrer MinIO + Spark + Thrift

```powershell
docker compose --profile core up -d minio spark-master spark-worker spark-thrift
```

Vérifier :

```powershell
docker compose --profile core ps --format "table {{.Name}}\t{{.Status}}\t{{.Ports}}"
```

Attendu :

```text
minio          Up   9000-9001
spark-master   Up   7077, 8081
spark-worker   Up
spark-thrift   Up   10000
```

---

## 6. Charger les mocks dans MinIO en Delta

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\scripts\step1_mock_to_minio.ps1
```

Ce script :

1. vérifie Docker et MinIO ;
2. crée le bucket `lakehouse` ;
3. écrit les trades en Delta ;
4. écrit le carnet en Delta ;
5. relit les tables.

Attendu :

```text
OK Delta écrit et relu : 50,000 lignes
OK Delta depth écrit et relu : 9,928 lignes
```

Tables créées :

```text
s3a://lakehouse/mock/silver/trades
s3a://lakehouse/mock/silver/depth
```

---

## 7. Construire les tables Gold

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\scripts\run_gold.ps1 `
  -Mode reprocess `
  -InputPath s3a://lakehouse/mock/silver/trades `
  -DepthPath s3a://lakehouse/mock/silver/depth
```

Attendu :

```text
market_metrics_1m : 1 656 lignes
market_metrics_5m :   333 lignes
market_metrics_1h :    28 lignes
```

Tables créées :

```text
s3a://lakehouse/gold/market_metrics_1m
s3a://lakehouse/gold/market_metrics_5m
s3a://lakehouse/gold/market_metrics_1h
```

---

## 8. Vérifier le Cube SQL avec Thrift

```powershell
docker exec projet-bigdata-binance-spark-thrift-1 /opt/spark/bin/beeline `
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

---

## 9. Lancer le pipeline ML complet

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\scripts\run_ml_pipeline.ps1 `
  -ModelType gbt -ModelVersion gbt_v1
```

Ce script exécute :

1. feature engineering ;
2. entraînement + évaluation + backtest ;
3. inférence batch.

Attendu :

```text
gold.ml_features_1m : 1 656 lignes (1 636 avec label)
gold.ml_runs        : une ligne de métriques
gold.ml_predictions : 1 600 lignes
```

Pour tester Random Forest :

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\scripts\run_ml_pipeline.ps1 `
  -ModelType rf -ModelVersion rf_v1
```

---

## 10. Vérifier les résultats

### Via Thrift

```powershell
docker exec projet-bigdata-binance-spark-thrift-1 /opt/spark/bin/beeline `
  -u "jdbc:hive2://localhost:10000/default" -n spark --silent=true `
  -e 'SELECT COUNT(*) AS gold_5m FROM delta.`s3a://lakehouse/gold/market_metrics_5m`;'
```

### Via la console MinIO

Interface : **http://localhost:9001**  
Identifiants : `minioadmin` / `minioadmin123`

Parcours :

```text
lakehouse
├── mock/silver
│   ├── trades
│   └── depth
└── gold
    ├── market_metrics_1m
    ├── market_metrics_5m
    ├── market_metrics_1h
    ├── ml_features_1m
    ├── ml_runs
    └── ml_predictions
```

> Ne pas ouvrir `http://localhost:9000` dans le navigateur : c'est l'API S3, elle renvoie
> `AccessDenied` pour une requête non signée. La console est sur **9001**.

---

## 11. Tout recharger plus tard

Les données restent dans les volumes Docker. Si l'environnement est déjà initialisé :

```powershell
# Redémarrer les services
docker compose --profile core up -d minio spark-master spark-worker spark-thrift

# Recalculer Gold si besoin
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\scripts\run_gold.ps1 `
  -Mode reprocess `
  -InputPath s3a://lakehouse/mock/silver/trades `
  -DepthPath s3a://lakehouse/mock/silver/depth

# Recalculer le ML si besoin
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\scripts\run_ml_pipeline.ps1 `
  -ModelType gbt -ModelVersion gbt_v1
```

Inutile de régénérer les mocks ou de refaire l'upload si les volumes existent déjà.

---

## 12. Arrêter l'environnement

```powershell
docker compose --profile core down
```

Pour supprimer aussi les volumes et donc les données (attention) :

```powershell
docker compose --profile core down -v
```

---

## Ordre résumé

```text
1. git switch feat/m2-gold-ml && git pull
2. Docker Desktop + .env
3. python mocks\generate_silver_mock.py
4. python mocks\generate_depth_mock.py
5. docker build -t lakehouse-spark:3.5.1 -f docker\spark\Dockerfile .
6. docker compose --profile core up -d minio spark-master spark-worker spark-thrift
7. scripts\step1_mock_to_minio.ps1
8. scripts\run_gold.ps1 -Mode reprocess -InputPath ... -DepthPath ...
9. scripts\run_ml_pipeline.ps1
10. vérifier via Thrift / MinIO
```

---

## Problèmes fréquents

| Problème | Solution |
|---|---|
| `docker` ne répond pas | démarrer Docker Desktop |
| `lakehouse-spark:3.5.1` introuvable | `docker build -t lakehouse-spark:3.5.1 -f docker\spark\Dockerfile .` |
| `mocks/silver_depth.parquet` absent | `python mocks\generate_depth_mock.py` |
| `AccessDenied` sur `localhost:9000` | comportement normal : utiliser la console `localhost:9001` |
| Thrift ne répond plus | `docker compose --profile core up -d --force-recreate spark-thrift` |
| `ModuleNotFoundError: numpy` côté Spark | reconstruire l'image personnalisée |
| Les derniers 2 min manquent en streaming | comportement normal du watermark |
| `gold.ml_features_1m` absent | lancer `scripts\run_ml_pipeline.ps1` |
