# MLflow — suivi des runs et Model Registry

**Service** : `mlflow` (profil `mlops`), port 5000  
**Image** : `ghcr.io/mlflow/mlflow:v2.14.1`  
**Interface M2/M3** : `spark_jobs/log_mlflow.py`

---

## 1. Rôle

M2 fournit des scripts d'entraînement autonomes. M3 ajoute le suivi MLflow :

- enregistrement des paramètres et métriques d'un run ;
- enregistrement du modèle Spark MLlib comme artefact ;
- enregistrement dans le Model Registry sous `binance_direction_gbt` ;
- conservation des runs et des artefacts dans un volume persistant.

---

## 2. Configuration locale

Le service MLflow utilise :

```yaml
mlflow:
  image: ghcr.io/mlflow/mlflow:v2.14.1
  user: "50000:0"
  command: >
    mlflow server --host 0.0.0.0 --port 5000
    --backend-store-uri sqlite:////mlflow/mlflow.db
    --default-artifact-root /mlflow/artifacts
  volumes:
    - mlflow-data:/mlflow
```

- backend store : SQLite dans `/mlflow/mlflow.db` ;
- artefacts : `/mlflow/artifacts` ;
- volume Docker persistant : `mlflow-data` ;
- UID 50000 : même UID que l'utilisateur `airflow`, pour que les deux conteneurs puissent écrire dans le volume.

En production, remplacer par PostgreSQL + stockage objet S3/MinIO.

---

## 3. Script `log_mlflow.py`

Le script :

1. lit la dernière ligne de `s3a://lakehouse/gold/ml_runs` ;
2. charge le modèle Spark MLlib depuis `s3a://lakehouse/models/<version>` ;
3. se connecte à MLflow (`http://mlflow:5000`) ;
4. logue les paramètres et toutes les métriques numériques du run ;
5. logue le modèle avec `mlflow.spark.log_model` ;
6. enregistre le modèle sous `binance_direction_gbt`.

Exécution manuelle :

```powershell
docker run --rm --network projet-bigdata-binance_bigdata-net `
  -e MINIO_ROOT_USER=minioadmin -e MINIO_ROOT_PASSWORD=minioadmin123 `
  -v "${PWD}/spark_jobs:/opt/spark_jobs:ro" `
  -v projet-bigdata-binance_mlflow-data:/mlflow `
  lakehouse-spark:3.5.1 /opt/spark/bin/spark-submit --master local[2] `
  --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension `
  --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog `
  /opt/spark_jobs/log_mlflow.py `
  --tracking-uri http://mlflow:5000 `
  --model-path s3a://lakehouse/models/gbt_v1 `
  --model-version gbt_v1
```

Dans Airflow, la tâche `log_mlflow` du DAG `binance_pipeline` exécute ce script après `train_ml_model` et avant `batch_inference`.

---

## 4. Vérifications effectuées

- création de l'expérience `binance_direction` ;
- run MLflow avec métriques et paramètres ;
- enregistrement du modèle `binance_direction_gbt` ;
- Model Registry : versions créées avec statut `READY`.

Dernier état vérifié : version **3** du modèle `binance_direction_gbt`, statut
`READY`, créée par le DAG `binance_pipeline` exécuté avec succès dans Airflow.

Exemple vérifié :

```text
MLflow run_id : 627d9d666d374a3c83d76cfcdaef6b31
Modèle MLflow : runs:/627d9d666d374a3c83d76cfcdaef6b31/model
Registered as : binance_direction_gbt
```

Un second modèle, entraîné sur 60 jours de klines Binance réelles, est enregistré
séparément : expérience **`binance_direction_real`**, modèle
**`binance_direction_gbt_real`** version 1 `READY`, run
`2de1692de76745ba80706e69218d32b7`. Voir
[REAL_MODEL_TRAINING_REPORT.md](REAL_MODEL_TRAINING_REPORT.md).

Interface : **http://localhost:5000**

---

## 5. Limites

- Authentification MLflow désactivée (usage local).
- SQLite au lieu de PostgreSQL.
- Artefacts sur volume partagé ; pour un cluster réel, utiliser S3 avec `boto3` dans l'image.
- Le script logue le dernier run de `gold.ml_runs` ; pour un historique complet, Airflow doit appeler `log_mlflow` après chaque entraînement (c'est le cas dans le DAG).
- Les warnings Git de MLflow sont bénins : Git n'est pas installé dans l'image Spark.
