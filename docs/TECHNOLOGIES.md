# Technologies utilisées — état des lieux

**Projet** : Crypto Market Analytics & Prediction (Binance) — Lakehouse Kappa + Médaillon  
**Périmètre** : ce qui est réellement installé, exécuté et validé à ce stade (Step 1 + Step 2).  
**Dernière mise à jour** : 13 décembre 2026

---

## 1. Vue d'ensemble

```text
Données mock (Parquet)
        │
        ▼
Spark 3.5.1 (PySpark)
        │  Delta Lake 3.1.0
        ▼
MinIO (S3 compatible)  ◄── connecteur Hadoop S3A
        │
        ├── s3a://lakehouse/mock/silver/trades
        ├── s3a://lakehouse/gold/market_metrics_1m
        └── s3a://lakehouse/gold/market_metrics_5m
```

Tout tourne localement via **Docker Compose**. Les données ne quittent pas la machine.

---

## 2. Tableau récapitulatif

| Technologie | Version | Rôle principal | Pourquoi ce choix | Où c'est utilisé |
|---|---|---|---|---|
| **Docker Desktop** | 29.9.2 | Exécuter les services isolés | Reproductibilité, pas d'installation Java/Spark/MinIO sur Windows | Tous les conteneurs |
| **Docker Compose** | intégré | Orchestrer les services locaux | Un seul fichier décrit MinIO, Spark, Kafka, etc. | `docker-compose.yml` |
| **Apache Spark** | 3.5.1 | Moteur de calcul distribué | Traitement batch et streaming, SQL, MLlib dans un seul moteur | Jobs Gold |
| **PySpark** | 3.5.1 | API Python de Spark | Productivité ; le projet est en Python | `spark_jobs/*.py` |
| **Delta Lake** | 3.1.0 | Format de table ACID | Transactions, schéma, time travel, rejeu Kappa | Silver, Gold |
| **MinIO** | Bitnami legacy 2025.5.24 | Stockage objet S3 local | Compatible API S3, léger, pas de cloud | Bucket `lakehouse` |
| **MinIO IAM / RBAC** | politiques JSON | Séparation des rôles | Ingestion, ETL, ML, analyste, audit | `governance/minio/` |
| **Hadoop AWS / S3A** | 3.3.4 | Connecteur Spark → MinIO | Spark ne parle pas nativement à MinIO | `common.py`, jobs |
| **AWS Java SDK Bundle** | 1.12.262 | Dépendance du connecteur S3A | Fournit les classes AWS utilisées par `hadoop-aws` | Jars Spark |
| **Python** | 3.14 (local) | Génération du mock, scripts | Simplicité pour produire des données réalistes | `mocks/generate_silver_mock.py` |
| **Pandas** | 3.0.3 | Manipulation tabulaire locale | Génération et contrôles rapides | Générateur de mock |
| **NumPy** | 2.3.5 | Calcul numérique | Marche aléatoire, lois exponentielles/log-normales | Générateur de mock |
| **PyArrow** | 24.0.0 | Écriture Parquet typée | Contrôle exact des types `decimal(18,8)` et timestamps | Mock Parquet |
| **Parquet** | format | Stockage colonne | Compression, lecture analytique rapide | Fichier mock, fichiers Delta |
| **JSON** | format | Journal Delta et messages | Lisible, standard, versionnable | `_delta_log/*.json` |
| **PowerShell** | 5.1 / 7 | Automatisation locale | Scripts de lancement et vérifications sous Windows | `scripts/*.ps1` |
| **Git** | — | Versionnement | Branches, revue, historique | `main`, commits |
| **Spark SQL** | 3.5.1 | Vérification des agrégats | Requêtes de contrôle sans écrire de code | Validation Gold |
| **Spark Thrift Server** | 3.5.1 | Exposer Gold en JDBC/ODBC | Interface SQL stable pour Superset | Port 10000 |
| **Spark MLlib** | 3.5.1 | GBT / Random Forest | Classification de direction + backtest | `train_ml_model.py` |
| **Image `lakehouse-spark`** | 3.5.1 | Spark + Delta + S3A + numpy | Driver, exécuteurs et Thrift doivent partager les jars | `docker/spark/Dockerfile` |

---

## 3. Détail par technologie

### 3.1. Docker Desktop + Docker Compose

**Ce que ça fait** : exécute des conteneurs Linux isolés sur Windows.

**Pourquoi** :
- MinIO, Spark, Kafka, NiFi, Airflow, MLflow, Superset et Grafana ont des dépendances Java/Python lourdes ;
- Docker garantit que chaque membre du trinôme travaille avec les mêmes versions ;
- `docker compose` permet de démarrer uniquement les services nécessaires (`--profile core`, `mlops`, `viz`).

**Dans le projet** :
- `minio` : stockage objet ;
- `spark-master` et `spark-worker` : cluster Spark ;
- les autres services sont déclarés mais pas encore utilisés.

**Commande type** :

```powershell
docker compose --profile core up -d minio spark-master spark-worker
```

---

### 3.2. Apache Spark / PySpark 3.5.1

**Ce que ça fait** : moteur de calcul distribué qui lit les données, les agrège et les écrit.

**Pourquoi** :
- le projet doit traiter du batch historique **et** du streaming en continu ;
- Spark Structured Streaming permet de réutiliser le même code d'agrégation ;
- Spark SQL et MLlib sont déjà inclus, ce qui évite de multiplier les outils ;
- c'est la compétence centrale du projet Big Data.

**Dans le projet** :
- `spark_jobs/upload_silver_mock.py` : écriture Delta du mock ;
- `spark_jobs/build_gold_metrics.py` : agrégations 1 min et 5 min ;
- `spark-master` / `spark-worker` : cluster disponible pour les jobs.

**Mode utilisé pour les tests** : `local[2]` dans un conteneur one-shot, pour ne pas dépendre du cluster pendant le développement.

---

### 3.3. Delta Lake 3.1.0

**Ce que ça fait** : ajoute des garanties ACID et un journal de transactions au-dessus de Parquet.

**Pourquoi** :
- sans Delta, un dossier Parquet n'a ni version, ni transaction, ni rejeu fiable ;
- le projet est Kappa : il faut pouvoir rejouer depuis Kafka et reconstruire Silver/Gold ;
- Delta permet `overwrite`, `append`, `MERGE`, time travel et `VACUUM` ;
- Delta est compatible avec Spark SQL, donc avec le futur Thrift Server et Superset.

**Dans le projet** :
- `_delta_log/` dans chaque table ;
- `mode("overwrite")` pour le rejeu complet ;
- `mode("append")` pour le streaming ;
- `checkpointLocation` pour la reprise après incident.

**Point important** : les fichiers Parquet restent après un `overwrite`. Seul le dernier `_delta_log` fait foi. `VACUUM` supprimera les anciens fichiers.

---

### 3.4. MinIO

**Ce que ça fait** : stockage objet local compatible avec l'API S3 d'Amazon.

**Pourquoi** :
- pas besoin de compte cloud ;
- les chemins `s3a://...` sont les mêmes qu'en production ;
- compatible avec Spark, Delta, Superset et les outils de gouvernance ;
- console web pour inspecter les buckets.

**Dans le projet** :
- bucket `lakehouse` ;
- préfixes `mock/silver`, `gold/market_metrics_1m`, `gold/market_metrics_5m` ;
- API sur `http://localhost:9000`, console sur `http://localhost:9001`.

**Attention** : le port 9000 est l'API S3, pas la console. Une requête navigateur non signée renvoie `AccessDenied`, ce qui est normal.

---

### 3.5. Hadoop AWS / S3A

**Ce que ça fait** : permet à Spark d'utiliser `s3a://` comme un système de fichiers.

**Pourquoi** :
- Spark ne connaît pas MinIO nativement ;
- `s3a` est le connecteur standard Hadoop pour S3 ;
- il gère les credentials, le path-style et les retries.

**Configuration clé** :

```text
spark.hadoop.fs.s3a.endpoint=http://minio:9000
spark.hadoop.fs.s3a.path.style.access=true
spark.hadoop.fs.s3a.connection.ssl.enabled=false
spark.hadoop.fs.s3a.access.key=...
spark.hadoop.fs.s3a.secret.key=...
```

**Pourquoi `path.style.access=true`** : MinIO attend `http://minio:9000/bucket/...`, pas `http://bucket.minio:9000/...`.

---

### 3.6. Python + Pandas + NumPy + PyArrow

**Ce que ça fait** : génère le mock et garantit les types Parquet.

**Pourquoi** :
- Python est le langage commun de l'équipe ;
- Pandas/NumPy permettent de simuler des prix et des volumes réalistes ;
- PyArrow donne un contrôle exact sur `decimal(18,8)` et les timestamps UTC ;
- le mock doit respecter le contrat au bit près, pas seulement « ressembler » à des données.

**Dans le projet** :
- `mocks/generate_silver_mock.py` ;
- validation intégrée : 50 000 lignes, `trade_id` unique, prix > 0, cohérence de `quote_volume`.

---

### 3.7. Parquet

**Ce que ça fait** : format de stockage colonne compressé.

**Pourquoi** :
- très efficace pour les agrégations analytiques ;
- compatible Spark, Delta, Pandas, PyArrow ;
- supporte les types décimaux et les timestamps.

**Dans le projet** :
- `mocks/silver_trades.parquet` ;
- les fichiers de données de chaque table Delta sont des Parquet.

**Différence avec Delta** : Parquet est le format de fichier ; Delta est le format de table (Parquet + `_delta_log` + protocole).

---

### 3.8. PowerShell

**Ce que ça fait** : automatise les commandes Windows.

**Pourquoi** :
- l'environnement de développement est Windows ;
- évite de retaper des commandes `docker run` longues ;
- permet d'enchaîner génération, upload, vérification et rapport.

**Dans le projet** :
- `scripts/step1_mock_to_minio.ps1` ;
- `scripts/run_gold.ps1`.

---

### 3.9. Spark SQL

**Ce que ça fait** : interface SQL sur les tables Delta.

**Pourquoi** :
- vérifier les agrégats sans écrire un job ;
- préparer l'exposition via Thrift Server ;
- permettra à Superset de requêter Gold.

**Dans le projet** : utilisé pour vérifier :

```sql
SELECT COUNT(*) FROM delta.`s3a://lakehouse/gold/market_metrics_5m`;
```

Résultat : 333 lignes, 50 000 trades agrégés.

---

## 4. Technologies intégrées et points restants

État après l'intégration M1/M2/M3 :

| Technologie | Rôle futur | Statut |
|---|---|---|
| **Apache NiFi** | Ingestion WebSocket Binance → Kafka | Flux exécuté et validé (35 814 trades réels) |
| **Apache Kafka** | Buffer temps réel, rétention 7 jours | Démarré ; connecteur Bronze testé avec 1 message |
| **Great Expectations** | Qualité Silver, quarantaine | Code prêt, non actif (Python 3.8) |
| **Apache Airflow** | Orchestration qualité / Gold / ML | DAGs testés avec succès |
| **MLflow** | Suivi des expériences et modèles | Runs + modèle enregistrés |
| **Apache Superset** | Dashboards BI | Connexion, dataset, chart et dashboard créés |
| **Grafana + Prometheus** | Monitoring temps réel | Démarrés, dashboard provisionné |

Il faut donc distinguer :

- **technologies réellement validées** : Docker, Spark, Delta, MinIO, S3A, Python, Pandas, NumPy, PyArrow, Parquet, PowerShell, Spark SQL, Spark Thrift Server, Spark MLlib, NiFi, Kafka (flux réel), Airflow, MLflow, Superset (API), Prometheus/Grafana, cAdvisor, Kafka Exporter ;
- **technologies cibles restantes** : Great Expectations actif, OpenMetadata, Alertmanager, TLS/KMS, streams klines/depth via NiFi.

---

## 5. Pourquoi cette combinaison

### 5.1. Cohérence avec l'architecture Kappa

Kappa impose que le streaming soit la source principale et que l'on puisse rejouer. Delta + Spark Structured Streaming + Kafka (plus tard) permettent :

- ingestion continue ;
- conservation de l'historique ;
- reconstruction Gold par `reprocess` ;
- comparaison entre temps réel et rejeu.

### 5.2. Séparation Médaillon

| Couche | Technologie | Responsable |
|---|---|---|
| Bronze | NiFi + Kafka + Spark | Membre 1 |
| Silver | Spark + Great Expectations + Delta | Membre 1 |
| Gold | Spark + Delta | Membre 2 |
| ML | Spark MLlib (scripts M2) + MLflow (intégration M3) | Membre 2 / Membre 3 |
| Orchestration | Airflow | Membre 3 |
| BI / monitoring | Superset, Grafana, Prometheus | Membre 3 |

### 5.3. Contraintes locales

Le projet doit tourner sur un laptop :

- MinIO remplace S3 ;
- Docker Compose remplace un cluster cloud ;
- Spark en `local[2]` suffit pour 50 000 lignes ;
- les images lourdes (NiFi, Superset) ne sont démarrées qu'à la demande.

---

## 6. Limites actuelles

- **Pas de cluster Spark réel** pour tous les tests : `local[2]` dans des conteneurs one-shot, cluster standalone pour Airflow et Thrift.
- **Image Spark personnalisée** : les jars Delta/S3A/Kafka/MLflow sont désormais intégrés à `lakehouse-spark:3.5.1` (plus de téléchargement à chaque run).
- **MinIO** utilise une image de repli Bitnami, car l'image officielle n'est plus disponible sur Docker Hub.
- **Pas de metastore Hive** : les tables sont référencées par chemin, pas par nom catalogué.
- **Metastore Hive non configuré** : les tables Delta sont référencées par chemin.
- **Monitoring** : cAdvisor + Kafka Exporter + Prometheus/Grafana, sans métriques JMX Spark ni alertes.

---

## 7. Résumé en une phrase

Le projet utilise **Spark 3.5.1 + Delta Lake 3.1.0 + MinIO via S3A**, orchestrés par **Docker Compose**, avec Kafka, NiFi, Airflow, MLflow, Superset, Prometheus/Grafana et un catalogue de gouvernance ; les principaux flux sont testés sur mocks et **35 814 trades Binance réels** ont traversé NiFi → Kafka → Bronze → Silver → Gold.
