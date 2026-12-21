# Compte rendu détaillé — Step 1 : mock Silver et Delta Lake sur MinIO

**Projet** : plateforme Big Data Lakehouse temps réel — marchés crypto Binance  
**Rôle concerné** : Membre 2 (couche Gold, Spark SQL/Thrift, Feature Engineering, MLlib, MLflow, inférence)  
**Périmètre de ce compte rendu** : tout ce qui a été fait depuis le début de la conversation, jusqu'à la validation du Step 1.  
**Date** : 13 décembre 2026  
**Branche Git** : `main` — Step 1 commité dans `f25b554`, Step 2 en cours

> **Mise à jour** : ce document est un instantané du Step 1. Depuis, le Step 2 a remplacé
> `spark_jobs/build_gold_metrics.py` et ajouté les tables Gold 1 min / 5 min.
> Voir [docs/STEP2_GOLD.md](docs/STEP2_GOLD.md) pour l'état actuel de la couche Gold.

---

## 1. Résumé exécutif

Le Step 1 consistait à disposer d'un jeu de données Silver réaliste, au schéma exact du contrat, puis à prouver qu'il pouvait être écrit et relu en **Delta Lake via S3A** dans **MinIO**.

C'est fait et vérifié :

| Élément | Résultat |
|---|---|
| Mock généré | **50 000 trades**, 12 500 par symbole |
| Schéma | 8 colonnes, types exacts `long` / `string` / `decimal(18,8)` / `boolean` / `timestamp` |
| Fichier local | `mocks/silver_trades.parquet` (~2,4 Mo) |
| Table Delta MinIO | `s3a://lakehouse/mock/silver/trades` |
| Preuve Delta | `_delta_log/` présent, 2 transactions d'écriture |
| Relecture Spark | **50 000 lignes** relues depuis MinIO |
| Conteneurs | `minio`, `spark-master`, `spark-worker` → `Up` |
| Console MinIO | `http://localhost:9001` → HTTP 200 |
| API MinIO | `http://localhost:9000/minio/health/live` → HTTP 200 |

Le Step 1 est donc **terminé**. La suite (Gold, Thrift, ML) n'est pas encore implémentée.

---

## 2. Point de départ

Au début de la conversation, le workspace contenait un squelette de projet :

- `docker-compose.yml` avec Kafka, MinIO, NiFi, Spark master/worker, MLflow, Airflow, Superset, Grafana ;
- `contracts/schemas.md` avec un contrat Silver **différent** de celui demandé ;
- `mocks/generate_mocks.py` générant un ancien mock Silver et un mock Gold ;
- `spark_jobs/` avec des jobs partiellement écrits (`build_gold_metrics.py`, `train_ml_model.py`, etc.) ;
- pas de fichier `.env` ;
- Docker Desktop installé mais **démon non démarré** ;
- aucun conteneur du projet en cours d'exécution.

Le contrat Silver présent dans le repo utilisait :

```text
quote_qty, trade_time, ingestion_ts
```

Alors que le schéma demandé dans la conversation était :

```text
quote_volume, event_time, ingestion_time
```

Ce point a été traité plus loin dans la conversation.

---

## 3. Chronologie détaillée des actions

### 3.1. Inspection initiale du workspace

Commandes exécutées :

```powershell
Get-ChildItem -Force
docker ps
```

Résultat :

- le workspace était lisible ;
- Docker répondait `failed to connect to the docker API ... dockerDesktopLinuxEngine` : le démon n'était pas lancé.

### 3.2. Problème de permissions Windows sur le workspace

Les premières commandes ont échoué avec une erreur de type :

```text
windows-acl workspace grant failed: Win32Error: SetNamedSecurityInfoW failed (Win32 5)
```

Cause : le dossier du projet n'avait pas les droits `WRITE_OWNER` nécessaires pour que le bac à sable DSH puisse préparer ses autorisations.

Un diagnostic/réparation a été exécuté sur :

```text
D:\EMSI-RelatedGeneralFiles-S9\Processus Décisionnel en Big Data\project Data
```

puis sur le sous-dossier :

```text
...\project Data\mocks
```

Actions réalisées par l'outil de réparation :

- sauvegarde des permissions existantes dans :
  `D:\EMSI-RelatedGeneralFiles-S9\Processus Décisionnel en Big Data\acl-recovery\`
- ajout d'un droit `FullControl` pour l'utilisateur courant ;
- vérification après écriture ;
- génération d'un script de rollback pour chaque modification.

Malgré cela, les écritures lancées depuis un shell confiné ont continué à être refusées. La session a ensuite été basculée en **accès complet** (`danger-full-access`), ce qui a permis aux commandes d'écriture de fonctionner normalement.

> Conclusion : le problème initial était bien un problème de permissions Windows, mais le jeton confiné du bac à sable ajoutait une seconde couche de refus. Les deux ont été traités.

### 3.3. Démarrage de Docker Desktop

Docker Desktop a été lancé :

```powershell
Start-Process 'C:\Users\loukh\AppData\Local\Programs\DockerDesktop\Docker Desktop.exe'
```

Après environ une minute, le moteur était disponible :

```text
Docker 29.9.2 (linux)
```

### 3.4. Création du fichier `.env`

Un fichier `.env` local a été créé à partir de `.env.example`, avec notamment :

```env
MINIO_ROOT_USER=minioadmin
MINIO_ROOT_PASSWORD=minioadmin123
MINIO_ENDPOINT=http://minio:9000
KAFKA_TOPIC_TRADES=binance.trades.raw
KAFKA_TOPIC_KLINES=binance.klines.raw
BINANCE_SYMBOLS=btcusdt,ethusdt,bnbusdt,solusdt
```

`.env` est déjà dans `.gitignore` : il ne doit jamais être commité.

`.env.example` a aussi été aligné sur les nouveaux noms de topics et les 4 symboles.

### 3.5. Génération du mock Silver

Un nouveau script a été créé :

```text
mocks/generate_silver_mock.py
```

#### Schéma exact produit

| Colonne | Type Parquet / Delta |
|---|---|
| `trade_id` | `int64` (`long`) |
| `symbol` | `string` |
| `price` | `decimal128(18,8)` |
| `quantity` | `decimal128(18,8)` |
| `quote_volume` | `decimal128(18,8)` |
| `is_buyer_maker` | `bool` |
| `event_time` | `timestamp[us, tz=UTC]` |
| `ingestion_time` | `timestamp[us, tz=UTC]` |

#### Logique de génération

- 50 000 lignes réparties équitablement : **12 500 par symbole** ;
- symboles : `BTCUSDT`, `ETHUSDT`, `BNBUSDT`, `SOLUSDT` ;
- prix initiaux réalistes :
  - BTC ≈ 96 000 USDT,
  - ETH ≈ 3 300 USDT,
  - BNB ≈ 700 USDT,
  - SOL ≈ 190 USDT ;
- prix modélisés par une **marche aléatoire log-normale** (les prix restent positifs) ;
- volatilité par trade différente selon le symbole ;
- quantités tirées par loi **log-normale** autour d'une médiane propre à chaque paire ;
- `quote_volume = price × quantity` ;
- `is_buyer_maker` tiré avec une probabilité d'environ 48 % ;
- intervalles entre trades tirés par loi exponentielle de moyenne **2 secondes** ;
- délai d'ingestion aléatoire entre **20 ms et 1,2 s** ;
- `trade_id` uniques : plages de 10 millions par symbole ;
- tri global par `event_time`.

Choix important : le débit est volontairement **lent** (~0,5 trade/s). Un flux Binance réel produit beaucoup plus de trades, ce qui donnerait trop peu de bougies 1 minute pour entraîner un modèle. Avec ce réglage, le mock couvre environ **6 h 56 min**, soit assez de minutes pour Gold et le ML.

#### Problème rencontré lors de la génération

Première erreur PyArrow :

```text
Casting from timestamp[ns] to timestamp[us, tz=UTC] would lose data
```

Cause : Pandas stockait les timestamps en nanosecondes, alors que le schéma cible était en microsecondes.

Correction :

```python
df["event_time"].dt.tz_convert("UTC").dt.as_unit("us")
```

puis cast vers `pa.timestamp("us", tz="UTC")`.

#### Validation intégrée

Le script vérifie automatiquement :

- 50 000 lignes ;
- `trade_id` unique ;
- symboles attendus ;
- `price > 0`, `quantity > 0`, `quote_volume > 0` ;
- absence de valeurs nulles ;
- `ingestion_time >= event_time`.

#### Résultat

```text
OK  mocks/silver_trades.parquet  (50,000 lignes, ~2372 Kio)
période   : 2025-01-01 00:00:00.873375+00:00 -> 2025-01-01 06:56:46.922213+00:00
symboles  : BNBUSDT=12,500, BTCUSDT=12,500, ETHUSDT=12,500, SOLUSDT=12,500
```

L'ancien mock a été sauvegardé avant remplacement :

```text
mocks/silver_trades_legacy.parquet
```

### 3.6. Problème Docker : image MinIO introuvable

Le premier lancement de l'environnement a échoué :

```text
pull access denied for minio/minio, repository does not exist
```

L'image officielle `minio/minio` n'est plus disponible sur Docker Hub. Un essai sur `quay.io/minio/minio` a renvoyé :

```text
401 Unauthorized
```

Solution : utiliser l'image locale compatible :

```text
bitnamilegacy/minio:latest
```

Le `docker-compose.yml` a été modifié en conséquence.

L'image Spark officielle a été téléchargée normalement :

```text
apache/spark:3.5.1
```

### 3.7. Écriture Delta via Spark et S3A

Un job Spark dédié a été créé :

```text
spark_jobs/upload_silver_mock.py
```

Il :

1. lit `/opt/mocks/silver_trades.parquet` ;
2. vérifie que le DataFrame n'est pas vide ;
3. écrit en Delta avec `mode("overwrite")` et `overwriteSchema=true` vers :
   `s3a://lakehouse/mock/silver/trades` ;
4. **relit** immédiatement la table Delta ;
5. compare le nombre de lignes relues au nombre de lignes lues.

Le job utilise `spark_jobs/common.py` pour la session Spark et la configuration S3A.

#### Configuration S3A ajoutée dans `common.py`

```python
.config("spark.hadoop.fs.s3a.endpoint", endpoint)
.config("spark.hadoop.fs.s3a.access.key", ...)
.config("spark.hadoop.fs.s3a.secret.key", ...)
.config("spark.hadoop.fs.s3a.path.style.access", "true")
.config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
.config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
.config("spark.hadoop.fs.s3a.aws.credentials.provider",
        "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
```

`path.style.access=true` est indispensable avec MinIO : le bucket est dans le chemin de l'URL, pas dans le nom d'hôte.

#### Dépendances Spark

Le conteneur `apache/spark:3.5.1` ne contient pas Delta ni le connecteur S3A. Le job a donc été lancé avec :

```text
io.delta:delta-spark_2.12:3.1.0
org.apache.hadoop:hadoop-aws:3.3.4
com.amazonaws:aws-java-sdk-bundle:1.12.262
```

et les configurations :

```text
spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension
spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog
```

#### Script d'automatisation

Un script PowerShell a été créé :

```text
scripts/step1_mock_to_minio.ps1
```

Il enchaîne :

1. vérification de Docker ;
2. démarrage de `minio`, `spark-master`, `spark-worker` ;
3. attente du healthcheck MinIO ;
4. création du bucket `lakehouse` ;
5. lancement de `spark-submit` avec les jars Delta/AWS ;
6. vérification du contenu Delta avec `mc`.

Commande :

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File scripts/step1_mock_to_minio.ps1
```

#### Résultat de l'écriture

```text
Source locale : /opt/mocks/silver_trades.parquet
Cible Delta   : s3a://lakehouse/mock/silver/trades
Lignes lues   : 50,000
OK Delta écrit et relu : 50,000 lignes
```

Contenu MinIO :

```text
_delta_log/00000000000000000000.json
part-00000-...-c000.snappy.parquet
```

Le log Delta confirme :

```json
"engineInfo": "Apache-Spark/3.5.1 Delta-Lake/3.1.0",
"operationMetrics": {
  "numFiles": "1",
  "numOutputRows": "50000",
  "numOutputBytes": "2079942"
}
```

### 3.8. Deuxième écriture Delta

Une relance du script a produit une seconde transaction :

```text
_delta_log/00000000000000000001.json
```

Elle contient un `add` du nouveau fichier Parquet et un `remove` de l'ancien. C'est le fonctionnement normal de Delta :

- les anciens fichiers peuvent rester physiquement dans le bucket ;
- seule la dernière version du `_delta_log` fait foi ;
- la table relue contient toujours **50 000 lignes** ;
- un `VACUUM` permettra plus tard de supprimer les fichiers obsolètes.

### 3.9. Incident `localhost:9000` / `localhost:9001`

Après le premier upload, deux comportements ont été signalés :

1. `http://localhost:9000` affichait un XML `AccessDenied` ;
2. `http://localhost:9001` ne chargeait pas.

#### Explication du port 9000

Le port **9000 est l'API S3**, pas l'interface web. Une requête navigateur non signée est refusée par MinIO :

```xml
<Error>
  <Code>AccessDenied</Code>
  <Message>Access Denied.</Message>
  <Resource>/</Resource>
</Error>
```

C'est **normal**. Le healthcheck, lui, répond bien :

```text
http://localhost:9000/minio/health/live → 200
```

Il ne faut donc pas ouvrir 9000 dans un navigateur pour vérifier MinIO.

#### Explication du port 9001

Le port 9001 était bien exposé par Docker, mais MinIO n'écoutait pas réellement dessus. L'entrypoint Bitnami lançait le serveur avec l'option console, sans que le port soit ouvert.

Diagnostic :

```text
connexion TCP acceptée par le proxy Docker
puis "Empty reply from server"
```

et à l'intérieur du conteneur :

```text
127.0.0.1:9001 → Connection refused
```

Correction dans `docker-compose.yml` : lancer directement le binaire MinIO, sans l'entrypoint Bitnami :

```yaml
entrypoint: ["/opt/bitnami/minio/bin/minio"]
command:
  ["server", "--address", ":9000", "--console-address", ":9001",
   "/bitnami/minio/data"]
user: "0:0"
```

Le `user: "0:0"` évite les problèmes de permission sur un volume Docker neuf.

Après recréation :

```text
console=200
api=200
```

Et les données Delta étaient toujours présentes.

---

## 4. Fichiers créés ou modifiés

### Fichiers créés

| Fichier | Rôle |
|---|---|
| `mocks/generate_silver_mock.py` | Génère les 50 000 trades au schéma exact |
| `mocks/silver_trades_legacy.parquet` | Sauvegarde de l'ancien mock |
| `spark_jobs/upload_silver_mock.py` | Écrit le mock local en Delta dans MinIO |
| `scripts/step1_mock_to_minio.ps1` | Automatise Docker + bucket + upload + vérification |
| `docs/STEP1_RUNBOOK.md` | Runbook opérationnel du Step 1 |
| `.env` | Configuration locale (non commité) |

### Fichiers modifiés

| Fichier | Modification |
|---|---|
| `mocks/silver_trades.parquet` | Remplacé par le nouveau mock 50 000 lignes |
| `contracts/schemas.md` | Silver aligné sur `quote_volume/event_time/ingestion_time` ; chemins `s3a://lakehouse/...` |
| `spark_jobs/common.py` | Config S3A complète + chemins `lakehouse` |
| `docker-compose.yml` | MinIO Bitnami + lancement direct binaire + console 9001 |
| `.env.example` | Topics `.raw` + symbole SOLUSDT |
| `README.md` | Quickstart pointe vers le nouveau générateur Silver |

### État Git

Aucun commit n'a été créé. Tous les changements sont dans le working tree, sur `main`.

Créer une branche dédiée avant de committer :

```powershell
git switch -c feat/m2-step1-mock-delta
git add mocks/generate_silver_mock.py spark_jobs/upload_silver_mock.py `
        scripts/step1_mock_to_minio.ps1 docs/STEP1_RUNBOOK.md `
        contracts/schemas.md docker-compose.yml spark_jobs/common.py `
        README.md .env.example mocks/silver_trades.parquet
git commit -m "feat(m2): mock Silver 50k + upload Delta MinIO + runbook Step 1"
```

Ne pas ajouter `.env` ni `mocks/silver_trades_legacy.parquet` sans décision d'équipe.

---

## 5. Architecture du flux réalisé

```text
mocks/generate_silver_mock.py
        │
        │  génère 50 000 lignes
        ▼
mocks/silver_trades.parquet
        │
        │  bind mount Docker : ./mocks → /opt/mocks
        ▼
spark_jobs/upload_silver_mock.py
        │
        │  Spark 3.5.1 + Delta 3.1.0 + hadoop-aws 3.3.4
        │  S3A, path-style, endpoint http://minio:9000
        ▼
s3a://lakehouse/mock/silver/trades
        │
        ├── _delta_log/00000000000000000000.json
        ├── _delta_log/00000000000000000001.json
        └── part-00000-...snappy.parquet
```

Ce chemin est **déjà** celui de l'intégration future :

```text
s3a://lakehouse/silver/trades
```

Il suffira de remplacer le mock par la vraie table Silver du Membre 1.

---

## 6. Vérifications effectuées

### 6.1. Schéma du Parquet local

```text
trade_id: int64 not null
symbol: string not null
price: decimal128(18, 8) not null
quantity: decimal128(18, 8) not null
quote_volume: decimal128(18, 8) not null
is_buyer_maker: bool not null
event_time: timestamp[us, tz=UTC] not null
ingestion_time: timestamp[us, tz=UTC] not null
```

### 6.2. Statistiques du mock

| Symbole | Lignes | Prix min | Prix max | Quantité médiane | Part `is_buyer_maker` |
|---|---:|---:|---:|---:|---:|
| BNBUSDT | 12 500 | 695,68 | 705,89 | 0,347 | 47,7 % |
| BTCUSDT | 12 500 | 95 787,47 | 98 194,39 | 0,00201 | 48,2 % |
| ETHUSDT | 12 500 | 3 241,01 | 3 301,53 | 0,0788 | 48,3 % |
| SOLUSDT | 12 500 | 186,55 | 192,13 | 1,611 | 47,6 % |

- `trade_id` uniques : **50 000** ;
- période : **2025-01-01 00:00:00 → 06:56:46 UTC**.

> Attention : `is_buyer_maker = true` signifie que l'acheteur est *maker* (le vendeur est
> l'agresseur). Ce n'est donc pas directement le « ratio d'achat » agressif ; Gold devra
> calculer `buy_sell_ratio` à partir de cette sémantique, par exemple en comptant les
> volumes où `is_buyer_maker = false` comme volume acheteur agressif.

### 6.3. Relecture Delta

```text
OK Delta écrit et relu : 50,000 lignes
```

### 6.4. Conteneurs

```text
projet-bigdata-binance-minio-1          Up    9000-9001
projet-bigdata-binance-spark-master-1   Up    7077, 8081
projet-bigdata-binance-spark-worker-1   Up
```

### 6.5. Endpoints

```text
http://localhost:9000/minio/health/live → 200
http://localhost:9001/                  → 200
http://localhost:8081/                  → 200
```

---

## 7. Problèmes rencontrés et solutions

| Problème | Cause | Solution |
|---|---|---|
| `Win32 5` sur le workspace | permissions NTFS incomplètes | réparation ACL + accès complet |
| Docker API inaccessible | Docker Desktop arrêté | démarrage du moteur |
| `pull access denied minio/minio` | image retirée de Docker Hub | image `bitnamilegacy/minio` |
| `quay.io/minio/minio` → 401 | accès registre refusé | repli Bitnami local |
| `timestamp[ns]` → `timestamp[us]` | perte de précision PyArrow | `.dt.as_unit("us")` |
| Console 9001 vide | entrypoint Bitnami | binaire MinIO lancé directement |
| `AccessDenied` sur 9000 | API S3 non signée | comportement normal, utiliser 9001 |

---

## 8. Décisions techniques et points à valider avec l'équipe

### 8.1. Schéma Silver

Le contrat du repo a été aligné sur le schéma demandé :

```text
trade_id, symbol, price, quantity, quote_volume,
is_buyer_maker, event_time, ingestion_time
```

**Mais les jobs existants n'ont pas encore été adaptés :**

- `spark_jobs/build_gold_metrics.py` utilise encore `trade_time` ;
- `spark_jobs/bronze_to_silver.py` produit encore `quote_qty`, `trade_time`, `ingestion_ts` ;
- `spark_jobs/train_ml_model.py` et `batch_inference.py` dépendent de Gold.

Il faut donc **trancher officiellement avec le Membre 1** avant de lancer Gold sur le nouveau mock.

### 8.2. Chemins MinIO

Les chemins par défaut de `common.py` ont été alignés sur :

```text
s3a://lakehouse/bronze/trades
s3a://lakehouse/silver/trades
s3a://lakehouse/gold/metrics_1m
s3a://lakehouse/gold/predictions
```

Le mock est dans un chemin séparé :

```text
s3a://lakehouse/mock/silver/trades
```

### 8.3. `spark-thrift` absent

Le `docker-compose.yml` ne contient **aucun service `spark-thrift`**.  
C'est un blocage pour la suite « Cube Spark SQL / Thrift Server » : il faudra ajouter un service qui lance `HiveThriftServer2` avec les jars Delta et les mêmes configurations S3A.

### 8.4. MLflow non démarré

Le service existe dans le compose, mais il appartient au profil `mlops` et n'a pas été lancé pour le Step 1. C'est normal : l'objectif était uniquement le mock et Delta.

### 8.5. Image MinIO de repli

`bitnamilegacy/minio` est une image de secours. Pour un projet académique local, c'est acceptable. Pour une démo reproductible, il faudra soit :

- figer une image MinIO disponible et documentée ;
- soit conserver un tag précis plutôt que `latest`.

---

## 9. Ce que le Step 1 permet de comprendre

### 9.1. Un mock n'est pas une donnée métier

Le mock sert à **tester le contrat** et à développer Gold/ML sans dépendre de NiFi, Kafka ou du Membre 1. Ses distributions sont réalistes, mais ce n'est pas un historique Binance réel.

### 9.2. Delta Lake n'est pas « du Parquet dans un dossier »

Un dossier Parquet seul n'a pas :

- de transaction log ;
- de schéma versionné ;
- de time travel ;
- de garanties ACID.

Delta ajoute `_delta_log/`. C'est ce qui permet :

- les mises à jour concurrentes ;
- le rejeu ;
- l'audit ;
- le `VACUUM`.

### 9.3. S3A est le pont entre Spark et MinIO

Spark ne connaît pas MinIO nativement. Il utilise le connecteur Hadoop `hadoop-aws` et le schéma `s3a://`. Les options importantes sont :

- `fs.s3a.endpoint` : URL de MinIO ;
- `fs.s3a.path.style.access` : obligatoire avec MinIO ;
- les clés d'accès ;
- `hadoop-aws` + `aws-java-sdk-bundle`.

### 9.4. Le débit du mock est un choix de conception

Avec un trade toutes les 2 secondes, on obtient environ 30 trades par minute et par symbole. C'est assez pour :

- construire des bougies 1 min ;
- calculer VWAP, volume buy/sell, volatilité ;
- entraîner un modèle sur quelques centaines de minutes.

Un flux Binance réel aurait été trop rapide pour un petit mock de 50 000 lignes.

### 9.5. `overwrite` est idempotent, mais pas sans conséquence

Chaque relance crée une nouvelle transaction Delta. Les anciens fichiers restent jusqu'à `VACUUM`. Pour un environnement de dev, c'est acceptable. Pour la prod, il faudrait :

- un `MERGE` ou un `append` ;
- une politique de rétention ;
- un `VACUUM` planifié avec précaution.

---

## 10. Reproduire le Step 1 de zéro

```powershell
# 1. Se placer dans le projet
cd "D:\EMSI-RelatedGeneralFiles-S9\Processus Décisionnel en Big Data\project Data"

# 2. Vérifier Docker
docker info --format "{{.ServerVersion}} {{.OSType}}"

# 3. Générer le mock
python mocks/generate_silver_mock.py

# 4. Lancer MinIO + Spark + upload Delta
powershell.exe -NoProfile -ExecutionPolicy Bypass -File scripts/step1_mock_to_minio.ps1

# 5. Vérifier la console
start http://localhost:9001
```

Identifiants console :

```text
minioadmin / minioadmin123
```

Chemin :

```text
lakehouse/mock/silver/trades
```

---

## 11. Limites et précautions

- **Ne pas ouvrir `http://localhost:9000` dans un navigateur** : c'est l'API S3, pas la console.
- **Ne pas relancer `mocks/generate_mocks.py`** pour Silver : il réécrirait l'ancien schéma.
- **Ne pas lancer `build_gold_metrics.py` tel quel** : il utilise encore `trade_time`.
- **Ne pas commiter `.env`** : il contient les identifiants MinIO.
- **Ne pas considérer `mocks/silver_trades_legacy.parquet` comme la vérité** : c'est une sauvegarde.
- **Les jobs Spark téléchargent les jars à chaque `spark-submit`** : le cache Ivy est dans le conteneur éphémère. Pour accélérer, il faudra construire une image Spark dédiée avec les jars déjà présents.
- **`spark-thrift` n'existe pas encore** dans le compose.
- **MLflow n'est pas lancé** pour l'instant.

---

## 12. Prochaines étapes recommandées

### Étape immédiate — 30 min

1. Créer une branche Git :
   ```powershell
   git switch -c feat/m2-step1-mock-delta
   ```
2. Commiter le Step 1.
3. Faire relire par un autre membre, notamment le schéma.

### Étape suivante — Gold

1. Adapter `build_gold_metrics.py` :
   - `trade_time` → `event_time` ;
   - `quote_qty` → `quote_volume` ;
   - conserver `quantity`, `is_buyer_maker`.
2. Tester en local :
   ```powershell
   $env:USE_MOCKS = "1"
   ```
3. Ajouter les fenêtres 1 min et 5 min, VWAP, buy/sell ratio, volatilité réalisée.
4. Écrire vers :
   ```text
   s3a://lakehouse/gold/metrics_1m
   s3a://lakehouse/gold/metrics_5m
   ```
5. Vérifier avec Spark SQL.

### Étape suivante — Cube et MLOps

1. Ajouter `spark-thrift` au compose.
2. Brancher Superset sur le Thrift Server.
3. Adapter le feature engineering (lags, SMA/EMA, RSI).
4. Remplacer le split aléatoire par un **split chronologique**.
5. Intégrer MLflow et écrire `gold.ml_predictions`.

---

## 13. Glossaire

| Terme | Définition |
|---|---|
| **Bronze** | Données brutes ingérées, sans altération métier |
| **Silver** | Données nettoyées, typées, dédupliquées |
| **Gold** | Agrégats métier prêts pour l'analytique et le ML |
| **Delta Lake** | Format de table ACID au-dessus de Parquet |
| **`_delta_log`** | Journal des transactions Delta |
| **S3A** | Connecteur Hadoop vers S3/MinIO |
| **MinIO** | Stockage objet compatible S3 |
| **Spark Thrift Server** | Serveur SQL ODBC/JDBC au-dessus de Spark SQL |
| **MLflow** | Suivi d'expériences et versioning de modèles |
| **VWAP** | Volume Weighted Average Price |
| **Kappa** | Architecture où le streaming est la source principale, avec rejeu |
| **RGPD** | Règlement européen sur la protection des données |

---

## 14. Conclusion

Le Step 1 est **fonctionnel et vérifié** :

- le mock respecte le schéma demandé ;
- il est lisible localement ;
- il est écrit en Delta dans MinIO via S3A ;
- il est relu par Spark sans perte ;
- la console MinIO est accessible ;
- les incidents Docker, permissions Windows et console 9001 ont été traités.

La suite dépend maintenant de deux décisions d'équipe :

1. **figer le schéma Silver** (`quote_volume/event_time/ingestion_time`) ;
2. **adapter les jobs Gold existants** avant de les exécuter sur le nouveau mock.
