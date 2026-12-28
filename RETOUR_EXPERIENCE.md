# Retour d'expérience — ce qui a été fait et ce qui a coincé

**Projet** : Crypto Market Analytics & Prediction (Binance)  
**Période couverte** : Step 0 (cadrage), Step 1 (mock + Delta) et Step 2 (Gold)  
**Dernière mise à jour** : 21 décembre 2026

Ce document raconte **le chemin réellement parcouru** : ce qui a été construit, dans
quel ordre, les erreurs rencontrées, comment elles ont été résolues et ce qu'il reste à
faire. Il complète :

- [PROJET_VUE_GENERALE.md](PROJET_VUE_GENERALE.md) — la vision d'ensemble ;
- [PROJET_EXPLICATION_DETAILLEE.md](PROJET_EXPLICATION_DETAILLEE.md) — la technique ;
- [COMPTE_RENDU_STEP1.md](COMPTE_RENDU_STEP1.md) — le détail du Step 1.

---

## 1. Point de départ

Le dépôt contenait un squelette :

```text
docker-compose.yml
contracts/schemas.md
mocks/generate_mocks.py
spark_jobs/
  bronze_to_silver.py
  build_gold_metrics.py
  train_ml_model.py
  batch_inference.py
airflow/dags/pipeline_dag.py
```

Problèmes immédiats :

1. **pas de fichier `.env`** ;
2. **Docker Desktop arrêté** ;
3. **le schéma Silver du dépôt n'était pas celui demandé** :

   ```text
   Dépôt   : quote_qty, trade_time, ingestion_ts
   Demande : quote_volume, event_time, ingestion_time
   ```

4. les jobs Gold/ML existants utilisaient les anciens noms ;
5. aucun mock au nouveau schéma ;
6. `spark-thrift`, Prometheus et OpenMetadata absents du compose ;
7. les images `minio/minio` n'étaient plus accessibles.

---

## 2. Chronologie des réalisations

### 2.1. Step 0 — cadrage

Le cadrage a fixé :

- le cas métier : prédire la direction/volatilité à court terme ;
- les 4 paires : BTCUSDT, ETHUSDT, BNBUSDT, SOLUSDT ;
- l'architecture Kappa + Médaillon ;
- la séparation des rôles ;
- la source temps réel (WebSocket Binance) et batch (`data.binance.vision`) ;
- la nécessité de démontrer un rejeu Kafka.

Cette étape a produit les documents de vision et de détail, ainsi que le plan
d'implémentation.

### 2.2. Step 1 — mock et Delta

#### Ce qui a été fait

1. Création de `mocks/generate_silver_mock.py`.
2. Génération de 50 000 trades (12 500 par symbole).
3. Schéma exact :
   - `trade_id` long ;
   - `symbol` string ;
   - `price`, `quantity`, `quote_volume` decimal(18,8) ;
   - `is_buyer_maker` boolean ;
   - `event_time`, `ingestion_time` timestamp UTC.
4. Sauvegarde de l'ancien mock dans `mocks/silver_trades_legacy.parquet`.
5. Création de `spark_jobs/upload_silver_mock.py`.
6. Création de `scripts/step1_mock_to_minio.ps1`.
7. Écriture Delta dans `s3a://lakehouse/mock/silver/trades`.
8. Relecture Spark : 50 000 lignes.
9. Mise à jour de `contracts/schemas.md`, `common.py`, `.env.example`, `README.md`.

#### Preuves

- fichier local de 2,4 Mo ;
- `_delta_log` présent ;
- 50 000 lignes relues depuis MinIO ;
- 4 symboles, 12 500 lignes chacun.

#### Ce qui a été appris

- Delta ≠ Parquet : sans `_delta_log`, ce n'est pas une table Delta.
- S3A exige `path.style.access=true` avec MinIO.
- Les images officielles MinIO ne sont plus accessibles ; il faut un repli.
- La génération de mock doit être **validée par le code**, pas seulement regardée.

### 2.3. Step 2 — Gold

#### Ce qui a été fait

1. Réécriture complète de `spark_jobs/build_gold_metrics.py`.
2. Ajout des arguments :
   - `--input-path` ;
   - `--mode stream|reprocess` ;
   - `--output-1m`, `--output-5m` ;
   - `--checkpoint-root`, `--watermark`, `--trigger`, `--once`, `--input-format`.
3. Agrégation 1 min et 5 min :
   - OHLC ;
   - volumes ;
   - VWAP ;
   - buy/sell ;
   - ratio ;
   - volatilité ;
   - `trade_count`.
4. `open_price`/`close_price` déterministes via `min_by`/`max_by` sur
   `(event_time, trade_id)`.
5. Watermark 2 minutes en streaming.
6. Écriture Delta partitionnée par `symbol`.
7. Création de `scripts/run_gold.ps1` avec cache Ivy persistant.
8. Validation par Spark SQL.
9. Documentation : `docs/TECHNOLOGIES.md`, `docs/STEP2_GOLD.md`.

#### Résultats

| Test | Résultat |
|---|---|
| Trades lus | 50 000 |
| Lignes 1 min | 1 656 |
| Lignes 5 min | 333 |
| Somme `trade_count` 1 min | 50 000 |
| Violations OHLC | 0 |
| Violations volume | 0 |
| Violations VWAP | 0 |
| Fenêtres 5 min incorrectes | 0 |
| Test streaming `--once` 1 min | 1 651 lignes / 49 868 trades |
| Test streaming `--once` 5 min | 328 lignes / 49 558 trades |

L'écart streaming/reprocess est dû au watermark : les dernières minutes ne sont pas
encore validées.

### 2.4. Step 3 — Gold 1 h, carnet d'ordres, Cube, ML et inférence

Cette étape correspond au périmètre M2 mis à jour : MLflow et Airflow sont laissés à M3.

#### Ce qui a été ajouté

1. fenêtre **1 h** (`market_metrics_1h`, `volatility_1h`) ;
2. mock depth (`mocks/generate_depth_mock.py`) et contrat Silver depth ;
3. jointure Gold avec le carnet : `order_book_imbalance`, `spread`, `mid_price` ;
4. service `spark-thrift` et image Spark personnalisée `lakehouse-spark:3.5.1`
   (Delta + hadoop-aws + AWS SDK + numpy) ;
5. `spark_jobs/build_features.py` : rendements, SMA/EMA, RSI, volume, label t+5 ;
6. `spark_jobs/train_ml_model.py` : split chronologique, GBT/RF, évaluation, backtest ;
7. `spark_jobs/batch_inference.py` : `gold.ml_predictions` ;
8. `scripts/run_ml_pipeline.ps1` et `scripts/upload_depth_mock.ps1`.

#### Résultats

| Élément | Résultat |
|---|---|
| Lignes Gold 1 h | 28 |
| Snapshots depth | 9 928 |
| Lignes features | 1 656 |
| Lignes avec label | 1 636 |
| Split train / val / test | 1 128 / 240 / 232 |
| GBT AUC validation / test | 0,7955 / 0,7434 |
| RF AUC validation / test | 0,8168 / 0,7853 |
| GBT backtest | +1,4734 % (buy & hold +0,4157 %), 23 trades |
| Prédictions | 1 600 lignes |
| Thrift | requête Gold 5 min OK : 333 lignes |

#### Ce qui a été compris

- un join stream-stream entre deux agrégats exige un watermark sur la clé de jointure :
  on a ajouté un watermark sur `window_end` ;
- le Thrift Server a besoin des jars Delta/S3A dans le classpath **système** de l'image,
  sinon le driver ne trouve pas `DeltaCatalog` ou l'exécuteur ne trouve pas `S3AFileSystem` ;
- `start-thriftserver.sh` démarre un daemon : dans un conteneur, il faut lancer
  `HiveThriftServer2` au premier plan ;
- PySpark MLlib a besoin de `numpy` ;
- `pyspark.ml.functions.vector_to_array` importe `pandas` : on a utilisé une UDF pour
  extraire la probabilité sans ajouter cette dépendance.

### 2.5. Step 4 — intégration M1/M3 et gouvernance

#### Intégration

- fusion de `feature/bronze-silver-pipeline` (M1) et `feature/loubna-infrastructure` (M3) dans `integration/m1-m2-m3` ;
- conservation de Spark 3.5.1, ajout des connecteurs Kafka ;
- adaptation de Bronze/Silver au contrat M2 et à Delta ;
- Airflow Dockerfile basé sur l'image Spark du projet ;
- DAG M2 réécrit et DAG gouvernance ajouté ;
- test réel Kafka → Bronze → Silver avec un trade, puis nettoyage.

#### Gouvernance

- catalogue de 15 datasets, lignage de 37 edges ;
- 26 contrôles qualité ;
- RBAC MinIO avec 5 comptes ;
- PIA RGPD, politique de rétention, VACUUM ;
- DAGs `binance_governance` et `binance_pipeline` exécutés avec succès dans Airflow.

#### Cas qualité marquant

Le contrôle `mock_silver_quote_consistent` a détecté 49 847 incohérences :
le générateur calculait le notionnel avant d'arrondir prix et quantité.
Correction du générateur, régénération des mocks, Gold et ML, puis contrôle à 0.

### 2.6. Step 5 — MLOps, Superset et monitoring

- MLflow persistant (SQLite + volume d'artefacts) : `spark_jobs/log_mlflow.py` enregistre
  le dernier run et le modèle `binance_direction_gbt` dans le Model Registry ;
- tâche `log_mlflow` ajoutée au DAG `binance_pipeline` ;
- RBAC utilisé pour les scripts M2 (`-UseRbac`) : Gold avec `etl`, ML avec `mlops` ;
- Superset : base Superset initialisée, connexion Spark Thrift, dataset virtuel Gold 5 min,
  chart et dashboard `Binance - Gold et predictions` ;
- Prometheus + cAdvisor + Kafka Exporter + Grafana : dashboard `binance-platform` provisionné ;
- DAGs Airflow : `binance_governance` et `binance_pipeline` exécutés avec succès.

Les difficultés associées sont décrites aux sections 3.14 à 3.19.

### 2.7. Step 6 — validation NiFi en conditions réelles

Le flux NiFi a été importé dans le groupe `Binance_Ingestion`, corrigé et exécuté :

- 2 processeurs : `ConnectWebSocket` → `PublishKafka_2_6` ;
- 2 services : `StandardRestrictedSSLContextService` et `JettyWebSocketClient` ;
- 4 paires Binance en `@trade` ;
- topic `binance.trades.raw`, `acks=all` ;
- JSON combiné Binance (`stream` + `data`) conservé en Bronze et décodé par Silver.

Résultat mesuré le 22/12/2026 :

- 35 814 messages dans Kafka ;
- 35 814 lignes Bronze ;
- 35 814 lignes Silver, 4 symboles ;
- Gold dédié : 28 lignes 1 min, 12 lignes 5 min, 4 lignes 1 h ;
- plage d'événements : 14:42:20 → 14:50:31.

Le flux est arrêté après validation pour éviter de remplir le disque ; il se
redémarre avec `scripts/nifi_flow.ps1` et les consommateurs avec
`scripts/realtime_consumers.ps1`.

Documentation : [docs/NIFI.md](docs/NIFI.md).

### 2.8. Step 7 — modèle réel v2 corrigé

Le premier run réel du 27/12 (60 jours, accuracy 70,92 %, AUC 0,7879) était
**invalide** : la jointure du label sélectionnait `close(t-5)` au lieu de
`close(t+5)`. La feature `return_5m`, connue au temps `t`, prédisait donc le
label inversé avec une AUC univariée de 0,99998. Le bug a été corrigé dans
`build_features.py` et `build_features_v2.py`.

Un second run, propre, a été exécuté le 28/12 :

- **180 jours** de klines Binance (4 paires, 1 036 800 lignes) ;
- 54 features v2 (prix, volume, volatilité, momentum, cross-asset, calendrier) ;
- **walk-forward 3 folds** de 20 jours avec purge de 5 minutes ;
- test final de **30 jours** jamais utilisé pour les choix ;
- configs comparées : GBT base12, GBT v2 50 arbres, GBT v2 profond.

Résultats honnêtes du modèle retenu `gbt_v2_50` :

- accuracy test : **0,5173** ;
- ROC AUC test : **0,5237** ;
- F1 test : 0,4951 ;
- baseline majoritaire : 0,5156 ;
- backtest corrigé : **-56,70 %** contre -14,06 % pour le buy & hold.

Le signal est donc très faible et le modèle n'est pas exploitable en trading.
Les modèles précédents sont marqués `INVALID_LABEL_LEAKAGE` dans MLflow.

Rapport détaillé :
[docs/REAL_MODEL_TRAINING_REPORT.md](docs/REAL_MODEL_TRAINING_REPORT.md).
Vue générale :
[docs/RAPPORT_GENERAL_ENTRAINEMENT_REEL.md](docs/RAPPORT_GENERAL_ENTRAINEMENT_REEL.md).

Leçon : une petite erreur de jointure temporelle peut créer une apparence de
performance spectaculaire. Toujours vérifier une ligne de label à la main et
calculer l'AUC univariée des features candidates.

### 2.9. Step 8 — modèle de risque de volatilité

La direction à 5 minutes restant proche du hasard, l'objectif a été déplacé vers
un problème réellement prévisible : la volatilité des 15 prochaines minutes.

Cible :

```text
future_vol_15m = stddev des 15 prochains log-rendements 1 minute
label haute volatilité = future_vol_15m > 75e percentile du train
```

Protocole : 3 folds walk-forward, purge de 15 minutes, test final de 30 jours.
Le modèle `risk_gbt_50` est retenu.

Résultats test :

- AUC **0,8611** ;
- accuracy **77,57 %** ;
- F1 **0,7872** ;
- précision **82,53 %** ;
- rappel **75,25 %** ;
- balanced accuracy 77,83 % ;
- baseline persistance : AUC moyenne validation 0,8506, contre 0,8889 pour le GBT.

Le modèle est enregistré dans MLflow sous `binance_risk_volatility_gbt` version 1.
Il sert au dimensionnement des positions et à la gestion du risque ; ce n'est
pas un modèle de direction.

Documentation :
[docs/RISK_MODEL_TECHNICAL_REPORT.md](docs/RISK_MODEL_TECHNICAL_REPORT.md) et
[docs/RISK_MODEL_GENERAL_REPORT.md](docs/RISK_MODEL_GENERAL_REPORT.md).

---

## 3. Problèmes rencontrés

### 3.1. Permissions Windows sur le workspace

**Symptôme**

```text
windows-acl workspace grant failed: Win32Error: SetNamedSecurityInfoW failed (Win32 5)
```

**Cause**

Le dossier du projet n'avait pas les droits nécessaires (`WRITE_OWNER`) pour que le bac
à sable prépare ses autorisations.

**Solution**

- diagnostic et réparation avec l'outil ACL du bac à sable ;
- sauvegarde des permissions dans `..\acl-recovery\` ;
- ajout de `FullControl` pour l'utilisateur courant ;
- la session a ensuite été passée en accès complet.

**Leçon**

Sur Windows, un projet lu/écrit par un agent ou un conteneur peut être bloqué par les
ACL du dossier, pas par le code.

---

### 3.2. Docker API inaccessible

**Symptôme**

```text
failed to connect to the docker API ...
```

**Cause**

Docker Desktop n'était pas démarré.

**Solution**

```powershell
Start-Process 'C:\Users\loukh\AppData\Local\Programs\DockerDesktop\Docker Desktop.exe'
```

Attendre que `docker info` réponde.

**Leçon**

Toujours vérifier `docker info` avant de lancer Compose.

---

### 3.3. Image `minio/minio` introuvable

**Symptôme**

```text
pull access denied for minio/minio, repository does not exist
```

**Cause**

L'image officielle n'est plus publiée sur Docker Hub.

**Tentative**

`quay.io/minio/minio` a renvoyé `401 Unauthorized`.

**Solution**

Utiliser l'image locale :

```text
bitnamilegacy/minio:latest
```

et adapter le compose.

**Leçon**

Ne pas supposer qu'une image `latest` existe encore. Épingler une version et documenter
le registre.

---

### 3.4. Console MinIO sur 9001 qui ne répond pas

**Symptôme**

- le port 9001 acceptait la connexion TCP ;
- puis renvoyait `Empty reply from server` ;
- à l'intérieur du conteneur, `9001` refusait la connexion.

**Cause**

L'entrypoint Bitnami lançait MinIO sans que la console écoute réellement.

**Diagnostic**

```text
Processus : minio server --console-address :9001 ...
Sockets   : seul 9000 était en écoute
```

**Solution**

Lancer directement le binaire MinIO :

```yaml
entrypoint: ["/opt/bitnami/minio/bin/minio"]
command:
  ["server", "--address", ":9000", "--console-address", ":9001",
   "/bitnami/minio/data"]
user: "0:0"
```

**Leçon**

Un port publié par Docker n'est pas forcément un port réellement écouté dans le
conteneur. Vérifier avec `curl` et les sockets.

---

### 3.5. `AccessDenied` sur `localhost:9000`

**Symptôme**

Le navigateur affiche :

```xml
<Error>
  <Code>AccessDenied</Code>
  <Message>Access Denied.</Message>
</Error>
```

**Cause**

Le port 9000 est l'API S3, pas la console. Une requête non signée est refusée.

**Solution**

- utiliser `http://localhost:9001` pour la console ;
- vérifier l'API avec :

```powershell
curl.exe -s -o NUL -w "%{http_code}`n" http://localhost:9000/minio/health/live
```

**Leçon**

Ce n'était pas un bug. Le vrai bug était le port 9001.

---

### 3.6. Erreur de précision PyArrow

**Symptôme**

```text
Casting from timestamp[ns] to timestamp[us, tz=UTC] would lose data
```

**Cause**

Pandas produisait des timestamps en nanosecondes, le schéma cible était en
microsecondes.

**Solution**

```python
df["event_time"].dt.tz_convert("UTC").dt.as_unit("us")
```

**Leçon**

Les types doivent être fixés explicitement. Un cast implicite peut échouer ou perdre
des informations.

---

### 3.7. Cache Ivy impossible à écrire

**Symptôme**

```text
FileNotFoundException: /tmp/.ivy2/cache/resolved-...
```

**Cause**

Le volume Docker `spark-ivy` était vide et appartenait à root, alors que Spark tourne
avec l'utilisateur 185.

**Solution**

Initialiser le volume :

```powershell
docker run --rm -v spark-ivy:/tmp/.ivy2 --user 0:0 --entrypoint /bin/sh apache/spark:3.5.1 `
  -c "mkdir -p /tmp/.ivy2/cache /tmp/.ivy2/jars && chown -R 185:185 /tmp/.ivy2"
```

Le script `run_gold.ps1` le fait automatiquement.

**Leçon**

Un volume nommé n'a pas les permissions de l'image. Il faut le préparer.

---

### 3.8. Docker Desktop bloqué

**Symptôme**

`docker ps` et `docker info` ne répondaient plus.

**Cause**

Le moteur Docker/WSL était dans un état bloqué.

**Solution**

- redémarrer Docker Desktop ;
- redémarrer les conteneurs :

```powershell
docker compose --profile core up -d minio spark-master spark-worker
```

**Leçon**

Prévoir un script de redémarrage et ne pas paniquer : les volumes persistent.

---

### 3.9. Schéma du dépôt différent du schéma demandé

**Symptôme**

Les jobs existants utilisaient :

```text
trade_time, quote_qty, ingestion_ts
```

alors que le mock utilisait :

```text
event_time, quote_volume, ingestion_time
```

**Solution**

- mise à jour du contrat et du mock ;
- `build_gold_metrics.py` adapté ;
- `common.py` aligné ;
- `bronze_to_silver.py` reste à adapter (le reste du périmètre M2 l'a été depuis).

**Leçon**

Le contrat doit être **figé et testé** avant de développer plusieurs couches en
parallèle. Un renommage de colonne casse toute la chaîne.

---

### 3.10. Dernières minutes manquantes en streaming

**Symptôme**

Le test `--once` produit 1 651 lignes au lieu de 1 656.

**Cause**

Le watermark de 2 minutes retarde l'émission des fenêtres. Les dernières fenêtres ne
sont pas encore fermées.

**Solution**

- accepter ce comportement en streaming ;
- utiliser `--mode reprocess` pour un snapshot complet ;
- attendre les micro-batches suivants en continu.

**Leçon**

Un résultat streaming n'est pas comparable à un batch à la seconde près. Il faut
comprendre le watermark avant de conclure à une perte de données.

---

### 3.11. Join stream-stream refusé

**Symptôme**

```text
Stream-stream LeftOuter join ... is not supported without a watermark in the join keys
```

**Cause**

Le join entre l'agrégat des trades et l'agrégat du carnet portait sur
`(symbol, window_start, window_end)`, alors que le watermark était sur `event_time`.

**Solution**

Ajouter un watermark sur `window_end` des deux côtés avant le join. Le batch
et le streaming produisent maintenant le même schéma.

**Leçon**

Un join entre deux flux agrégés est une opération stateful : Spark exige des
garanties sur les clés et les fenêtres.

---

### 3.12. Thrift Server : daemon qui s'arrête et jars introuvables

**Symptômes**

1. le conteneur sortait immédiatement avec `start-thriftserver.sh` ;
2. le driver ne trouvait pas `DeltaCatalog` ;
3. l'exécuteur ne trouvait pas `S3AFileSystem`.

**Causes**

- `start-thriftserver.sh` lance un daemon et rend la main ;
- les jars téléchargés via `--packages` n'étaient pas visibles par le classloader
  du serveur ;
- le worker utilisait encore l'image Spark standard sans jars S3A.

**Solution**

- lancer `HiveThriftServer2` au premier plan avec `spark-submit` ;
- construire une image `lakehouse-spark:3.5.1` avec les jars dans `/opt/spark/jars` ;
- utiliser cette image pour le master, le worker et le Thrift Server.

**Leçon**

Un serveur SQL long-running a besoin que driver et exécuteurs partagent les mêmes
dépendances. Les packs Ivy du driver ne suffisent pas toujours.

---

### 3.13. NumPy et pandas absents de l'image Spark

**Symptôme**

```text
ModuleNotFoundError: No module named 'numpy'
ModuleNotFoundError: No module named 'pandas'
```

**Cause**

L'image `apache/spark` ne contient ni NumPy ni pandas. PySpark MLlib exige NumPy ;
`pyspark.ml.functions.vector_to_array` importe pandas.

**Solution**

- installer NumPy dans l'image personnalisée ;
- extraire la probabilité avec une UDF Python, sans pandas.

**Leçon**

Une image Spark « nue » n'est pas un environnement ML prêt à l'emploi.

---

### 3.14. DAG Airflow bloqué par le Spark Thrift Server

**Symptôme**

`airflow dags test binance_governance` restait bloqué plus de 10 minutes.
Le job `data_quality` était enregistré sur le master Spark mais aucun executor
n'était lancé.

**Cause**

Le Spark Thrift Server occupait les 12 cœurs du worker (`Cores in use: 12 / 12`).
Les jobs Airflow attendaient indéfiniment des ressources.

**Solution**

Ajout de `--conf spark.cores.max=2` au service `spark-thrift`, recréation du
service, puis nouvelle exécution des DAGs.

**Résultat**

- `binance_governance` : SUCCESS ;
- `binance_pipeline` : SUCCESS (Gold → features → entraînement → MLflow → inférence).

**Leçon**

Un service permanent de type Thrift Server doit être limité en ressources pour
ne pas affamer les jobs batch orchestrés.

---

### 3.15. MLflow : PermissionError sur `/mlflow`

**Symptôme**

`mlflow.spark.log_model` échouait avec :

```text
PermissionError: [Errno 13] Permission denied: '/mlflow/artifacts/...'
```

**Cause**

Le serveur MLflow tournait en root et créait les artefacts root, tandis que la
tâche Airflow tournait avec l'UID 50000 et le même volume monté.

**Solution**

- exécuter MLflow avec `user: "50000:0"` ;
- chown du volume `mlflow-data` vers `50000:0` ;
- partager le volume `/mlflow` entre MLflow et Airflow.

**Résultat**

Le modèle `binance_direction_gbt` est enregistré dans le Model Registry et les
versions sont créées.

---

### 3.16. RBAC mlops : écriture du modèle refusée

**Symptôme**

Le pipeline ML avec `-UseRbac` échouait à la sauvegarde du modèle :

```text
AmazonS3Exception: Forbidden (403) ... s3a://lakehouse/models/gbt_v1
```

**Cause**

La politique `ml-rw` autorisait `PutObject`/`DeleteObject` sur `models/*` mais
pas `GetObject` ; Spark vérifie l'existence du chemin avant d'écrire.

**Solution**

Ajouter `arn:aws:s3:::lakehouse/models/*` à `s3:GetObject` dans `ml-rw.json`,
puis recréer la politique.

**Résultat**

`run_ml_pipeline.ps1 -UseRbac` écrit features, modèle, runs et prédictions avec
le compte `mlops`.

---

### 3.17. Superset API : jeton CSRF manquant

**Symptôme**

La création de la connexion Spark Thrift via l'API renvoyait :

```text
The CSRF session token is missing
```

**Cause**

Le jeton CSRF est lié à la session Flask ; il faut conserver le cookie de
session entre le login et l'appel API.

**Solution**

Utiliser une `WebSession` PowerShell pour le login, récupérer
`/api/v1/security/csrf_token/` avec cette session, puis envoyer l'en-tête
`X-CSRFToken`.

**Résultat**

- connexion Superset → Spark Thrift : OK ;
- dataset virtuel Gold 5 min créé ;
- chart et dashboard créés.

---

### 3.18. NiFi : services invalides après import du template

**Symptôme**

Après import du template, le groupe contenait 1 processeur invalide et aucun
service actif. Les références pointaient vers des services désactivés ; le
service SSL avait des propriétés optionnelles vides (`Keystore Type`, `proxy-port`,
etc.) et aucun mot de passe de truststore.

**Cause**

Le template exporté ne contenait pas les services effectivement créés ou leurs
valeurs sensibles. NiFi refuse un service SSL avec un `Keystore Type` vide et un
mot de passe de truststore absent.

**Solution**

- recréer `StandardRestrictedSSLContextService` et `JettyWebSocketClient` via l'API ;
- utiliser `/opt/java/openjdk/lib/security/cacerts` (JKS, mot de passe `changeit`) ;
- supprimer les propriétés optionnelles vides (mettre `null`) ;
- reconnecter `ConnectWebSocket` au nouveau service ;
- passer `acks=all`, démarrer les processeurs, exporter le flux corrigé vers
  `nifi/NiFi_Flow.json`.

**Résultat**

Le flux importé et exécuté produit des messages réels dans Kafka.

---

### 3.19. NiFi envoie une enveloppe JSON combinée

**Constat**

Avec `/stream?streams=...`, un message NiFi ressemble à :

```json
{"stream":"solusdt@trade","data":{"e":"trade","s":"SOLUSDT",...}}
```

et non à l'objet `trade` plat.

**Traitement**

Bronze conserve le JSON brut. Silver décode déjà l'enveloppe `envelope.data` et
conserve aussi le fallback `flat` pour l'ancien format. Aucun changement de code
n'a été nécessaire.

**Leçon**

Un contrat d'ingestion doit être testé avec le format réellement produit par le
producteur, pas seulement avec le payload simplifié du mock.

---

## 4. Ce que le dépôt contient aujourd'hui

| Élément | État |
|---|---|
| `mocks/generate_silver_mock.py` | opérationnel |
| `mocks/silver_trades.parquet` | 50 000 lignes |
| `mocks/generate_depth_mock.py` | opérationnel |
| `mocks/silver_depth.parquet` | 9 928 snapshots |
| `spark_jobs/upload_silver_mock.py` | opérationnel |
| `spark_jobs/upload_depth_mock.py` | opérationnel |
| `scripts/step1_mock_to_minio.ps1` | opérationnel |
| `spark_jobs/build_gold_metrics.py` | opérationnel (1 min / 5 min / 1 h + carnet) |
| `scripts/run_gold.ps1` | opérationnel |
| `scripts/run_ml_pipeline.ps1` | opérationnel |
| `spark_jobs/common.py` | config S3A + chemins |
| `contracts/schemas.md` | Silver + Gold mis à jour |
| `docker/spark/Dockerfile` | image `lakehouse-spark:3.5.1` |
| `docs/TECHNOLOGIES.md` | rédigé |
| `docs/STEP2_GOLD.md` | rédigé |
| `docs/STEP3_ML.md` | rédigé |
| `PROJET_VUE_GENERALE.md` | rédigé |
| `PROJET_EXPLICATION_DETAILLEE.md` | rédigé |
| `RETOUR_EXPERIENCE.md` | ce document |
| `nifi/NiFi_Flow.json` | flux NiFi corrigé et validé (4 paires @trade) |
| `scripts/nifi_flow.ps1`, `scripts/realtime_consumers.ps1` | démarrage/arrêt du flux et des consommateurs |
| `docs/NIFI.md` | validation et mode d'emploi NiFi |
| `great_expectations/gx_validation.py` | suite GX adaptée, optionnelle |
| `airflow/dags/pipeline_dag.py` | DAG testé (Gold → features → train → MLflow → inférence) |
| `airflow/dags/governance_dag.py` | DAG gouvernance testé (qualité → catalogue) |
| `airflow/dags/retention_dag.py` | DAG manuel VACUUM |
| `spark_jobs/log_mlflow.py` | run MLflow + Model Registry |
| `docs/MLFLOW.md`, `docs/SUPERSET.md`, `docs/MONITORING.md` | documentation MLOps/BI/monitoring |
| `dashboards/grafana/` | provisioning Grafana + dashboard |
| `spark_jobs/data_quality.py` | 26 contrôles qualité |
| `spark_jobs/publish_governance_catalog.py` | catalogue + lignage |
| `spark_jobs/retention_vacuum.py` | VACUUM |
| `governance/` | catalog, lineage, quality_rules, RBAC, PIA |
| `build_features.py` | opérationnel |
| `train_ml_model.py` | opérationnel (MLlib + évaluation + backtest) |
| `batch_inference.py` | opérationnel |

### Git

- branche : `integration/m1-m2-m3` ;
- M2 commité dans `bac1956` / `fd0ff9d` (branche `feat/m2-gold-ml`) ;
- intégration M1/M3 dans `60ec6d2` et `bcd8a74` ;
- gouvernance dans `5d93aef` ;
- `.env` n'est pas suivi ;
- `mocks/silver_trades_legacy.parquet` n'est pas suivi.

---

## 5. Ce qui reste à faire

### 5.1. Priorité haute

1. Étendre NiFi aux streams `@kline` et `@depth` (le stream `@trade` est validé).
2. Collecter plusieurs jours de trades réels puis réentraîner le modèle sur les Gold NiFi dédiés (voir `docs/REAL_DATA_ML.md`).
3. Activer Great Expectations avec une image Python ≥ 3.10.
4. Remplacer le mock depth par le depth Silver réel.
5. Étendre les comptes RBAC aux jobs de gouvernance et à l'infrastructure (Gold/ML sont déjà branchés).
6. Optionnel : intégrer les archives data.binance.vision.

### 5.2. Priorité moyenne

7. Volatilité réalisée sur rendements log.
8. Bandes de Bollinger et backtest plus réaliste.
9. Compléter les dashboards Superset.
10. Industrialiser MLflow (PostgreSQL, auth, artefacts S3).

### 5.3. Priorité basse / gouvernance

11. Alertes Prometheus/Alertmanager et métriques JMX Spark.
12. Déployer OpenMetadata (le catalogue JSON est prêt).
13. TLS MinIO, KMS/Vault, rotation des secrets.
14. Planifier le DAG de rétention VACUUM dans Airflow.

---

## 6. Risques et points de vigilance

| Risque | Impact | Mitigation |
|---|---|---|
| Kafka 7 jours insuffisant pour l'historique | rejeu incomplet | archives + réinjection |
| Schéma Silver non figé | jobs cassés | contrat + tests |
| Volume de données trop élevé | RAM | limiter symboles / échantillonner depth |
| Checkpoints réutilisés après overwrite | doublons | reset checkpoints avant reprocess |
| Secrets dans Git | sécurité | `.env`, secrets Docker |
| Image MinIO legacy | reproductibilité | épingler un tag, documenter |
| Thrift Server monopolise les cœurs Spark | jobs Airflow bloqués | `spark.cores.max=2` |
| GX non installé (Python 3.8) | contrôles GX inactifs | règles Spark actives ; image Python ≥ 3.10 pour GX |
| MLflow sans backend store | perte des runs | PostgreSQL + artefacts MinIO |

---

## 7. Leçons apprises

1. **Le contrat avant le code.** Un renommage de colonne peut casser toute la chaîne.
2. **Tester avec des invariants.** `trade_count = 50 000`, OHLC cohérent, volume total,
   VWAP dans [low, high].
3. **Comprendre le watermark.** Le streaming n'est pas un batch.
4. **Delta n'est pas Parquet.** Le `_delta_log` est la table.
5. **Les images Docker ne sont pas éternelles.** Épingler et documenter.
6. **Un port Docker ouvert ne veut pas dire service disponible.** Vérifier à l'intérieur.
7. **Automatiser le démarrage et les vérifications.** Les scripts `step1` et `run_gold`
   font gagner du temps.
8. **Documenter les blocages.** Le port 9001 et `AccessDenied` sur 9000 ont coûté du
   temps ; le runbook évite de les rechercher.

---

## 8. Conclusion

Le projet n'est pas « fini » au sens de la chaîne de production, mais le **périmètre M2**,
l'**intégration M1/M3** et la **gouvernance** sont exécutés et testés : Gold 1 min / 5 min / 1 h,
carnet d'ordres, Thrift, features, MLlib, backtest, prédictions, Airflow, qualité, catalogue,
lignage, RBAC et PIA. L'ingestion **NiFi → Kafka → Bronze → Silver → Gold** a aussi été
validée avec 35 814 trades Binance réels. La suite : étendre NiFi aux klines/depth,
compléter les dashboards et déployer les briques de production (GX actif, OpenMetadata,
alerting, TLS/KMS).

L'expérience montre que les plus gros gains de temps viennent de :

- scripts reproductibles ;
- contrats explicites ;
- tests de cohérence ;
- documentation des incidents.

C'est ce que ce retour d'expérience cherche à transmettre.
