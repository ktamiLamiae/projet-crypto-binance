# Le projet expliqué en détail

**Projet** : Crypto Market Analytics & Prediction (Binance)  
**Architecture** : Kappa + Lakehouse Médaillon sur Delta Lake / MinIO  
**Périmètre de ce document** : l'architecture cible complète, les flux, les schémas, les
calculs, le ML, l'orchestration, la gouvernance et les points d'intégration.

> Légende utilisée dans ce document :
> - **[IMPLÉMENTÉ]** : présent dans le dépôt et testé ;
> - **[PARTIEL]** : squelette ou début d'implémentation, non validé de bout en bout ;
> - **[CIBLE]** : décrit l'architecture demandée, pas encore codé.
>
> L'état exact et l'historique sont dans [RETOUR_EXPERIENCE.md](RETOUR_EXPERIENCE.md).
> La version courte est dans [PROJET_VUE_GENERALE.md](PROJET_VUE_GENERALE.md).

---

## 1. Architecture cible

```text
                       ┌──────────────────────────────┐
                       │  Binance WebSocket Streams   │
                       │  @trade, @kline_1m, @depth   │
                       └──────────────┬───────────────┘
                                      │
                                      ▼
                       ┌──────────────────────────────┐
                       │ Apache NiFi                  │
                       │ ConnectWebSocket / ListenWS  │
                       │ PublishKafka_2_6             │
                       └──────────────┬───────────────┘
                                      │
                                      ▼
                       ┌──────────────────────────────┐
                       │ Apache Kafka (KRaft)         │
                       │ trades / klines / depth      │
                       │ rétention 7 jours            │
                       └──────────────┬───────────────┘
                                      │
             ┌────────────────────────┴────────────────────────┐
             │                                                 │
             ▼                                                 ▼
   ┌──────────────────┐                            ┌──────────────────┐
   │ Spark Streaming  │                            │ Rejeu Kappa      │
   │ Bronze (Delta)   │                            │ offsets earliest │
   └────────┬─────────┘                            └────────┬─────────┘
            │                                               │
            ▼                                               │
   ┌──────────────────┐                                     │
   │ Great Expectations│                                    │
   │ + quarantaine    │                                     │
   └────────┬─────────┘                                     │
            │                                               │
            ▼                                               │
   ┌──────────────────┐                                     │
   │ Silver (Delta)   │◄────────────────────────────────────┘
   └────────┬─────────┘
            │
            ▼
   ┌──────────────────┐
   │ Gold (Delta)     │  1 min / 5 min / 1 h
   │ market_metrics_* │
   └────┬─────────┬───┘
        │         │
        │         └──────────────────────────────┐
        ▼                                        ▼
┌──────────────────┐                    ┌──────────────────┐
│ Spark SQL Thrift │                    │ Spark MLlib      │
│ port 10000       │                    │ features + modèle│
└────────┬─────────┘                    └────────┬─────────┘
         │                                       │
         ▼                                       ▼
┌──────────────────┐                    ┌──────────────────┐
│ Superset         │                    │ MLflow           │
│ dashboards       │                    │ tracking/registry│
└──────────────────┘                    └────────┬─────────┘
                                                 │
                                                 ▼
                                        ┌──────────────────┐
                                        │ gold.predictions │
                                        │ → Superset       │
                                        └──────────────────┘

Transverse :
  Airflow       : orchestration, qualité, retraining, inférence, rétention
  Prometheus    : métriques Kafka / Spark / conteneurs
  Grafana       : dashboards monitoring + alertes
  OpenMetadata  : catalogue, lignage
  MinIO RBAC    : droits par rôle
  RGPD / PIA    : absence de PII, rétention, purge
```

---

## 2. Infrastructure locale

### 2.1. Services présents dans `docker-compose.yml`

| Service | Image / version | Profil | Port(s) | Rôle | État |
|---|---|---|---|---|---|
| `kafka` | `apache/kafka:3.7.0` | core | 9092 | broker KRaft | [CIBLE] |
| `minio` | `bitnamilegacy/minio:latest` | core | 9000 / 9001 | stockage S3 | [IMPLÉMENTÉ] |
| `nifi` | `apache/nifi:1.25.0` | core | 8443 | ingestion WebSocket | [CIBLE] |
| `spark-master` | `lakehouse-spark:3.5.1` | core | 7077 / 8081 | master Spark | [IMPLÉMENTÉ] |
| `spark-worker` | `lakehouse-spark:3.5.1` | core | — | worker Spark | [IMPLÉMENTÉ] |
| `spark-thrift` | `lakehouse-spark:3.5.1` | core | 10000 | Cube SQL pour Superset | [IMPLÉMENTÉ] |
| `mlflow` | `ghcr.io/mlflow/mlflow:v2.14.1` | mlops | 5000 | suivi ML | [PARTIEL] |
| `airflow` | `apache/airflow:2.9.3` | mlops | 8080 | orchestration | [PARTIEL] |
| `superset` | `apache/superset:4.0.2` | viz | 8088 | dashboards | [PARTIEL] |
| `grafana` | `grafana/grafana:10.4.2` | viz | 3000 | monitoring | [PARTIEL] |

Services **absents** du compose actuel, à ajouter pour la cible complète :

- `prometheus` + exporters ;
- base PostgreSQL pour Airflow / MLflow / Superset (recommandé) ;
- OpenMetadata (ou catalogue équivalent) ;
- éventuellement `kafka-exporter`, `node-exporter`, `postgres-exporter`.

### 2.2. Réseau et volumes

- réseau Docker : `bigdata-net` ;
- volumes : `minio-data`, `nifi-data`, `grafana-data`, `superset-data` ;
- volumes à ajouter : `kafka-data`, `postgres-data`, `prometheus-data`, `mlflow-data`
  (ou artefacts sur MinIO).

### 2.3. Contraintes de RAM

MinIO + Spark + Kafka + NiFi + Airflow + MLflow + Superset + Grafana + Prometheus ne
tiennent pas confortablement dans 8 Go. Recommandations :

- démarrer **seulement les profils utiles** au moment de la démo ;
- Kafka en **KRaft** (pas de Zookeeper) ;
- NiFi : limiter la heap (`NIFI_JVM_HEAP_MAX`) ;
- Spark : limiter le worker (`SPARK_WORKER_MEMORY`, `SPARK_WORKER_CORES`) ;
- Superset : `SUPERSET_LOAD_EXAMPLES=no` ;
- éviter OpenMetadata complet si la RAM manque : un Hive Metastore + un document de
  lignage peut suffire pour le rapport ;
- préférer un fichier `.env` séparé par profil.

### 2.4. Kafka en KRaft

Le compose utilise déjà :

```text
KAFKA_PROCESS_ROLES=broker,controller
KAFKA_CONTROLLER_QUORUM_VOTERS=1@kafka:9093
KAFKA_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:9093
KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://kafka:9092
KAFKA_LOG_RETENTION_HOURS=168
```

Points à contrôler :

- `KAFKA_CLUSTER_ID` / `CLUSTER_ID` selon l'image utilisée ;
- si un outil tourne **hors** du réseau Docker, ajouter un listener externe
  (`EXTERNAL://localhost:19092`) et un `advertised.listeners` correspondant ;
- la rétention de 7 jours est la fenêtre de rejeu Kappa ;
- la rétention n'est pas une sauvegarde : au-delà de 7 jours, les messages sont perdus.

---

## 3. Ingestion WebSocket Binance

### 3.1. Streams utilisés

URL combinée :

```text
wss://stream.binance.com:9443/stream?streams=btcusdt@trade/ethusdt@trade/.../btcusdt@kline_1m/...
```

| Flux | Contenu | Fréquence | Usage |
|---|---|---|---|
| `@trade` | chaque transaction exécutée | très élevée | Bronze/Silver, Gold, features |
| `@kline_1m` | bougie en cours et clôturée | chaque minute | contrôle, comparaison, éventuelle source Gold |
| `@depth20@100ms` | 20 meilleurs niveaux bid/ask | 10/s | imbalance carnet, spread |

### 3.2. Champs utiles d'un trade Binance

Exemple de payload :

```json
{
  "e": "trade",
  "E": 1735689600123,
  "s": "BTCUSDT",
  "t": 123456789,
  "p": "96000.12000000",
  "q": "0.01500000",
  "T": 1735689600110,
  "m": false,
  "M": true
}
```

Correspondance :

| Champ Binance | Signification | Colonne Silver |
|---|---|---|
| `t` | trade id | `trade_id` |
| `s` | symbole | `symbol` |
| `p` | prix | `price` |
| `q` | quantité | `quantity` |
| `T` | trade time (ms epoch) | `event_time` |
| `E` | event time (ms epoch) | `event_time` (ou métadonnée) |
| `m` | buyer is maker | `is_buyer_maker` |

`quote_volume = price * quantity`.

### 3.3. NiFi : flux cible

Le flux NiFi doit :

1. se connecter au WebSocket combiné ;
2. recevoir les messages JSON ;
3. éventuellement router selon `e` (`trade`, `kline`, `depthUpdate`) ;
4. extraire le symbole comme clé Kafka ;
5. publier dans les topics bruts.

Processeurs candidats :

- `ConnectWebSocket` (ou `ListenWebSocket` selon la topologie) ;
- `EvaluateJsonPath` / `SplitJson` si nécessaire ;
- `PublishKafka_2_6` :
  - `bootstrap.servers = kafka:9092` ;
  - `topic = binance.trades.raw` / `binance.klines.raw` / `binance.depth.raw` ;
  - clé = symbole ;
  - acks = `all` ;
  - compression éventuelle.

Bonnes pratiques :

- Traiter les erreurs de connexion avec `Retry` / `Penalty` ;
- ne pas bufferiser indéfiniment : augmenter la contre-pression (`Back Pressure`) ;
- surveiller le débit et le lag dans NiFi ;
- séparer les flux trades / klines / depth pour éviter un topic fourre-tout ;
- conserver le JSON brut : aucune transformation métier dans NiFi.

Alternative : Kafka Connect avec un connecteur WebSocket personnalisé, ou un petit
producteur Python. Le cahier des charges impose Kafka Connect, Debezium ou NiFi ; NiFi
est le choix retenu.

### 3.4. Topics Kafka

| Topic | Clé | Contenu | Rétention |
|---|---|---|---|
| `binance.trades.raw` | symbol | payload `@trade` | 168 h |
| `binance.klines.raw` | symbol | payload `@kline_1m` | 168 h |
| `binance.depth.raw` | symbol | payload `@depth20@100ms` | 168 h ou moins |

Remarques :

- les topics doivent avoir assez de partitions pour paralléliser (au minimum 4, une par
  paire) ;
- `binance.trades.raw` doit être la source principale de Bronze ;
- les klines peuvent être ingérées en Bronze puis utilisées pour comparaison ou pour
  une table Gold « klines officielles » ;
- le depth est nécessaire à l'imbalance du carnet, mais il est plus volumineux et peut
  être échantillonné (100 ms).

### 3.5. Archives historiques

Pour l'entraînement initial et la démonstration batch :

- `data.binance.vision` fournit des archives mensuelles/journables de trades et klines ;
- un job d'import peut :
  - télécharger les ZIP/CSV ;
  - les convertir en JSON ;
  - les publier dans Kafka pour le rejeu ;
  - ou les écrire directement en Bronze puis rejouer Silver/Gold.

Pour rester Kappa, la méthode recommandée est : **archives → Kafka → même chemin que le
temps réel**. On démontre ainsi qu'un seul pipeline traite les deux.

---

## 4. Couche Bronze

### 4.1. Rôle

Bronze conserve le message brut. On ne doit pas perdre l'information si un parsing est
corrigé plus tard.

### 4.2. Schéma cible

| Colonne | Type | Rôle |
|---|---|---|
| `payload` | string (JSON) | message brut intact |
| `ingestion_timestamp` | timestamp | heure d'ingestion plateforme |
| `source` | string | `binance_ws` |
| `kafka_offset` | long | offset Kafka |
| `kafka_partition` | int | partition Kafka |
| `kafka_topic` | string | topic d'origine |

Le schéma peut être stocké dans une colonne `payload` JSON string, avec les champs
utiles extraits dans des colonnes séparées. L'important est que le payload reste
récupérable.

### 4.3. Streaming Kafka vers Delta

Principe :

```python
raw = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "kafka:9092")
    .option("subscribe", "binance.trades.raw")
    .option("startingOffsets", "earliest")
    .load()
)

bronze = (
    raw.selectExpr("value::string as payload", "timestamp as ingestion_timestamp",
                   "offset as kafka_offset", "partition as kafka_partition",
                   "topic as kafka_topic")
    .withColumn("source", F.lit("binance_ws"))
)

(
    bronze.writeStream.format("delta")
    .option("checkpointLocation", "s3a://lakehouse/_checkpoints/bronze_trades")
    .partitionBy("kafka_topic")
    .start("s3a://lakehouse/bronze/trades")
)
```

Points clés :

- `startingOffsets = earliest` pour le rejeu complet ;
- `checkpointLocation` pour ne pas relire deux fois les mêmes offsets ;
- `outputMode = append` ;
- `trigger(processingTime="10 seconds")` selon la latence visée ;
- `mode("append")` uniquement, jamais `overwrite` en streaming ;
- le job doit être idempotent en cas de redémarrage (checkpoint + Delta).

### 4.4. Pourquoi `kafka_offset` est important

Il permet de :

- savoir d'où vient chaque message ;
- diagnostiquer un doublon ;
- reconstruire une table si le checkpoint est perdu ;
- prouver que le rejeu a bien parcouru les offsets.

---

## 5. Qualité des données avec Great Expectations

### 5.1. Où se situe le contrôle

```text
Kafka → Bronze → [GX] → Silver
                    └→ quarantaine
```

Le contrôle doit être appliqué **avant** l'écriture Silver. Les lignes invalides ne
doivent pas polluer les tables analytiques.

### 5.2. Règles demandées

| Suite | Attente | Exemple |
|---|---|---|
| Prix | `price > 0` | pas de prix nul ou négatif |
| Volume | `quantity > 0` | pas de trade vide |
| Symbole | `symbol` non nul | `notNull` |
| Symbole | valeur autorisée | `isInSet(["BTCUSDT","ETHUSDT","BNBUSDT","SOLUSDT"])` |
| Temps | pas dans le futur | `event_time <= now()` |
| Unicité | `trade_id` unique par symbole | `uniqueCombined(["symbol","trade_id"])` |
| Nettoyage | `quote_volume = price * quantity` | tolérance décimale |

### 5.3. Quarantaine

Deux approches possibles :

1. **Batch** : un job lit Bronze, applique GX, écrit les valides en Silver et les
   invalides dans `bronze_quarantine`.
2. **Streaming** : un `foreachBatch` appelle GX sur chaque micro-batch, puis écrit les
   valides et les invalides dans deux tables Delta.

Dans les deux cas, il faut conserver dans la quarantaine :

- le payload/les colonnes d'origine ;
- la règle violée ;
- la date de rejet ;
- éventuellement l'offset Kafka.

### 5.4. Limite de Great Expectations en streaming

Great Expectations est conçu pour des batches. En streaming, il faut :

- soit valider par micro-batch (`foreachBatch`) ;
- soit valider dans un job batch séparé après Bronze ;
- soit combiner Spark pour les règles simples et GX pour l'audit.

Le résultat doit être visible dans Superset (taux de rejet) et dans Airflow (tâche
rouge si le seuil est dépassé).

---

## 6. Couche Silver

### 6.1. Rôle

Silver est la table propre, typée, dédupliquée et validée.

### 6.2. Schéma cible

| Colonne | Type | Note |
|---|---|---|
| `trade_id` | long | clé |
| `symbol` | string | 4 paires |
| `price` | decimal(18,8) | > 0 |
| `quantity` | decimal(18,8) | > 0 |
| `quote_volume` | decimal(18,8) | price × quantity |
| `is_buyer_maker` | boolean | sémantique Binance |
| `event_time` | timestamp | temps de l'événement |
| `ingestion_time` | timestamp | temps d'ingestion |

### 6.3. Nettoyage

- parser `p`, `q` en `DECIMAL(18,8)` ;
- convertir `T` (millisecondes) en timestamp ;
- filtrer prix/quantités > 0 ;
- normaliser les symboles en majuscules ;
- dédupliquer sur `(symbol, trade_id)`.

### 6.4. Déduplication en streaming

En streaming, une déduplication sans borne garde un état infini. On utilise un
watermark :

```python
silver = (
    bronze_parsed
    .withWatermark("event_time", "2 minutes")
    .dropDuplicates(["symbol", "trade_id"])
)
```

Cela supprime les doublons dans la fenêtre de tolérance. Les doublons plus anciens que
le watermark ne sont plus suivis.

### 6.5. Event time vs processing time

- `event_time` (`T`) : quand le trade a eu lieu sur Binance ;
- `ingestion_time` : quand la plateforme l'a reçu.

Les fenêtres Gold doivent utiliser `event_time`, pas l'heure d'arrivée. Sinon un rejeu
produirait des résultats différents du temps réel.

---

## 7. Couche Gold

### 7.1. Ce qui est déjà implémenté

Le job `spark_jobs/build_gold_metrics.py` produit :

- `market_metrics_1m` ;
- `market_metrics_5m` ;
- `market_metrics_1h`.

Chaque table est partitionnée par `symbol`.

Modes :

- `--mode stream` : lecture Delta streaming, watermark 2 minutes, `append`,
  checkpoints ;
- `--mode reprocess` : lecture complète, `overwrite`.

Colonnes produites :

```text
symbol, window_start, window_end,
open_price, high_price, low_price, close_price,
total_volume, quote_volume, vwap,
buy_volume, sell_volume, buy_sell_ratio,
volatility_1m|volatility_5m|volatility_1h, trade_count
```

### 7.2. Formules actuelles

- `open_price = min_by(price, struct(event_time, trade_id))` ;
- `close_price = max_by(price, struct(event_time, trade_id))` ;
- `high_price = max(price)` ;
- `low_price = min(price)` ;
- `total_volume = sum(quantity)` ;
- `quote_volume = sum(quote_volume)` ;
- `vwap = sum(price * quantity) / sum(quantity)` ;
- `buy_volume = sum(quantity when is_buyer_maker = false)` ;
- `sell_volume = sum(quantity when is_buyer_maker = true)` ;
- `buy_sell_ratio = buy_volume / (sell_volume + 1e-9)` ;
- `volatility = stddev(log(price))` ;
- `trade_count = count(trade_id)`.

### 7.3. Ce qui reste à ajouter pour atteindre la cible

| Élément | Statut |
|---|---|
| Fenêtre 1 h | [IMPLÉMENTÉ] |
| Volatilité réalisée sur rendements log | [CIBLE] (actuellement proxy log-prix) |
| Spread bid/ask | [IMPLÉMENTÉ] via Silver depth |
| Imbalance du carnet | [IMPLÉMENTÉ] via Silver depth |
| Features ML (rendements, SMA/EMA, RSI, volume) | [IMPLÉMENTÉ] |
| Bandes de Bollinger | [CIBLE] |
| Labels (`label_up_next` à t+5) | [IMPLÉMENTÉ] |
| Écriture 1 h partitionnée | [IMPLÉMENTÉ] |

### 7.4. Fenêtre 1 heure

Même logique que 1 min et 5 min, avec `F.window("event_time", "1 hour")` et une
colonne `volatility_1h`.

### 7.5. Volatilité réalisée

Pour aller plus loin que `stddev(log(price))` :

```text
r_t = log(price_t / price_{t-1})
volatility = stddev(r_t) sur la fenêtre
```

Cela nécessite un `lag` ordonné par `event_time` dans la fenêtre. En batch, c'est
simple avec une Window. En streaming, il faut vérifier le support de l'opération ou
passer par `applyInPandasWithState`.

### 7.6. Spread et imbalance

À partir du depth Binance :

```text
best_bid = max(prix bid)
best_ask = min(prix ask)
spread = best_ask - best_bid
mid_price = (best_ask + best_bid) / 2
order_book_imbalance = (volume_bid - volume_ask) / (volume_bid + volume_ask)
```

Ces métriques peuvent être agrégées par fenêtre et jointes à Gold trades.

---

## 8. Analytics : Spark SQL et Thrift Server

### 8.1. Pourquoi un Thrift Server

Superset ne doit pas lire directement les fichiers Parquet. Il se connecte à un point
d'accès SQL stable. Spark Thrift Server expose Spark SQL via JDBC/ODBC sur le port 10000.

### 8.2. Service `spark-thrift`

Le service est désormais présent dans le compose et utilise l'image
`lakehouse-spark:3.5.1`, qui contient Delta, hadoop-aws, AWS SDK et numpy.

```yaml
spark-thrift:
  image: lakehouse-spark:3.5.1
  profiles: ["core"]
  depends_on: [spark-master, minio]
  ports: ["10000:10000"]
```

Le serveur est lancé via `spark-submit --class HiveThriftServer2` au premier plan,
avec les configurations S3A et Delta. Deux points ont été nécessaires :

- le daemon `start-thriftserver.sh` rend la main et fait sortir le conteneur ;
- les jars doivent être dans `/opt/spark/jars` pour être visibles par le
  classloader du serveur ET par les exécuteurs (d'où l'image personnalisée).

Validation : une requête Beeline sur `delta.\`s3a://lakehouse/gold/market_metrics_5m\``
retourne 333 lignes, 83 BNB, 84 BTC, 84 ETH, 82 SOL.

Il reste à ajouter un metastore Hive si on veut des tables nommées
`gold.market_metrics_5m` plutôt qu'un accès par chemin.

### 8.3. Cube analytique

Tables de faits :

- `gold.market_metrics_1m` / `_5m` / `_1h` ;
- `gold.ml_predictions` ;
- `quarantine`.

Dimensions possibles :

- `symbol` ;
- `window_start` (date, heure, jour de semaine) ;
- régime de volatilité (faible / moyen / élevé) ;
- direction prédite vs réelle.

Exemple SQL :

```sql
SELECT
  symbol,
  window_start,
  close_price,
  vwap,
  buy_sell_ratio,
  volatility_5m,
  trade_count
FROM delta.`s3a://lakehouse/gold/market_metrics_5m`
WHERE window_start >= current_timestamp() - INTERVAL 1 DAY
ORDER BY window_start DESC;
```

### 8.4. Superset

Points à prévoir :

- ajouter le driver JDBC/ODBC ou `pyhive` dans l'image Superset ;
- créer un compte Airflow/Superset séparé sur MinIO (lecture Gold) ;
- configurer la connexion Thrift (`hive://...:10000`) ;
- créer les datasets et dashboards ;
- ne pas exposer le compte root MinIO.

---

## 9. Machine Learning avec Spark MLlib

### 9.1. Problème et label

Deux cibles possibles :

1. **Direction** : `label_up_next = 1` si `close(t+5) > close(t)`.
2. **Volatilité** : prédire `volatility_5m` future (régression).

Pour éviter le bruit, on peut définir un seuil :

```text
label_up_next = 1 si (close(t+5) / close(t) - 1) > 0.001
```

### 9.2. Feature engineering

| Feature | Calcul | Pourquoi |
|---|---|---|
| `lag_close_1..5` | `lag(close_price, k)` | dynamique court terme |
| `sma_5`, `sma_15` | moyenne mobile | tendance |
| `ema_5`, `ema_15` | moyenne exponentielle | réactivité |
| `rsi_14` | force relative | surachat/survente |
| `bollinger_upper/lower` | SMA ± 2 × std | volatilité |
| `volatility_5m` | écart-type | risque |
| `buy_sell_ratio` | volumes | pression acheteuse |
| `order_book_imbalance` | bid vs ask | pression carnet |
| `volume_zscore` | volume normalisé | pic d'activité |
| `hour`, `dayofweek` | temps | saisonnalité |

Attention aux **fuites de données** : toutes les features à `t` doivent être calculées
uniquement avec des données disponibles à `t`. Le label utilise `t+5`, pas l'inverse.

### 9.3. Splitting

```text
train = 70 % premières fenêtres
validation = 15 % suivantes
test = 15 % dernières
```

On ne fait jamais `randomSplit` sur des séries temporelles.

### 9.4. Modèles

- `GBTClassifier` (gradient boosted trees) ;
- `RandomForestClassifier` ;
- éventuellement `GBTRegressor` pour la volatilité.

Évaluation :

- AUC-ROC ;
- F1, précision, rappel ;
- matrice de confusion ;
- pour la régression : RMSE, MAE.

Le jeu de données est déséquilibré (hausse/baisse). Il faut surveiller le F1 et le
rappel, pas seulement l'accuracy.

### 9.5. MLflow (interface M2 → M3)

La répartition mise à jour confie le déploiement de MLflow et le Model Registry à
**M3**. M2 doit fournir un script d'entraînement autonome, qui produit :

- les paramètres utilisés ;
- les métriques (AUC, F1, etc.) ;
- le chemin du modèle entraîné.

M3 branche ensuite ce script dans MLflow :

```python
mlflow.set_tracking_uri("http://mlflow:5000")
mlflow.set_experiment("binance_direction")

with mlflow.start_run(run_name="gbt_v1"):
    mlflow.log_params({"maxIter": 50, "maxDepth": 5})
    mlflow.log_metrics({"auc": auc, "f1": f1})
    mlflow.spark.log_model(model, "model")
```

Puis enregistrer le modèle dans le Model Registry et le promouvoir (Staging →
Production) si ses métriques sont meilleures. Cette partie est portée par M3.

Pour que cela fonctionne, il faut :

- un backend store MLflow (PostgreSQL recommandé) ;
- un artefact store sur MinIO ;
- le package `mlflow` disponible dans l'image Spark ;
- éventuellement le plugin `mlflow.spark`.

### 9.6. Inférence

L'inférence batch :

1. charge le modèle depuis un chemin (ou MLflow, côté M3) ;
2. lit Gold ;
3. calcule les mêmes features ;
4. applique le modèle ;
5. écrit `gold.ml_predictions` :

```text
symbol, window_start, prediction, probability, model_version, prediction_time
```

En streaming, on peut lancer l'inférence toutes les minutes via Airflow ou un job
Structured Streaming.

### 9.7. État actuel

Les scripts sont opérationnels sur le mock :

- `build_features.py` : rendements, SMA/EMA, RSI 14, volume, imbalance,
  spread, label à t+5 ;
- `train_ml_model.py` : split chronologique 70/15/15, GBT et Random Forest,
  AUC/F1/précision/rappel, backtest long-only, métriques dans `gold.ml_runs` ;
- `batch_inference.py` : modèle Spark MLlib → `gold.ml_predictions`.

Le suivi MLflow, le Model Registry et Airflow restent portés par M3.
Il manque encore les bandes de Bollinger, un backtest plus réaliste
(slippage, short, portefeuille) et une validation sur données Binance réelles.

---

## 10. Orchestration Airflow

### 10.1. Rôle exact

Airflow ne traite pas les données. Il orchestre :

- santé des streams ;
- contrôles qualité ;
- consolidation Gold ;
- réentraînement ;
- inférence ;
- rejeu Kappa ;
- VACUUM / rétention.

### 10.2. DAGs cibles

| DAG | Déclenchement | Tâches |
|---|---|---|
| `binance_streaming_health` | toutes les 5 min | vérifier NiFi, Kafka, Spark streaming, lag |
| `binance_quality_gold` | toutes les heures | GX, Silver, Gold, contrôle des volumes |
| `binance_retraining` | quotidien | features, train, évaluation, MLflow, promotion |
| `binance_inference` | toutes les 5 min | prédictions Gold, contrôle |
| `binance_kappa_replay` | manuel | reset offsets, Bronze/Silver/Gold, comparaison |
| `binance_governance` | quotidien | VACUUM, rétention, audit RBAC |

### 10.3. Problème du DAG actuel

Le DAG actuel utilise :

```python
SPARK = "docker exec spark-master /opt/spark/bin/spark-submit ..."
```

Cela ne fonctionne pas depuis le conteneur Airflow, car :

- le binaire `docker` n'est pas installé dans l'image Airflow ;
- le socket Docker n'est pas monté ;
- le conteneur `spark-master` n'est pas joignable via `docker exec` depuis Airflow.

Solutions :

1. monter `/var/run/docker.sock` dans Airflow (simple mais risqué) ;
2. utiliser `SparkSubmitOperator` avec un Spark client dans Airflow ;
3. créer une image Airflow avec Spark + jars ;
4. exposer un service de soumission de jobs.

La solution propre pour un projet local est l'option 2 ou 3.

### 10.4. Airflow en local

Le compose utilise `command: standalone`. En pratique :

- la base SQLite est peu fiable pour un usage prolongé ;
- les DAGs doivent être montés dans `/opt/airflow/dags` ;
- les dépendances Python doivent être installées dans l'image ;
- pour un rendu propre, ajouter PostgreSQL comme metadata DB.

---

## 11. Monitoring Prometheus + Grafana

### 11.1. Ce qu'il faut mesurer

| Métrique | Source | Pourquoi |
|---|---|---|
| Débit messages/s | Kafka, NiFi, Spark | détecter une chute |
| Lag Kafka | Kafka exporter / Spark | retard de traitement |
| Latence d'ingestion | Spark / horodatages | fraîcheur |
| État des jobs | Spark, Airflow | arrêt ou échec |
| CPU/RAM | node-exporter | dimensionnement |
| Taux d'erreurs GX | logs / métriques | qualité |

### 11.2. Prometheus — implémentation actuelle

Sont déployés :

- `prometheus` (port 9090) ;
- `cadvisor` (métriques conteneurs) ;
- `kafka-exporter` (brokers, partitions, lag par consumer group) ;
- `grafana` avec datasource Prometheus et dashboard `binance-platform` provisionnés.

Restent à ajouter : `node-exporter`, métriques JMX Spark/NiFi, `kafka-exporter` pour
les offsets Spark Structured Streaming (pas de consumer group classique).

### 11.3. Alertes

Exemples :

- aucun message depuis 2 minutes ;
- lag Kafka > 10 000 ;
- taux de rejet > 5 % ;
- job Spark en échec ;
- volatilité 5 min > seuil.

Les alertes doivent être visibles dans Grafana et, si possible, envoyées par email ou
webhook.

---

## 12. Gouvernance, sécurité, RGPD

> **Implémentation locale** : catalogue JSON + tables Delta `governance.*`,
> contrôles qualité Spark, RBAC MinIO, PIA et politique de rétention sont
> disponibles et documentés dans [GOVERNANCE.md](docs/GOVERNANCE.md). OpenMetadata
> n'est pas déployé ; le catalogue est exportable.

### 12.1. Catalogue et lignage

Objectif : savoir, pour chaque table, d'où elle vient et qui l'utilise.

Lignage minimal à documenter :

```text
binance.trades.raw
  → bronze.trades
    → silver.trades
      → gold.market_metrics_1m/5m/1h
        → gold.ml_predictions
        → Superset
```

Avec un catalogue (OpenMetadata / DataHub) ou, à défaut, un Hive Metastore + un
document de lignage maintenu.

### 12.2. RBAC MinIO

Comptes cibles :

| Compte | Droits |
|---|---|
| `nifi` | écrire dans `bronze/` uniquement |
| `spark-etl` | lire `bronze/`, lire/écrire `silver/`, lire/écrire `gold/` |
| `ml` | lire `gold/`, écrire `gold/ml_predictions` et `models/` |
| `analyst` | lecture seule `gold/` |
| `admin` | administration |

Mise en œuvre :

```bash
mc admin user add local analyst <secret>
mc admin policy create local analyst-read-gold analyst-policy.json
mc admin policy attach local analyst-read-gold --user analyst
```

Le compte root ne doit pas être utilisé par les applications.

### 12.3. Secrets

- `.env` local non commité ;
- en production : Docker secrets, Vault, SSM ;
- ne pas mettre les mots de passe dans les DAGs, notebooks ou images ;
- limiter les droits des clés MinIO.

### 12.4. RGPD / PIA

Les données Binance publiques :

- ne contiennent pas de PII ;
- ne permettent pas d'identifier un trader ;
- `trade_id` est un identifiant de transaction.

Le document PIA doit expliquer :

- la nature des données ;
- l'absence de personnes concernées identifiables ;
- la base légale ;
- les mesures de sécurité ;
- la durée de conservation ;
- les procédures de suppression.

Si on ajoute des traders fictifs :

- hacher les identifiants (`sha256` + sel) ;
- ne pas stocker l'identifiant en clair ;
- documenter le droit à l'effacement ;
- prévoir la suppression des lignes + VACUUM + audit.

### 12.5. Rétention et purge

- Kafka : rétention 7 jours (déjà configurée) ;
- Delta : `VACUUM` planifié après rétention des fichiers supprimés ;
- MinIO : lifecycle policy sur les anciens objets ;
- logs : rotation et durée de conservation.

Attention à `VACUUM` :

- ne jamais descendre la rétention en dessous de la durée de vie des lecteurs
  (batch, time travel, streams) ;
- en local, `VACUUM` est acceptable ; en production, prévoir un délai de sécurité.

---

## 13. Rejeu Kappa

### 13.1. Objectif

Prouver que modifier une logique (par exemple l'agrégation Gold ou une règle qualité)
et rejouer depuis le début reconstruit les tables.

### 13.2. Procédure

1. Arrêter les streams concernés.
2. Vérifier que les topics contiennent encore les données (rétention 7 jours).
3. Repartir des offsets `earliest`.
4. Vider ou archiver les checkpoints des jobs concernés.
5. Rejouer Bronze → Silver → Gold.
6. Comparer les métriques avant/après.
7. Documenter le résultat.

### 13.3. Reset des offsets

Selon l'outil :

- `kafka-consumer-groups.sh --reset-offsets --to-earliest --group <group> --topic ... --execute` ;
- ou supprimer le checkpoint Spark et redémarrer avec `startingOffsets=earliest`.

Attention : le reset d'offset ne suffit pas si le checkpoint Spark est conservé. Il faut
les deux ou supprimer le checkpoint.

### 13.4. Ce qu'il faut comparer

- nombre de lignes Bronze/Silver/Gold ;
- sommes de volumes ;
- nombre de trades ;
- distribution des métriques ;
- éventuellement un hash d'une fenêtre.

### 13.5. Limites

- Kafka ne garde que 7 jours : les archives historiques doivent être réinjectées.
- Rejouer peut être coûteux en CPU.
- Il faut un environnement de test pour comparer sans casser la table de production.

---

## 14. Sécurité

- Cloisonner les réseaux Docker ;
- ne pas exposer les ports inutilement ;
- changer les mots de passe par défaut ;
- activer TLS si les flux sortent de la machine ;
- limiter les permissions des jobs ;
- journaliser les accès et les suppressions ;
- ne pas stocker de secrets dans les fichiers de configuration versionnés.

---

## 15. Déploiement et commandes utiles

### 15.1. Démarrer le socle

```powershell
docker compose --profile core up -d minio spark-master spark-worker
```

### 15.2. Vérifier MinIO

```text
Console : http://localhost:9001
API     : http://localhost:9000
```

Le port 9000 renvoie `AccessDenied` dans un navigateur : c'est normal.

### 15.3. Gold

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File scripts/run_gold.ps1 `
  -Mode reprocess -InputPath s3a://lakehouse/mock/silver/trades
```

### 15.4. Airflow

```powershell
docker compose --profile mlops up -d airflow mlflow
```

Puis `http://localhost:8080`.

### 15.5. Superset

```powershell
docker compose --profile viz up -d superset grafana
```

Puis `http://localhost:8088` et `http://localhost:3000`.

---

## 16. Ce qui manque et dans quel ordre le faire

### Priorité 1 — chaîne de données réelle

1. [FAIT] NiFi : WebSocket Binance `@trade` → Kafka (4 paires, 35 814 trades) ; [RESTE] klines/depth.
2. [FAIT] Kafka : topic `binance.trades.raw` alimenté et consommé.
3. [FAIT] Spark Bronze streaming Kafka → Delta.
4. [RESTE] Great Expectations + quarantaine.
5. [FAIT] Silver sur trades réels ; [RESTE] depth/réel.

### Priorité 2 — Gold et analytics (fait côté M2 sur mock)

6. [FAIT] Gold 1 min / 5 min / 1 h.
7. [FAIT] Carnet d'ordres / spread / imbalance sur mock depth.
8. [FAIT] Spark Thrift Server.
9. [FAIT] Superset connecté à Thrift, dataset + chart + dashboard initial ; [RESTE] dashboards métier complets.
10. [RESTE] Volatilité réalisée sur rendements log.

### Priorité 3 — ML

11. [FAIT] Features ML (hors Bollinger).
12. [FAIT] Split chronologique.
13. [FAIT] MLlib GBT/RF + évaluation + backtest.
14. [FAIT] MLflow (runs + Model Registry) et DAGs Airflow testés.
15. [FAIT] Inférence vers `gold.ml_predictions`.

### Priorité 4 — orchestration et exploitation

16. [FAIT] Airflow (SparkSubmitOperator, DAGs testés).
17. [FAIT] Prometheus + Grafana + cAdvisor + Kafka Exporter, dashboard provisionné.
18. [RESTE] Alertes Prometheus/Alertmanager et métriques JMX Spark.

### Priorité 5 — gouvernance

19. [FAIT] RBAC MinIO (policies + comptes techniques).
20. [FAIT] Catalogue / lignage (JSON + tables Delta).
21. [FAIT] PIA RGPD.
22. [FAIT] VACUUM et politique de rétention.

---

## 17. Critères d'acceptation

- [x] NiFi pousse les trades de 4 paires dans Kafka (35 814 messages réels).
- [x] Bronze contient le payload brut + métadonnées (Kafka réel : 35 814 lignes).
- [ ] GX rejette les lignes invalides vers la quarantaine.
- [x] Silver est typée et dédupliquée (Kafka réel : 35 814 lignes, 4 symboles).
- [x] Gold 1 min / 5 min / 1 h est produit.
- [x] Thrift expose Gold.
- [ ] Superset affiche prix, volumes, prédictions.
- [x] MLlib atteint un AUC/F1 documenté (sur mock).
- [x] MLflow trace les runs et le modèle (modèle `binance_direction_gbt` enregistré).
- [x] Airflow orchestre qualité, Gold, entraînement, inférence (DAGs testés en mode mocks).
- [ ] Grafana montre débit, lag, alertes.
- [ ] Rejeu Kafka démontré.
- [x] RBAC MinIO documenté et testé (rôle analyst).
- [x] Analyse RGPD et VACUUM documentés.
- [ ] Rapport et slides prêts.

---

## 18. Conclusion

Le projet combine plusieurs métiers :

- ingestion fiable ;
- qualité ;
- modélisation ;
- ML ;
- orchestration ;
- visualisation ;
- gouvernance.

Le périmètre M2 est exécuté sur mock : **Gold 1 min / 5 min / 1 h → Thrift →
features → MLlib/backtest → prédictions**. L'intégration M1/M3 et la gouvernance
sont en place : Airflow, MLflow, Superset, Prometheus/Grafana, qualité, catalogue,
lignage, RBAC et PIA. L'ingestion NiFi → Kafka → Bronze → Silver → Gold a été
validée avec 35 814 trades réels. Restent les streams klines/depth, des dashboards
plus complets, l'activation de GX, OpenMetadata et le durcissement TLS/KMS.
