# NiFi — ingestion réelle Binance → Kafka

**Statut : validé de bout en bout le 22/12/2026.**

NiFi est désormais le producteur réel du topic `binance.trades.raw`. Le flux
WebSocket → Kafka → Bronze → Silver → Gold a été exécuté avec des messages
Binance réels.

---

## 1. Où se trouve le flux

- Interface NiFi : **https://localhost:8443/nifi**
- Identifiants locaux : `admin / adminadminadmin`
- Groupe : **`Binance_Ingestion`**
- Définition du flux : [nifi/NiFi_Flow.json](../nifi/NiFi_Flow.json)

Processeurs :

```text
ConnectWebSocket ──(text message / binary message)──► PublishKafka_2_6
```

Contrôleurs :

- `StandardRestrictedSSLContextService` : truststore/keystore JKS par défaut
  (`/opt/java/openjdk/lib/security/cacerts`, mot de passe `changeit`) ;
- `JettyWebSocketClient` : client WebSocket TLS vers Binance.

Topic Kafka : **`binance.trades.raw`** (broker interne `kafka:9092`).

URL WebSocket utilisée :

```text
wss://stream.binance.com:9443/stream?streams=btcusdt@trade/ethusdt@trade/bnbusdt@trade/solusdt@trade
```

NiFi reçoit le format combiné Binance :

```json
{"stream":"solusdt@trade","data":{"e":"trade","E":...,"s":"SOLUSDT",...}}
```

Bronze conserve le JSON brut ; Silver (`bronze_to_silver.py`) décode à la fois
cette enveloppe `data` et l'ancien format plat.

Kafka publie avec `acks=all` pour une meilleure garantie de livraison.

---

## 2. Démarrer / arrêter le flux

Le flux a été validé puis arrêté volontairement pour éviter une accumulation
continue. Les données restent dans MinIO.

Démarrer :

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\scripts\nifi_flow.ps1 -Action start
```

Le script authentifie NiFi, trouve le groupe `Binance_Ingestion` et démarre
`ConnectWebSocket` puis `PublishKafka_2_6`.

Arrêter :

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\scripts\nifi_flow.ps1 -Action stop
```

Arrêt inverse : `PublishKafka_2_6` puis `ConnectWebSocket`.

> Si NiFi est recréé ou si le flux est réimporté, activer les services dans
> l'interface avant de démarrer les processeurs : d'abord
> `StandardRestrictedSSLContextService`, puis `JettyWebSocketClient`.

---

## 3. Démarrer les consommateurs streaming

Lancer Bronze puis Silver :

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\scripts\realtime_consumers.ps1 -Action start
```

Cela démarre :

- `m1-bronze-live` : Kafka → `s3a://lakehouse/bronze/trades` ;
- `m1-silver-live` : Bronze → `s3a://lakehouse/silver/trades`.

Ils sont des jobs **streaming**, pas des tâches Airflow batch.

Arrêt :

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File .\scripts\realtime_consumers.ps1 -Action stop
```

Ordre recommandé pour un test :

1. `nifi_flow.ps1 -Action start` ;
2. `realtime_consumers.ps1 -Action start` ;
3. attendre 1 à 2 minutes ;
4. `nifi_flow.ps1 -Action stop` ;
5. attendre que Bronze/Silver aient rattrapé ;
6. `realtime_consumers.ps1 -Action stop`.

---

## 4. Vérifications effectuées

### 4.1. NiFi → Kafka

```powershell
docker exec projet-bigdata-binance-kafka-1 /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic binance.trades.raw
```

Dernier résultat :

```text
binance.trades.raw:0:35814
```

Exemple de message réel :

```json
{"stream":"solusdt@trade","data":{"e":"trade","E":1797950547173,"s":"SOLUSDT","t":2123511825,"p":"57.49000000","q":"0.09600000","T":1797950547173,"m":true,"M":true}}
```

### 4.2. Kafka → Bronze → Silver

```sql
SELECT COUNT(*) AS nifi_silver, COUNT(DISTINCT symbol) AS symboles,
       MIN(event_time) AS debut, MAX(event_time) AS fin
FROM delta.`s3a://lakehouse/silver/trades`;
```

Résultat :

```text
nifi_silver = 35 814
symboles    = 4
debut       = 2026-12-22 14:42:20.0
fin         = 2026-12-22 14:50:31.0
```

Répartition :

| Symbole | Lignes |
|---|---:|
| BNBUSDT | 694 |
| BTCUSDT | 16 887 |
| ETHUSDT | 17 086 |
| SOLUSDT | 1 147 |

Bronze et Silver contiennent tous les deux **35 814** lignes : le topic a été
consommé jusqu'à son offset courant, sans perte.

### 4.3. Silver → Gold

Comme le depth réel n'est pas encore ingéré, Gold a été recalculé sans depth
dans des tables dédiées pour ne pas écraser les Gold mocks :

```powershell
docker run --rm --network projet-bigdata-binance_bigdata-net `
  -e MINIO_ROOT_USER=minioadmin -e MINIO_ROOT_PASSWORD=minioadmin123 `
  -e MINIO_ENDPOINT=http://minio:9000 `
  -v "${PWD}\spark_jobs:/opt/spark_jobs:ro" lakehouse-spark:3.5.1 `
  /opt/spark/bin/spark-submit --master local[2] `
  --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension `
  --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog `
  /opt/spark_jobs/build_gold_metrics.py --mode reprocess `
  --input-path s3a://lakehouse/silver/trades --input-format delta --no-depth `
  --output-1m s3a://lakehouse/gold/nifi_market_metrics_1m `
  --output-5m s3a://lakehouse/gold/nifi_market_metrics_5m `
  --output-1h s3a://lakehouse/gold/nifi_market_metrics_1h
```

Résultat :

```text
Gold NiFi 1 min : 28 lignes
Gold NiFi 5 min : 12 lignes
Gold NiFi 1 h   : 4 lignes
```

Les tables mocks `gold/market_metrics_*` restent intactes.

---

## 5. Ce que ce test prouve

- NiFi se connecte réellement au WebSocket Binance ;
- les 4 paires arrivent dans Kafka via les processeurs NiFi ;
- Bronze consomme le topic et stocke le JSON brut ;
- Silver décode l'enveloppe Binance et type les trades ;
- les lignes réelles alimentent un Gold dédié ;
- le fichier `nifi/NiFi_Flow.json` est réimportable et contient les services
  correctement configurés.

---

## 6. Limites

- Seul le stream `@trade` est configuré. Les klines et le depth ne passent pas
  encore par NiFi.
- Les Gold NiFi n'ont pas de colonnes depth (`--no-depth`), car le depth réel
  n'est pas ingéré.
- Le test a duré environ 8 minutes et a produit 35 814 trades ; ce n'est pas un
  historique long.
- Kafka reste en PLAINTEXT sur le réseau Docker local.
- NiFi utilise les identifiants de démonstration du compose : à changer.
- L'ingestion continue n'est pas laissée active par défaut pour éviter de
  remplir le disque.

Pour transformer cet historique réel en dataset d'entraînement et évaluer le
modèle, suivre [REAL_DATA_ML.md](REAL_DATA_ML.md). Les 8 minutes actuelles sont
insuffisantes pour un entraînement crédible.

Le modèle réel v2 corrigé a été entraîné sur un historique officiel de klines
Binance de 180 jours : [REAL_MODEL_TRAINING_REPORT.md](REAL_MODEL_TRAINING_REPORT.md).
