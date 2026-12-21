# Step 2 — Pipeline Silver → Gold (`build_gold_metrics.py`)

**Projet** : Crypto Market Analytics & Prediction (Binance) — Lakehouse Kappa + Médaillon  
**Rôle** : Membre 2 — couche Gold  
**Fichier principal** : `spark_jobs/build_gold_metrics.py`  
**Statut** : implémenté, exécuté et vérifié sur le mock Delta  
**Date** : 13 décembre 2026

> **Mise à jour du périmètre M2** : la fenêtre 1 h a été ajoutée depuis
> (`market_metrics_1h`, `volatility_1h`). Les sections ci-dessous décrivent
> l'implémentation initiale 1 min / 5 min ; le mécanisme est identique pour 1 h.

---

## 1. Objectif du Step 2

Construire, à partir de la table Silver, deux tables Gold agrégées :

| Table | Granularité | Usage |
|---|---|---|
| `s3a://lakehouse/gold/market_metrics_1m` | 1 ligne par `(symbol, minute)` | features ML fines |
| `s3a://lakehouse/gold/market_metrics_5m` | 1 ligne par `(symbol, tranche de 5 min)` | dashboards Superset |

Chaque ligne contient :

- les bougies OHLCV ;
- le VWAP ;
- les volumes acheteur/vendeur agressifs ;
- le ratio achat/vente ;
- la volatilité ;
- le nombre de trades.

Le script doit pouvoir tourner :

- en **streaming** (`--mode stream`) pour le temps réel ;
- en **reprocess** (`--mode reprocess`) pour le rejeu complet Kappa.

---

## 2. Commande et arguments

### 2.1. Arguments demandés

```text
--input-path   défaut : s3a://lakehouse/silver/trades
--mode         stream | reprocess
```

### 2.2. Arguments ajoutés

| Argument | Défaut | Utilité |
|---|---|---|
| `--output-1m` | `s3a://lakehouse/gold/market_metrics_1m` | sortie 1 min |
| `--output-5m` | `s3a://lakehouse/gold/market_metrics_5m` | sortie 5 min |
| `--checkpoint-root` | `s3a://lakehouse/gold/_checkpoints` | checkpoints streaming |
| `--watermark` | `2 minutes` | tolérance aux événements tardifs |
| `--trigger` | `1 minute` | intervalle des micro-batches |
| `--once` | désactivé | traite les données disponibles puis s'arrête (tests/démo) |
| `--input-format` | `auto` | `delta` ou `parquet` ; `auto` détecte `.parquet` |

### 2.3. Exemples

Rejeu complet sur le mock :

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File scripts/run_gold.ps1 `
  -Mode reprocess `
  -InputPath s3a://lakehouse/mock/silver/trades
```

Streaming continu sur la vraie table Silver :

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File scripts/run_gold.ps1 `
  -Mode stream `
  -InputPath s3a://lakehouse/silver/trades
```

Test rapide du streaming (traite l'existant puis s'arrête) :

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File scripts/run_gold.ps1 `
  -Mode stream -Once `
  -InputPath s3a://lakehouse/mock/silver/trades
```

Équivalent sans wrapper :

```bash
spark-submit build_gold_metrics.py \
  --input-path s3a://lakehouse/mock/silver/trades \
  --mode reprocess
```

> `scripts/run_gold.ps1` lance Spark en `local[2]` dans un conteneur one-shot.
> Pour utiliser le cluster `spark://spark-master:7077`, lancer `spark-submit`
> directement avec `--master spark://spark-master:7077` et les mêmes jars.

---

## 3. Architecture du traitement

```text
Silver Delta
  s3a://lakehouse/silver/trades
        │
        │  lecture batch ou streaming
        ▼
  withWatermark("event_time", "2 minutes")   [stream uniquement]
        │
        ▼
  groupBy("symbol", window("event_time", "1 minute" ou "5 minutes"))
        │
        ├── open_price  = min_by(price, struct(event_time, trade_id))
        ├── close_price = max_by(price, struct(event_time, trade_id))
        ├── high_price  = max(price)
        ├── low_price   = min(price)
        ├── total_volume = sum(quantity)
        ├── quote_volume = sum(quote_volume)
        ├── vwap         = sum(price * quantity) / sum(quantity)
        ├── buy_volume   = sum(quantity if is_buyer_maker = false)
        ├── sell_volume  = sum(quantity if is_buyer_maker = true)
        ├── buy_sell_ratio = buy_volume / (sell_volume + 1e-9)
        ├── volatility_1m/5m = stddev(log(price))
        └── trade_count  = count(trade_id)
        │
        ▼
  Delta partitionné par symbol
  s3a://lakehouse/gold/market_metrics_1m
  s3a://lakehouse/gold/market_metrics_5m
```

---

## 4. Formules et choix d'implémentation

### 4.1. Open et close déterministes

Un simple `first()` / `last()` dépend de l'ordre de lecture et n'est pas rejouable.  
Le script utilise :

```python
ordering = F.struct(F.col("event_time"), F.col("trade_id"))

F.min_by("price", ordering).alias("open_price")
F.max_by("price", ordering).alias("close_price")
```

Cela signifie :

- `open_price` = prix du trade dont `(event_time, trade_id)` est minimal ;
- `close_price` = prix du trade dont `(event_time, trade_id)` est maximal ;
- `trade_id` départage deux trades ayant exactement le même timestamp.

Le résultat est donc **déterministe** et identique entre un batch et un rejeu.

### 4.2. OHLC

| Métrique | Formule |
|---|---|
| `open_price` | premier prix ordonné par `(event_time, trade_id)` |
| `high_price` | `max(price)` |
| `low_price` | `min(price)` |
| `close_price` | dernier prix ordonné par `(event_time, trade_id)` |

### 4.3. Volumes

```text
total_volume = sum(quantity)
quote_volume = sum(quote_volume)
```

`quote_volume` est déjà calculé dans Silver (`price * quantity`). On le somme directement pour éviter de recalculer un produit décimal dans Gold.

### 4.4. VWAP

```text
vwap = sum(price * quantity) / sum(quantity)
```

C'est le prix moyen pondéré par les volumes échangés, pas une moyenne simple des prix.

### 4.5. Buy / sell et microstructure

Dans Binance, `is_buyer_maker = true` signifie que l'acheteur est **maker** : c'est donc le vendeur qui est agressif.

Le script applique la convention demandée :

```text
buy_volume  = volume où is_buyer_maker = false   (acheteur agressif)
sell_volume = volume où is_buyer_maker = true    (vendeur agressif)
buy_sell_ratio = buy_volume / (sell_volume + 1e-9)
```

Le `+ 1e-9` évite une division par zéro. Si `sell_volume = 0`, le ratio devient très grand ; pour un dashboard, il faudra éventuellement le plafonner ou l'afficher comme `NULL`.

### 4.6. Volatilité

Le script calcule :

```text
volatility_1m = stddev(log(price)) sur la fenêtre 1 min
volatility_5m = stddev(log(price)) sur la fenêtre 5 min
```

Pourquoi `log(price)` plutôt que le prix brut ?

- le prix varie autour de 96 000 pour BTC et de 190 pour SOL : un écart-type brut n'est pas comparable entre symboles ;
- `log(price)` rend la volatilité relative et plus proche d'une volatilité financière ;
- c'est stable et calculable directement en agrégation, y compris en streaming.

Limite : ce n'est pas un écart-type des **rendements** `log(P_t / P_{t-1})`. C'est un proxy de volatilité des log-prix. Le cahier des charges autorise « rendements logarithmiques **ou** prix » ; ce choix est documenté et pourra être raffiné plus tard avec une fenêtre ordonnée et `lag`.

### 4.7. Ratio achat/vente et moyenne des ratios

Deux calculs différents sont possibles :

- **ratio des sommes** : `sum(buy_volume) / sum(sell_volume)` ;
- **moyenne des ratios** : `avg(buy_volume / sell_volume)` par fenêtre.

Le script stocke le ratio **par fenêtre** dans `buy_sell_ratio`. Si on agrège ensuite plusieurs fenêtres, il faut utiliser le ratio des sommes, pas la moyenne des ratios (la moyenne de ratios n'est pas mathématiquement le ratio global).

Sur le mock complet :

```text
sum(buy_volume)  = 19 811,72
sum(sell_volume) = 18 057,84
ratio global     = 1,097
```

Alors que la moyenne des ratios par fenêtre est autour de 1,28 : l'écart est normal (Jensen, petites fenêtres, volumes différents).

---

## 5. Fenêtres et watermark

### 5.1. Fenêtres event-time

```python
F.window("event_time", "1 minute")
F.window("event_time", "5 minutes")
```

Spark crée des fenêtres **basées sur le temps de l'événement**, pas sur l'heure d'arrivée. C'est indispensable pour un rejeu Kappa : le résultat dépend des données, pas de l'ordre d'ingestion.

Les fenêtres sont alignées sur l'epoch Unix :

```text
00:00:00 → 00:00:59.999
00:05:00 → 00:05:59.999
```

### 5.2. Watermark de 2 minutes

En streaming :

```python
silver = silver.withWatermark("event_time", "2 minutes")
```

Signification :

- Spark garde un état pour les fenêtres récentes ;
- un événement dont `event_time` est plus vieux que `max(event_time vu) - 2 minutes` est considéré comme trop tardif ;
- en `outputMode("append")`, une fenêtre n'est émise qu'une fois que le watermark a dépassé sa fin.

Conséquence pratique : **les 2 dernières minutes de données ne sont pas encore écrites** à la fin d'un test `--once`. C'est normal. En production continue, elles le seront au micro-batch suivant.

### 5.3. En mode reprocess

Le watermark n'est pas appliqué : toutes les données sont déjà disponibles, il n'y a pas d'événement « tardif » au sens streaming. Le batch agrège donc **toutes** les fenêtres, y compris les dernières.

C'est pour cela que :

| Mode | Lignes 1 min | Lignes 5 min | Trades agrégés |
|---|---:|---:|---:|
| `reprocess` | 1 656 | 333 | 50 000 |
| `stream --once` (test) | 1 651 | 328 | 49 868 / 49 558 |

L'écart correspond aux dernières minutes non finalisées par le watermark, pas à une perte de données.

---

## 6. Écriture Delta

### 6.1. Mode reprocess

```python
metrics.write.format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", "true") \
    .partitionBy("symbol") \
    .save(output_path)
```

- `overwrite` : reconstruit toute la table ;
- `overwriteSchema` : accepte un schéma modifié lors du développement ;
- `partitionBy("symbol")` : crée `symbol=BNBUSDT/`, `symbol=BTCUSDT/`, etc.

### 6.2. Mode stream

```python
metrics.writeStream.format("delta") \
    .outputMode("append") \
    .option("checkpointLocation", checkpoint) \
    .partitionBy("symbol") \
    .trigger(processingTime="1 minute") \
    .start(output_path)
```

Chaque fenêtre a son propre checkpoint :

```text
s3a://lakehouse/gold/_checkpoints/market_metrics_1m
s3a://lakehouse/gold/_checkpoints/market_metrics_5m
```

Le checkpoint contient :

- les offsets Delta déjà traités ;
- l'état du watermark ;
- les agrégats en cours.

Il permet de reprendre après un arrêt sans retraiter tout le flux.

### 6.3. Partitionnement

Les deux tables sont partitionnées par `symbol` :

```text
market_metrics_5m/
├── _delta_log/
├── symbol=BNBUSDT/
├── symbol=BTCUSDT/
├── symbol=ETHUSDT/
└── symbol=SOLUSDT/
```

Avantages :

- Superset filtre une paire sans lire les autres ;
- les fichiers restent petits ;
- la parallélisation est naturelle.

Limite : si le nombre de symboles augmente fortement, il faudra peut-être partitionner aussi par date (`window_start`).

---

## 7. Schéma produit

Schéma réel de `market_metrics_5m` :

| Colonne | Type Spark | Note |
|---|---|---|
| `symbol` | string | partition |
| `window_start` | timestamp | début de fenêtre |
| `window_end` | timestamp | fin de fenêtre |
| `open_price` | decimal(18,8) | premier prix |
| `high_price` | decimal(18,8) | max |
| `low_price` | decimal(18,8) | min |
| `close_price` | decimal(18,8) | dernier prix |
| `total_volume` | decimal(28,8) | somme des quantités |
| `quote_volume` | decimal(28,8) | somme des notionnels |
| `vwap` | decimal(38,8) | moyenne pondérée |
| `buy_volume` | decimal(28,8) | acheteur agressif |
| `sell_volume` | decimal(28,8) | vendeur agressif |
| `buy_sell_ratio` | double | ratio |
| `volatility_5m` | double | volatilité |
| `trade_count` | bigint | nombre de trades |

La table 1 min est identique, avec `volatility_1m` à la place de `volatility_5m`.

---

## 8. Résultats obtenus

### 8.1. Reprocess sur le mock

```text
[reprocess] 50,000 trades lus depuis s3a://lakehouse/mock/silver/trades
[reprocess] market_metrics_1m -> ... (1,656 lignes, partitionné par symbol)
[reprocess] market_metrics_5m -> ... (333 lignes, partitionné par symbol)
```

Répartition 5 min :

| Symbole | Lignes 5 min |
|---|---:|
| BNBUSDT | 83 |
| BTCUSDT | 84 |
| ETHUSDT | 84 |
| SOLUSDT | 82 |
| **Total** | **333** |

### 8.2. Contrôles d'intégrité

Requêtes Spark SQL exécutées :

```sql
SELECT COUNT(*) AS rows,
       SUM(CASE WHEN high_price < open_price
                 OR high_price < close_price
                 OR low_price > open_price
                 OR low_price > close_price
                THEN 1 ELSE 0 END) AS bad_ohlc,
       SUM(CASE WHEN ABS(buy_volume + sell_volume - total_volume) > 0.000001
                THEN 1 ELSE 0 END) AS bad_volume,
       SUM(CASE WHEN vwap < low_price OR vwap > high_price
                THEN 1 ELSE 0 END) AS bad_vwap,
       SUM(CASE WHEN window_end - window_start <> INTERVAL 5 MINUTES
                THEN 1 ELSE 0 END) AS bad_window
FROM delta.`s3a://lakehouse/gold/market_metrics_5m`;
```

Résultat :

```text
rows=333  bad_ohlc=0  bad_volume=0  bad_vwap=0  bad_window=0
```

Contrôle du nombre de trades :

```sql
SELECT COUNT(*) AS rows, SUM(trade_count) AS trades
FROM delta.`s3a://lakehouse/gold/market_metrics_1m`;
```

Résultat :

```text
rows=1656  trades=50000
```

Chaque trade Silver est donc bien compté exactement une fois dans Gold 1 min.

### 8.3. Exemple de ligne 5 min

```text
BNBUSDT | 2025-01-01 00:00:00
open_price   = 699.99810162
high_price   = 701.70931420
low_price    = 699.75266409
close_price  = 701.70783012
total_volume = 71.63908653
quote_volume = 50169.15992987
vwap         = 700.30429437
buy_volume   = 33.84884788
sell_volume  = 37.79023865
buy_sell_ratio = 0.8957
volatility_5m  = 0.0006596
trade_count    = 129
```

### 8.4. Test du streaming

```text
[stream] market_metrics_1m démarré ...
[stream] market_metrics_5m démarré ...
[stream] traitement availableNow terminé
```

Résultat :

```text
stream_1m : 1 651 lignes, 49 868 trades
stream_5m : 328 lignes, 49 558 trades
```

L'écart avec le reprocess est attendu : les dernières fenêtres ne sont pas encore validées par le watermark de 2 minutes.

---

## 9. Mode stream vs mode reprocess

| Critère | `stream` | `reprocess` |
|---|---|---|
| Source | `readStream` Delta | `read` Delta |
| Watermark | oui, 2 min | non |
| Écriture | `append` | `overwrite` |
| Checkpoint | oui | non |
| Démarrage | continu | one-shot |
| Usage | temps réel | rejeu Kappa / démo |
| Dernières 2 min | non finalisées | incluses |

### 9.1. Procédure de rejeu Kappa

Pour rejouer proprement après un changement de logique :

1. arrêter le stream Gold ;
2. supprimer ou archiver les checkpoints :
   `s3a://lakehouse/gold/_checkpoints/market_metrics_1m` et `..._5m` ;
3. lancer `--mode reprocess` sur toute la table Silver ;
4. relancer `--mode stream` avec des checkpoints neufs.

Pourquoi supprimer les checkpoints ? Parce qu'ils contiennent des offsets et un état d'agrégation qui ne correspondent plus à la nouvelle table. Réutiliser un checkpoint après un `overwrite` peut produire des doublons ou des erreurs de schéma.

---

## 10. Intégration avec la suite

### 10.1. Airflow

Le DAG pourra appeler :

```text
build_gold_metrics.py --mode reprocess
```

puis :

```text
build_gold_metrics.py --mode stream
```

En pratique, le stream tournera dans un service dédié, et Airflow déclenchera plutôt :

- les contrôles qualité ;
- le reprocess périodique ;
- le réentraînement ML ;
- l'inférence batch.

### 10.2. Superset

Superset se branchera sur le Thrift Server et requêtera :

```sql
SELECT symbol, window_start, close_price, vwap, buy_sell_ratio, volatility_5m
FROM gold.market_metrics_5m
WHERE window_start >= ...
```

Il faudra donc :

- exposer les tables via Spark SQL / Thrift ;
- ou créer un catalogue Hive/Unity Catalog.

### 10.3. ML

La table 1 min servira au feature engineering :

- lags de `close_price` ;
- SMA/EMA ;
- RSI ;
- déséquilibre achat/vente ;
- volatilité ;
- cible `label_up_next`.

`train_ml_model.py` devra être adapté aux nouveaux noms de colonnes (`close_price` et non `close`, etc.).

---

## 11. Limites connues

1. **Volatilité** : `stddev(log(price))`, pas `stddev(log return)`. C'est un proxy documenté.
2. **Dernières minutes en streaming** : non émises avant le passage du watermark. C'est le comportement normal de `append`.
3. **Ratio achat/vente** : peut exploser si `sell_volume = 0` ; à plafonner côté BI.
4. **Pas de `return_1m` ni `label_up_next`** dans Gold pour l'instant : à ajouter au Step 3 (feature engineering).
5. **Pas de déduplication Gold** : si le stream est relancé avec un checkpoint neuf sur les mêmes données, il peut y avoir des doublons. Le reprocess, lui, écrase.
6. **Pas de `VACUUM`** : les anciens fichiers Delta s'accumulent.
7. **Pas de metastore** : les tables sont accédées par chemin, pas par nom.
8. **Lectures multiples en streaming** : les requêtes 1 min, 5 min et 1 h lisent chacune le flux trades et le flux depth. C'est acceptable pour ce volume, mais on pourrait factoriser avec `foreachBatch`.

---

## 12. Dépannage

### `FileNotFoundException: /tmp/.ivy2/cache/...`

Le volume Ivy est vide ou mal propriétaire. Initialiser :

```powershell
docker run --rm -v spark-ivy:/tmp/.ivy2 --user 0:0 --entrypoint /bin/sh apache/spark:3.5.1 `
  -c "mkdir -p /tmp/.ivy2/cache /tmp/.ivy2/jars && chown -R 185:185 /tmp/.ivy2"
```

### `AQE is not supported in streaming`

Message bénin : Spark désactive l'Adaptive Query Execution pour les requêtes streaming. Aucune action nécessaire.

### Le stream ne voit aucune nouvelle donnée

Vérifier :

- que la table Silver reçoit bien des écritures ;
- que le checkpoint n'est pas déjà à jour ;
- que le watermark n'a pas déjà dépassé les nouvelles données.

### Le stream s'arrête immédiatement

Avec `--once`, c'est normal : `availableNow` traite l'existant puis s'arrête. Sans `--once`, le script reste actif.

### Les dernières minutes manquent

C'est le watermark. Utiliser `--mode reprocess` pour un snapshot complet, ou attendre les micro-batches suivants.

---

## 13. Fichiers concernés

| Fichier | Rôle |
|---|---|
| `spark_jobs/build_gold_metrics.py` | job Gold principal |
| `spark_jobs/common.py` | session Spark + config S3A |
| `scripts/run_gold.ps1` | wrapper Docker/spark-submit |
| `contracts/schemas.md` | contrat Gold mis à jour |
| `docs/TECHNOLOGIES.md` | technologies utilisées |
| `docs/STEP2_GOLD.md` | ce document |

---

## 14. Conclusion

Le pipeline Silver → Gold est opérationnel :

- granularités 1 min, 5 min et 1 h ;
- OHLCV, VWAP, volumes buy/sell, ratio, volatilité, trade_count ;
- `order_book_imbalance`, `spread`, `mid_price` issus de Silver depth ;
- open/close déterministes ;
- watermark de 2 minutes en streaming ;
- écriture Delta partitionnée par symbole ;
- mode `reprocess` pour le rejeu Kappa ;
- mode `stream` pour le temps réel ;
- résultats vérifiés : 1 656 lignes 1 min, 333 lignes 5 min, 28 lignes 1 h, 50 000 trades agrégés.

La suite (feature engineering, MLlib, backtest, inférence) est décrite dans
[STEP3_ML.md](STEP3_ML.md). L'intégration MLflow reste prise en charge par M3.

---

## 15. Ajout de la fenêtre 1 h

Le job produit désormais une troisième table :

```text
s3a://lakehouse/gold/market_metrics_1h
```

avec la colonne `volatility_1h`. Sur le mock : 28 lignes (7 par symbole).

Commande :

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File scripts/run_gold.ps1 `
  -Mode reprocess `
  -InputPath s3a://lakehouse/mock/silver/trades `
  -DepthPath s3a://lakehouse/mock/silver/depth
```

---

## 16. Ajout du carnet d'ordres

### 16.1. Contrat Silver depth

Le mock depth est généré par `mocks/generate_depth_mock.py` et uploadé vers :

```text
s3a://lakehouse/mock/silver/depth
```

Colonnes :

| Colonne | Type |
|---|---|
| `symbol` | string |
| `event_time` | timestamp |
| `best_bid` | decimal(18,8) |
| `best_ask` | decimal(18,8) |
| `bid_volume` | decimal(18,8) |
| `ask_volume` | decimal(18,8) |
| `ingestion_time` | timestamp |

### 16.2. Calculs

```text
spread = best_ask - best_bid
mid_price = (best_ask + best_bid) / 2
order_book_imbalance = (bid_volume - ask_volume) / (bid_volume + ask_volume + 1e-9)
```

Les snapshots depth sont agrégés par `(symbol, fenêtre)` :

- moyenne de l'imbalance ;
- moyenne du spread ;
- moyenne du mid price.

Le résultat est joint aux métriques de trades sur
`(symbol, window_start, window_end)`.

### 16.3. Streaming

Le join stream-stream a nécessité un watermark sur la clé de jointure
`window_end` (en plus du watermark `event_time`). Sans cela, Spark refuse le
`left outer join` entre deux flux. Le batch et le stream produisent le même
schéma.

### 16.4. Résultat

```text
market_metrics_1m : 1 656 lignes, order_book_imbalance non nul partout
market_metrics_5m : 333 lignes, order_book_imbalance non nul partout
market_metrics_1h : 28 lignes
```

Si la table depth n'est pas fournie, `--no-depth` permet de continuer avec des
colonnes `order_book_imbalance`, `spread` et `mid_price` à NULL.
