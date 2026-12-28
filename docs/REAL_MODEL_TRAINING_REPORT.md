# Rapport technique — modèle réel Binance v2 corrigé

**Date :** 28 décembre 2026
**Modèle retenu :** `gbt_real_v2`
**Features :** 54 features enrichies + labels corrigés
**Protocole :** walk-forward 3 folds + test final de 30 jours, avec purge temporelle
**Résultat honnête :** accuracy test **51,73 %**, ROC AUC **0,5237** — signal très faible

> **Modèle réellement utile :** le modèle de direction ci-dessous reste proche du
> hasard. Le modèle de **risque de volatilité à 15 minutes** est, lui, performant
> (AUC 0,8611) : voir
> [RISK_MODEL_TECHNICAL_REPORT.md](RISK_MODEL_TECHNICAL_REPORT.md).

> **Correction importante.** Le premier entraînement réel du 27/12/2026 avait
> produit accuracy 70,92 % et AUC 0,7879. Ces chiffres étaient **invalides** :
> une erreur de jointure transformait la cible « futur t+5 » en « passé t-5 ».
> Le modèle pouvait alors récupérer un rendement passé connu via `return_5m`.
> Le bug a été corrigé dans `build_features.py` et `build_features_v2.py`.
> Tous les anciens modèles et rapports sont marqués comme obsolètes.
> Ce rapport remplace les résultats précédents.

---

## 1. Objectif

Améliorer le modèle de prédiction de hausse/ baisse à **5 minutes** sur données
réelles Binance, avec :

1. un historique plus long : **180 jours** ;
2. un ensemble enrichi de **54 features** ;
3. une validation **walk-forward** sur 3 folds ;
4. une purge des labels chevauchants entre train et validation ;
5. un test final de **30 jours** jamais utilisé pour les choix ;
6. une évaluation honnête, sans fuite de données.

---

## 2. Correction du bug de label

### 2.1. Le bug

L'ancien code faisait :

```python
future = df.select(
    symbol,
    (window_start + 5 minutes).alias("_future_window_start"),
    close.alias("_future_close"),
)
df.join(future, df.window_start == future._future_window_start)
```

La condition `df.window_start == future.window_start + 5` sélectionne la ligne
située **5 minutes avant**, pas après.

Le label réellement calculé était donc :

```text
close(t - 5) / close(t) - 1
```

au lieu de :

```text
close(t + 5) / close(t) - 1
```

### 2.2. Pourquoi cela expliquait les faux bons scores

La feature `return_5m` est exactement le rendement passé de 5 minutes. Avec le
label inversé, elle était presque parfaitement corrélée au label.

Mesures avant correction :

```text
univariate AUC de return_5m = 0,99998
```

Mesures après correction :

```text
univariate AUC de return_5m = 0,52388
```

L'accuracy est passée de 70,92 % à 51,73 %. Le backtest de +150 % est devenu
négatif. Les anciens résultats n'étaient donc pas une performance de marché :
ils étaient un artefact de leakage.

### 2.3. Correction appliquée

La jointure correcte est :

```python
df.join(
    future,
    (df.symbol == future.symbol)
    & ((df.window_start + 5 minutes) == future.window_start)
)
```

Vérification manuelle sur BTCUSDT :

```text
2026-10-15 00:00 UTC
close(t)          = 81 688,01
close(t + 5 min)  = 81 795,01
target_return_5m  = +0,00131
label_up_next     = 1
```

La même correction a été appliquée à `build_features.py` (mock) et
`build_features_v2.py` (réel).

Les anciennes tables 60 jours (`ml_features_real_1m`, `ml_runs_real`,
`models/gbt_real_v1`, `models/rf_real_v1`) sont conservées uniquement pour
l'audit : leurs labels sont faux et elles ne doivent plus être utilisées.

---

## 3. Données réelles

### 3.1. Source

API publique Binance :

```text
https://api.binance.com/api/v3/klines
```

### 3.2. Paramètres

```text
Symbole        : BTCUSDT, ETHUSDT, BNBUSDT, SOLUSDT
Intervalle     : 1 minute
Période        : 180 jours
Début UTC      : 2026-07-01 13:36
Fin UTC        : 2026-12-28 13:35
```

Script : `scripts/fetch_binance_klines.py`.

Collecte :

- 260 appels API par symbole ;
- 1 000 bougies par appel ;
- 1 036 800 lignes au total ;
- 259 200 bougies par symbole
  (`180 × 1 440`) ;
- aucune duplication ;
- aucun OHLC invalide ;
- aucun volume négatif.

### 3.3. Stockage

```text
data/binance_klines_1m_180d.parquet                 # local, ignoré par Git
s3a://lakehouse/real/klines_1m_180d                 # copie Delta brute
s3a://lakehouse/gold/real_market_metrics_1m_180d    # Gold réel 180 jours
```

---

## 4. Construction du Gold réel

Script : `spark_jobs/klines_to_gold_metrics.py`.

### 4.1. Champs

| Champ | Calcul |
|---|---|
| `window_start` | ouverture de la kline |
| `window_end` | `window_start + 1 minute` |
| OHLC | champs Binance |
| `total_volume` | volume en actif de base |
| `quote_volume` | volume en USDT |
| `vwap` | `quote_volume / total_volume` |
| `buy_volume` | `taker_buy_base_volume` |
| `sell_volume` | `total_volume - buy_volume` |
| `buy_sell_ratio` | `buy_volume / (sell_volume + ε)` |
| `trade_count` | nombre de trades de la kline |
| `volatility_1m` | estimateur de Parkinson |
| `order_book_imbalance` | `NULL` |
| `spread` | `NULL` |
| `mid_price` | `NULL` |

### 4.2. Volatilité

Faute de trades individuels dans les klines :

```text
volatility_1m = sqrt( ln(high / low)² / (4 × ln 2) )
```

C'est une approximation de la volatilité intra-barre, différente de la
volatilité des trades du mock.

### 4.3. Contrôles

```text
Lignes Gold réelles           : 1 036 800
Doublons (symbol, window)     : 0
OHLC incohérents              : 0
Volumes négatifs              : 0
Symboles                      : 4
```

---

## 5. Features v2 — 54 features

Script : `spark_jobs/build_features_v2.py`.

Toutes les features sont calculées à partir de `t` et du passé uniquement.

### 5.1. Features de base (12)

```text
return_1m, log_return_1m,
sma_5, sma_15, ema_5, ema_15,
rsi_14, volume_sma_5, volume_ratio,
volatility_1m, buy_sell_ratio, trade_count
```

### 5.2. Rendements multi-horizons (4)

```text
return_5m, return_15m, return_30m, return_60m
```

### 5.3. Volatilité et range (6)

```text
volatility_5m, volatility_15m, volatility_60m,
atr_14, high_low_range, close_location
```

- `volatility_5/15/60m` : écart-type glissant des log-rendements ;
- `atr_14` : Average True Range 14 périodes, normalisé par le prix ;
- `high_low_range` : `(high - low) / close` ;
- `close_location` : position du close dans le range `[low, high]`.

### 5.4. Momentum et bandes (7)

```text
rsi_7, rsi_28, macd, macd_signal, macd_hist,
bb_pctb_20, bb_width_20
```

- RSI 7 / 14 / 28 ;
- MACD 12/26 avec signal EMA 9 ;
- Bollinger 20 périodes à 2 écarts-types.

### 5.5. Volume, activité, pression (8)

```text
volume_sma_15, volume_ratio_15, volume_zscore_60,
trade_count_sma_15, trade_count_ratio_15,
buy_sell_ratio_sma_5, buy_volume_share, vwap_gap
```

### 5.6. Calendrier (4)

```text
hour_sin, hour_cos, dow_sin, dow_cos
```

Encodage cyclique de l'heure UTC et du jour de la semaine.

### 5.7. Features cross-asset (13)

```text
market_return_1m, market_return_15m,
market_volatility_15m, market_rsi_14,
market_dispersion_1m,
breadth_up_1m, breadth_up_15m,
btc_return_1m, btc_return_15m,
btc_rsi_14, btc_volatility_15m,
relative_return_1m, relative_return_15m
```

Ces features utilisent uniquement les bougies du même timestamp `t` pour les
4 symboles ; elles ne regardent pas dans le futur.

### 5.8. Features de carnet

`order_book_imbalance` et `spread` ne sont pas disponibles sur les klines :
elles ne sont pas utilisées dans ce modèle v2. Un futur modèle avec depth réel
pourra les ajouter.

### 5.9. Type de labels

```text
target_return_5m = close(t + 5 min) / close(t) - 1
label_up_next    = 1 si close(t + 5) > close(t), sinon 0
```

La jointure utilise maintenant `future.window_start = current.window_start + 5 min`.

### 5.10. Volume final

```text
Lignes features v2                 : 1 036 800
Lignes avec label                  : 1 036 780
Lignes complètes pour modélisation  : 1 036 540
```

Les premières minutes (warm-up des indicateurs) et les dernières minutes sans
future sont exclues.

---

## 6. Protocole de validation

Script : `spark_jobs/walk_forward_real.py`.

### 6.1. Principe

- Test final = les **30 derniers jours** : `2026-11-28 13:31` → `2026-12-28 13:30` UTC.
- Le reste (150 jours) sert au développement.
- 3 folds de validation walk-forward de 20 jours chacun.
- Purge : on enlève les 5 dernières minutes de chaque ensemble d'entraînement
  avant le début de la validation ou du test.
- On ne sélectionne les configs que sur la validation ; le test final n'est
  utilisé qu'une fois après le choix.

### 6.2. Folds

| Fold | Train jusqu'à | Validation |
|---|---|---|
| 1 | 2026-09-29 13:20 | 2026-09-29 13:26 → 2026-10-19 13:25 |
| 2 | 2026-10-19 13:20 | 2026-10-19 13:26 → 2026-11-08 13:25 |
| 3 | 2026-11-08 13:20 | 2026-11-08 13:26 → 2026-11-28 13:25 |

Chaque validation contient 115 200 lignes (4 symboles × 28 800 minutes).

### 6.3. Test final

```text
Lignes : 172 800
Période : 30 jours × 4 symboles
```

---

## 7. Configs testées

### 7.1. `gbt_base12`

- 12 features de base ;
- GBT : `maxIter=50`, `maxDepth=5`, `stepSize=0.1`, `seed=42`.

### 7.2. `gbt_v2_50`

- 54 features v2 ;
- mêmes hyperparamètres.

### 7.3. `gbt_v2_deep`

- 54 features v2 ;
- `maxIter=100`, `maxDepth=6`, `stepSize=0.08`.

---

## 8. Résultats walk-forward

### 8.1. Par fold

| Fold | `gbt_base12` AUC | `gbt_v2_50` AUC | `gbt_v2_deep` AUC |
|---|---:|---:|---:|
| 1 | 0,5162 | 0,5174 | 0,5157 |
| 2 | 0,5196 | 0,5275 | 0,5233 |
| 3 | 0,5255 | 0,5265 | 0,5227 |
| **Moyenne** | **0,5204** | **0,5238** | **0,5205** |

### 8.2. Accuracy moyenne validation

| Config | Accuracy moyenne |
|---|---:|
| `gbt_base12` | 0,5178 |
| `gbt_v2_50` | 0,5192 |
| `gbt_v2_deep` | 0,5166 |

### 8.3. Sélection

Le meilleur config est **`gbt_v2_50`** :

```text
mean validation AUC = 0,52379
mean validation accuracy = 0,51915
```

Les 54 features apportent donc un petit gain par rapport aux 12 features de base
(+0,0034 d'AUC), mais ce gain reste très faible.

---

## 9. Résultat final sur le test de 30 jours

### 9.1. Métriques

| Métrique | Valeur |
|---|---:|
| Accuracy | **0,51727** |
| ROC AUC | **0,52371** |
| F1 | 0,49514 |
| Précision | 0,50177 |
| Rappel | 0,48868 |
| Baseline majoritaire | 0,51561 |
| Lignes de test | 172 800 |

Accuracy vs baseline : **+0,17 point de pourcentage seulement**.

### 9.2. Matrice de confusion

| | Prédit 0 | Prédit 1 |
|---|---:|---:|
| Réel 0 | 48 481 | 40 616 |
| Réel 1 | 42 799 | 40 904 |

### 9.3. Interprétation

Le modèle est **presque aléatoire** sur la direction à 5 minutes :

- AUC 0,5237 est très proche de 0,5 ;
- accuracy 51,73 % contre 51,56 % pour la classe majoritaire ;
- le F1 de 0,495 est faible ;
- la matrice de confusion montre presque autant de faux positifs que de vrais
  positifs.

### 9.4. Importance des features

Les plus importantes dans le modèle final :

| Feature | Importance |
|---|---:|
| `hour_cos` | 0,0864 |
| `hour_sin` | 0,0852 |
| `market_volatility_15m` | 0,0663 |
| `btc_volatility_15m` | 0,0646 |
| `dow_sin` | 0,0623 |
| `dow_cos` | 0,0413 |
| `btc_return_15m` | 0,0391 |
| `return_60m` | 0,0329 |
| `market_rsi_14` | 0,0290 |
| `volatility_60m` | 0,0284 |
| `btc_rsi_14` | 0,0273 |
| `market_return_15m` | 0,0267 |
| `return_30m` | 0,0236 |
| `volatility_5m` | 0,0218 |
| `rsi_28` | 0,0200 |

Le modèle utilise surtout des indications de **temps** (heure / jour) et de
volatilité de marché. Cela reste un signal très faible ; il ne faut pas
surinterpréter ces importances.

---

## 10. Backtest corrigé

Le backtest égal-pondéré sur le test final :

- 8 640 périodes de 5 minutes ;
- 16 265 signaux d'achat ;
- hit rate 49,80 % ;
- rendement stratégie **-56,70 %** ;
- buy & hold égal-pondéré **-14,06 %** ;
- max drawdown **-57,01 %** ;
- Sharpe non annualisé **-4,36**.

Conclusion : le modèle ne génère **aucun edge exploitable** et perd davantage
qu'un buy & hold passif sur cette période. Il ne faut pas l'utiliser pour du
trading.

Pour mémoire, l'ancien backtest du 27/12 (+150 %) était basé sur les labels
inversés et est invalide.

---

## 11. Test d'horizons alternatifs

Sur le fold 1, avec GBT et les 54 features :

| Horizon | AUC validation |
|---|---:|
| 15 minutes | 0,5225 |
| 30 minutes | 0,5218 |
| 60 minutes | 0,5202 |

Changer l'horizon n'améliore pas le signal. Le problème n'est pas seulement
l'horizon : les features prix/volume à court terme contiennent très peu
d'information prédictive sur la direction future.

---

## 12. MLflow

Modèle final :

```text
Expérience MLflow : binance_direction_real_v2
Run MLflow         : 32658d896cbf4da68af1b2ff91a94ba1
Modèle enregistré  : binance_direction_gbt_real_v2
Version            : 1
Statut             : READY
Chemin modèle      : s3a://lakehouse/models/gbt_real_v2
Table métriques    : s3a://lakehouse/gold/ml_runs_real_v2
Prédictions        : s3a://lakehouse/gold/ml_predictions_real_v2
```

Les anciens modèles `binance_direction_gbt_real` et `binance_direction_gbt`
ont été marqués `INVALID_LABEL_LEAKAGE` dans MLflow.

---

## 13. Reproductibilité

```powershell
# 1. Télécharger 180 jours de klines réelles
python scripts\fetch_binance_klines.py --days 180 --output data\binance_klines_1m_180d.parquet

# 2. Construire le Gold réel (180 jours)
docker run --rm --network projet-bigdata-binance_bigdata-net `
  -e MINIO_ROOT_USER=minioadmin -e MINIO_ROOT_PASSWORD=minioadmin123 `
  -e MINIO_ENDPOINT=http://minio:9000 `
  -v "${PWD}\spark_jobs:/opt/spark_jobs:ro" -v "${PWD}\data:/opt/data:ro" `
  lakehouse-spark:3.5.1 /opt/spark/bin/spark-submit --master local[4] `
  --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension `
  --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog `
  /opt/spark_jobs/klines_to_gold_metrics.py `
  --input-path /opt/data/binance_klines_1m_180d.parquet `
  --raw-output-path s3a://lakehouse/real/klines_1m_180d `
  --output-path s3a://lakehouse/gold/real_market_metrics_1m_180d

# 3. Construire les features v2 (label corrigé)
docker run --rm --network projet-bigdata-binance_bigdata-net `
  -e MINIO_ROOT_USER=minioadmin -e MINIO_ROOT_PASSWORD=minioadmin123 `
  -e MINIO_ENDPOINT=http://minio:9000 `
  -v "${PWD}\spark_jobs:/opt/spark_jobs:ro" `
  lakehouse-spark:3.5.1 /opt/spark/bin/spark-submit --master local[4] `
  --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension `
  --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog `
  /opt/spark_jobs/build_features_v2.py `
  --input-path s3a://lakehouse/gold/real_market_metrics_1m_180d `
  --output-path s3a://lakehouse/gold/ml_features_real_v2_1m --horizon 5

# 4. Walk-forward, sélection et test final
docker run --rm --user 0:0 --network projet-bigdata-binance_bigdata-net `
  -e MINIO_ROOT_USER=minioadmin -e MINIO_ROOT_PASSWORD=minioadmin123 `
  -e MINIO_ENDPOINT=http://minio:9000 `
  -v "${PWD}\spark_jobs:/opt/spark_jobs:ro" -v "${PWD}\data:/opt/data" `
  lakehouse-spark:3.5.1 /opt/spark/bin/spark-submit --master local[4] `
  --driver-memory 3g --conf spark.sql.shuffle.partitions=16 `
  --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension `
  --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog `
  /opt/spark_jobs/walk_forward_real.py `
  --output-json /opt/data/walk_forward_real_results.json `
  --final-model-version gbt_real_v2 `
  --final-model-path s3a://lakehouse/models/gbt_real_v2 `
  --metrics-table s3a://lakehouse/gold/ml_runs_real_v2

# 5. Inférence batch
# ... batch_inference.py avec features v2, modèle gbt_real_v2, sortie ml_predictions_real_v2

# 6. Analyse finale (matrice, importances, backtest)
# ... analyze_real_model.py --test-start "2026-11-28 13:31:00" --test-end "2026-12-28 13:30:00"
```

Preuves :

- `walk_forward_real.py` : résultats des folds et test final ;
- `docs/real_v2_walk_forward.json` ;
- `docs/real_v2_model_analysis.json` ;
- `spark_jobs/analyze_real_model.py` : analyse et backtest ;
- scripts de collecte / features / entraînement ci-dessus.

---

## 14. Conclusion technique

1. Le modèle précédent était invalidé par une **fuite temporelle** dans le label.
2. Après correction, un modèle enrichi de 54 features, évalué en walk-forward
   et testé sur 30 jours, obtient **AUC 0,5237** et **accuracy 51,73 %**.
3. Le gain par rapport à une baseline majoritaire est de **0,17 point**.
4. Les horizons 15/30/60 minutes ne montrent pas de meilleur signal.
5. Le backtest corrigé est **négatif**.
6. **Ce modèle n'est pas « very good » sur données réelles.** Le scénario
   « 70 % d'accuracy » venait du bug, pas du marché.

Pour réellement améliorer le modèle, il faudrait une source d'information
supplémentaire (carnet d'ordres, liquidations, open interest, funding, données
on-chain ou multi-timeframes plus riches) et/ou changer d'objectif (prévision
de volatilité ou de régime plutôt que direction à 5 minutes).
