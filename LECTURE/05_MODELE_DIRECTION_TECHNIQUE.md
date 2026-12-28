# Rapport technique â€” modÃ¨le rÃ©el Binance v2 corrigÃ©

**Date :** 28 dÃ©cembre 2026
**ModÃ¨le retenu :** `gbt_real_v2`
**Features :** 54 features enrichies + labels corrigÃ©s
**Protocole :** walk-forward 3 folds + test final de 30 jours, avec purge temporelle
**RÃ©sultat honnÃªte :** accuracy test **51,73 %**, ROC AUC **0,5237** â€” signal trÃ¨s faible

> **ModÃ¨le rÃ©ellement utile :** le modÃ¨le de direction ci-dessous reste proche du
> hasard. Le modÃ¨le de **risque de volatilitÃ© Ã  15 minutes** est, lui, performant
> (AUC 0,8611) : voir
> [03_MODELE_RISQUE_TECHNIQUE.md](03_MODELE_RISQUE_TECHNIQUE.md).

> **Correction importante.** Le premier entraÃ®nement rÃ©el du 27/12/2026 avait
> produit accuracy 70,92 % et AUC 0,7879. Ces chiffres Ã©taient **invalides** :
> une erreur de jointure transformait la cible Â« futur t+5 Â» en Â« passÃ© t-5 Â».
> Le modÃ¨le pouvait alors rÃ©cupÃ©rer un rendement passÃ© connu via `return_5m`.
> Le bug a Ã©tÃ© corrigÃ© dans `build_features.py` et `build_features_v2.py`.
> Tous les anciens modÃ¨les et rapports sont marquÃ©s comme obsolÃ¨tes.
> Ce rapport remplace les rÃ©sultats prÃ©cÃ©dents.

---

## 1. Objectif

AmÃ©liorer le modÃ¨le de prÃ©diction de hausse/ baisse Ã  **5 minutes** sur donnÃ©es
rÃ©elles Binance, avec :

1. un historique plus long : **180 jours** ;
2. un ensemble enrichi de **54 features** ;
3. une validation **walk-forward** sur 3 folds ;
4. une purge des labels chevauchants entre train et validation ;
5. un test final de **30 jours** jamais utilisÃ© pour les choix ;
6. une Ã©valuation honnÃªte, sans fuite de donnÃ©es.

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

La condition `df.window_start == future.window_start + 5` sÃ©lectionne la ligne
situÃ©e **5 minutes avant**, pas aprÃ¨s.

Le label rÃ©ellement calculÃ© Ã©tait donc :

```text
close(t - 5) / close(t) - 1
```

au lieu de :

```text
close(t + 5) / close(t) - 1
```

### 2.2. Pourquoi cela expliquait les faux bons scores

La feature `return_5m` est exactement le rendement passÃ© de 5 minutes. Avec le
label inversÃ©, elle Ã©tait presque parfaitement corrÃ©lÃ©e au label.

Mesures avant correction :

```text
univariate AUC de return_5m = 0,99998
```

Mesures aprÃ¨s correction :

```text
univariate AUC de return_5m = 0,52388
```

L'accuracy est passÃ©e de 70,92 % Ã  51,73 %. Le backtest de +150 % est devenu
nÃ©gatif. Les anciens rÃ©sultats n'Ã©taient donc pas une performance de marchÃ© :
ils Ã©taient un artefact de leakage.

### 2.3. Correction appliquÃ©e

La jointure correcte est :

```python
df.join(
    future,
    (df.symbol == future.symbol)
    & ((df.window_start + 5 minutes) == future.window_start)
)
```

VÃ©rification manuelle sur BTCUSDT :

```text
2026-10-15 00:00 UTC
close(t)          = 81 688,01
close(t + 5 min)  = 81 795,01
target_return_5m  = +0,00131
label_up_next     = 1
```

La mÃªme correction a Ã©tÃ© appliquÃ©e Ã  `build_features.py` (mock) et
`build_features_v2.py` (rÃ©el).

Les anciennes tables 60 jours (`ml_features_real_1m`, `ml_runs_real`,
`models/gbt_real_v1`, `models/rf_real_v1`) sont conservÃ©es uniquement pour
l'audit : leurs labels sont faux et elles ne doivent plus Ãªtre utilisÃ©es.

---

## 3. DonnÃ©es rÃ©elles

### 3.1. Source

API publique Binance :

```text
https://api.binance.com/api/v3/klines
```

### 3.2. ParamÃ¨tres

```text
Symbole        : BTCUSDT, ETHUSDT, BNBUSDT, SOLUSDT
Intervalle     : 1 minute
PÃ©riode        : 180 jours
DÃ©but UTC      : 2026-07-01 13:36
Fin UTC        : 2026-12-28 13:35
```

Script : `scripts/fetch_binance_klines.py`.

Collecte :

- 260 appels API par symbole ;
- 1 000 bougies par appel ;
- 1 036 800 lignes au total ;
- 259 200 bougies par symbole
  (`180 Ã— 1 440`) ;
- aucune duplication ;
- aucun OHLC invalide ;
- aucun volume nÃ©gatif.

### 3.3. Stockage

```text
data/binance_klines_1m_180d.parquet                 # local, ignorÃ© par Git
s3a://lakehouse/real/klines_1m_180d                 # copie Delta brute
s3a://lakehouse/gold/real_market_metrics_1m_180d    # Gold rÃ©el 180 jours
```

---

## 4. Construction du Gold rÃ©el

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
| `buy_sell_ratio` | `buy_volume / (sell_volume + Îµ)` |
| `trade_count` | nombre de trades de la kline |
| `volatility_1m` | estimateur de Parkinson |
| `order_book_imbalance` | `NULL` |
| `spread` | `NULL` |
| `mid_price` | `NULL` |

### 4.2. VolatilitÃ©

Faute de trades individuels dans les klines :

```text
volatility_1m = sqrt( ln(high / low)Â² / (4 Ã— ln 2) )
```

C'est une approximation de la volatilitÃ© intra-barre, diffÃ©rente de la
volatilitÃ© des trades du mock.

### 4.3. ContrÃ´les

```text
Lignes Gold rÃ©elles           : 1 036 800
Doublons (symbol, window)     : 0
OHLC incohÃ©rents              : 0
Volumes nÃ©gatifs              : 0
Symboles                      : 4
```

---

## 5. Features v2 â€” 54 features

Script : `spark_jobs/build_features_v2.py`.

Toutes les features sont calculÃ©es Ã  partir de `t` et du passÃ© uniquement.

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

### 5.3. VolatilitÃ© et range (6)

```text
volatility_5m, volatility_15m, volatility_60m,
atr_14, high_low_range, close_location
```

- `volatility_5/15/60m` : Ã©cart-type glissant des log-rendements ;
- `atr_14` : Average True Range 14 pÃ©riodes, normalisÃ© par le prix ;
- `high_low_range` : `(high - low) / close` ;
- `close_location` : position du close dans le range `[low, high]`.

### 5.4. Momentum et bandes (7)

```text
rsi_7, rsi_28, macd, macd_signal, macd_hist,
bb_pctb_20, bb_width_20
```

- RSI 7 / 14 / 28 ;
- MACD 12/26 avec signal EMA 9 ;
- Bollinger 20 pÃ©riodes Ã  2 Ã©carts-types.

### 5.5. Volume, activitÃ©, pression (8)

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

Ces features utilisent uniquement les bougies du mÃªme timestamp `t` pour les
4 symboles ; elles ne regardent pas dans le futur.

### 5.8. Features de carnet

`order_book_imbalance` et `spread` ne sont pas disponibles sur les klines :
elles ne sont pas utilisÃ©es dans ce modÃ¨le v2. Un futur modÃ¨le avec depth rÃ©el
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
Lignes complÃ¨tes pour modÃ©lisation  : 1 036 540
```

Les premiÃ¨res minutes (warm-up des indicateurs) et les derniÃ¨res minutes sans
future sont exclues.

---

## 6. Protocole de validation

Script : `spark_jobs/walk_forward_real.py`.

### 6.1. Principe

- Test final = les **30 derniers jours** : `2026-11-28 13:31` â†’ `2026-12-28 13:30` UTC.
- Le reste (150 jours) sert au dÃ©veloppement.
- 3 folds de validation walk-forward de 20 jours chacun.
- Purge : on enlÃ¨ve les 5 derniÃ¨res minutes de chaque ensemble d'entraÃ®nement
  avant le dÃ©but de la validation ou du test.
- On ne sÃ©lectionne les configs que sur la validation ; le test final n'est
  utilisÃ© qu'une fois aprÃ¨s le choix.

### 6.2. Folds

| Fold | Train jusqu'Ã  | Validation |
|---|---|---|
| 1 | 2026-09-29 13:20 | 2026-09-29 13:26 â†’ 2026-10-19 13:25 |
| 2 | 2026-10-19 13:20 | 2026-10-19 13:26 â†’ 2026-11-08 13:25 |
| 3 | 2026-11-08 13:20 | 2026-11-08 13:26 â†’ 2026-11-28 13:25 |

Chaque validation contient 115 200 lignes (4 symboles Ã— 28 800 minutes).

### 6.3. Test final

```text
Lignes : 172 800
PÃ©riode : 30 jours Ã— 4 symboles
```

---

## 7. Configs testÃ©es

### 7.1. `gbt_base12`

- 12 features de base ;
- GBT : `maxIter=50`, `maxDepth=5`, `stepSize=0.1`, `seed=42`.

### 7.2. `gbt_v2_50`

- 54 features v2 ;
- mÃªmes hyperparamÃ¨tres.

### 7.3. `gbt_v2_deep`

- 54 features v2 ;
- `maxIter=100`, `maxDepth=6`, `stepSize=0.08`.

---

## 8. RÃ©sultats walk-forward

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

### 8.3. SÃ©lection

Le meilleur config est **`gbt_v2_50`** :

```text
mean validation AUC = 0,52379
mean validation accuracy = 0,51915
```

Les 54 features apportent donc un petit gain par rapport aux 12 features de base
(+0,0034 d'AUC), mais ce gain reste trÃ¨s faible.

---

## 9. RÃ©sultat final sur le test de 30 jours

### 9.1. MÃ©triques

| MÃ©trique | Valeur |
|---|---:|
| Accuracy | **0,51727** |
| ROC AUC | **0,52371** |
| F1 | 0,49514 |
| PrÃ©cision | 0,50177 |
| Rappel | 0,48868 |
| Baseline majoritaire | 0,51561 |
| Lignes de test | 172 800 |

Accuracy vs baseline : **+0,17 point de pourcentage seulement**.

### 9.2. Matrice de confusion

| | PrÃ©dit 0 | PrÃ©dit 1 |
|---|---:|---:|
| RÃ©el 0 | 48 481 | 40 616 |
| RÃ©el 1 | 42 799 | 40 904 |

### 9.3. InterprÃ©tation

Le modÃ¨le est **presque alÃ©atoire** sur la direction Ã  5 minutes :

- AUC 0,5237 est trÃ¨s proche de 0,5 ;
- accuracy 51,73 % contre 51,56 % pour la classe majoritaire ;
- le F1 de 0,495 est faible ;
- la matrice de confusion montre presque autant de faux positifs que de vrais
  positifs.

### 9.4. Importance des features

Les plus importantes dans le modÃ¨le final :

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

Le modÃ¨le utilise surtout des indications de **temps** (heure / jour) et de
volatilitÃ© de marchÃ©. Cela reste un signal trÃ¨s faible ; il ne faut pas
surinterprÃ©ter ces importances.

---

## 10. Backtest corrigÃ©

Le backtest Ã©gal-pondÃ©rÃ© sur le test final :

- 8 640 pÃ©riodes de 5 minutes ;
- 16 265 signaux d'achat ;
- hit rate 49,80 % ;
- rendement stratÃ©gie **-56,70 %** ;
- buy & hold Ã©gal-pondÃ©rÃ© **-14,06 %** ;
- max drawdown **-57,01 %** ;
- Sharpe non annualisÃ© **-4,36**.

Conclusion : le modÃ¨le ne gÃ©nÃ¨re **aucun edge exploitable** et perd davantage
qu'un buy & hold passif sur cette pÃ©riode. Il ne faut pas l'utiliser pour du
trading.

Pour mÃ©moire, l'ancien backtest du 27/12 (+150 %) Ã©tait basÃ© sur les labels
inversÃ©s et est invalide.

---

## 11. Test d'horizons alternatifs

Sur le fold 1, avec GBT et les 54 features :

| Horizon | AUC validation |
|---|---:|
| 15 minutes | 0,5225 |
| 30 minutes | 0,5218 |
| 60 minutes | 0,5202 |

Changer l'horizon n'amÃ©liore pas le signal. Le problÃ¨me n'est pas seulement
l'horizon : les features prix/volume Ã  court terme contiennent trÃ¨s peu
d'information prÃ©dictive sur la direction future.

---

## 12. MLflow

ModÃ¨le final :

```text
ExpÃ©rience MLflow : binance_direction_real_v2
Run MLflow         : 32658d896cbf4da68af1b2ff91a94ba1
ModÃ¨le enregistrÃ©  : binance_direction_gbt_real_v2
Version            : 1
Statut             : READY
Chemin modÃ¨le      : s3a://lakehouse/models/gbt_real_v2
Table mÃ©triques    : s3a://lakehouse/gold/ml_runs_real_v2
PrÃ©dictions        : s3a://lakehouse/gold/ml_predictions_real_v2
```

Les anciens modÃ¨les `binance_direction_gbt_real` et `binance_direction_gbt`
ont Ã©tÃ© marquÃ©s `INVALID_LABEL_LEAKAGE` dans MLflow.

---

## 13. ReproductibilitÃ©

```powershell
# 1. TÃ©lÃ©charger 180 jours de klines rÃ©elles
python scripts\fetch_binance_klines.py --days 180 --output data\binance_klines_1m_180d.parquet

# 2. Construire le Gold rÃ©el (180 jours)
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

# 3. Construire les features v2 (label corrigÃ©)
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

# 4. Walk-forward, sÃ©lection et test final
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

# 5. InfÃ©rence batch
# ... batch_inference.py avec features v2, modÃ¨le gbt_real_v2, sortie ml_predictions_real_v2

# 6. Analyse finale (matrice, importances, backtest)
# ... analyze_real_model.py --test-start "2026-11-28 13:31:00" --test-end "2026-12-28 13:30:00"
```

Preuves :

- `walk_forward_real.py` : rÃ©sultats des folds et test final ;
- `docs/real_v2_walk_forward.json` ;
- `docs/real_v2_model_analysis.json` ;
- `spark_jobs/analyze_real_model.py` : analyse et backtest ;
- scripts de collecte / features / entraÃ®nement ci-dessus.

---

## 14. Conclusion technique

1. Le modÃ¨le prÃ©cÃ©dent Ã©tait invalidÃ© par une **fuite temporelle** dans le label.
2. AprÃ¨s correction, un modÃ¨le enrichi de 54 features, Ã©valuÃ© en walk-forward
   et testÃ© sur 30 jours, obtient **AUC 0,5237** et **accuracy 51,73 %**.
3. Le gain par rapport Ã  une baseline majoritaire est de **0,17 point**.
4. Les horizons 15/30/60 minutes ne montrent pas de meilleur signal.
5. Le backtest corrigÃ© est **nÃ©gatif**.
6. **Ce modÃ¨le n'est pas Â« very good Â» sur donnÃ©es rÃ©elles.** Le scÃ©nario
   Â« 70 % d'accuracy Â» venait du bug, pas du marchÃ©.

Pour rÃ©ellement amÃ©liorer le modÃ¨le, il faudrait une source d'information
supplÃ©mentaire (carnet d'ordres, liquidations, open interest, funding, donnÃ©es
on-chain ou multi-timeframes plus riches) et/ou changer d'objectif (prÃ©vision
de volatilitÃ© ou de rÃ©gime plutÃ´t que direction Ã  5 minutes).

