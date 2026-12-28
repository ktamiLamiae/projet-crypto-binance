# Rapport technique — modèle de risque « volatilité élevée à 15 minutes »

**Date :** 28 décembre 2026  
**Modèle :** `risk_gbt_vol15_v1`  
**Cible :** probabilité que la volatilité réalisée des 15 prochaines minutes soit élevée  
**AUC test :** **0,8611** — accuracy **77,57 %** — F1 **0,7872**

---

## 1. Pourquoi un modèle de risque plutôt qu'un modèle de direction ?

Le modèle de direction à 5 minutes, corrigé du bug de label, plafonne à :

```text
AUC test : 0,5237
accuracy  : 51,73 %
```

soit un signal quasi inexistant. Ajouter des features, allonger l'historique et
tester 15/30/60 minutes n'a pas changé cette conclusion.

En revanche, la **volatilité est fortement autocorrélée** : les périodes agitées
sont suivies de périodes agitées. Un modèle qui prévoit le **régime de
volatilité** des 15 prochaines minutes est donc beaucoup plus utile pour :

- ajuster la taille des positions ;
- réduire le levier quand le risque augmente ;
- élargir les stops ou éviter les périodes instables ;
- déclencher des alertes de risque ;
- filtrer les périodes où le modèle de direction est le moins fiable.

Ce n'est **pas un modèle de rendement** : il ne dit ni hausse ni baisse. C'est un
modèle de **gestion du risque**.

---

## 2. Cible du modèle

### 2.1. Définition

Pour chaque minute `t` et chaque symbole :

1. calculer les log-rendements 1 minute ;
2. prendre les **15 prochains** log-rendements `t+1 ... t+15` ;
3. calculer leur écart-type :

```text
future_vol_15m = stddev( log_return_1m(t+1), ..., log_return_1m(t+15) )
```

C'est une volatilité réalisée forward de 15 minutes.

### 2.2. Label binaire

Le seuil « volatilité élevée » est le **75e percentile** de `future_vol_15m`
calculé **uniquement sur l'ensemble d'entraînement** :

```text
label_high_vol = 1 si future_vol_15m > percentile_75(train), sinon 0
```

Ce seuil est recalculé pour chaque fold et pour le modèle final. Il n'est jamais
calculé sur la validation ou le test.

Le seuil final était :

```text
0,00065535 (volatilité 1 minute, en unité de log-rendement)
```

---

## 3. Données et features

### 3.1. Données

- 180 jours de klines Binance 1 minute ;
- BTCUSDT, ETHUSDT, BNBUSDT, SOLUSDT ;
- 1 036 800 lignes brutes ;
- 1 036 552 lignes exploitables après suppression des features/labels manquants ;
- période : 2026-07-01 → 2026-12-28 UTC.

### 3.2. Features

Les 54 features v2 sont utilisées :

- rendements 1/5/15/30/60 minutes ;
- SMA/EMA, RSI 7/14/28, MACD, Bollinger ;
- volatilité 1/5/15/60 minutes, ATR 14, range, close location ;
- volumes, nombre de trades, ratios d'activité ;
- pression acheteur et VWAP gap ;
- heure/jour cycliques ;
- features cross-asset : marché, BTC, breadth, dispersion.

Toutes sont causales : elles ne regardent que `t` et le passé.

---

## 4. Protocole de validation

Script : `spark_jobs/walk_forward_volatility.py`.

### 4.1. Folds walk-forward

- 3 folds de validation de 20 jours ;
- purge de **15 minutes** entre la fin du train et le début de la validation,
  car le target utilise 15 retours futurs ;
- sélection uniquement sur l'AUC moyenne de validation ;
- test final réservé après la sélection.

### 4.2. Dates

```text
Développement : 2026-07-01 → 2026-11-28
Test final    : 2026-11-28 13:34 → 2026-12-28 13:18 UTC
Lignes test   : 172 740
```

Les 15 dernières minutes de chaque symbole sont exclues du test car leur target
15 minutes n'est pas entièrement observable.

### 4.3. Baseline de persistance

Pour vérifier que le GBT apporte vraiment quelque chose, on compare à la
**volatilité passée des 15 dernières minutes** (`volatility_15m`) utilisée
directement comme score.

```text
AUC moyenne baseline persistance : 0,8506
AUC moyenne GBT v2_50             : 0,8889
```

Le GBT apporte donc un gain de **+0,038** d'AUC par rapport à la simple
persistance de la volatilité.

---

## 5. Configs testées

| Config | Paramètres | AUC validation moyenne | Accuracy validation moyenne |
|---|---|---:|---:|
| **risk_gbt_50** | maxIter 50, maxDepth 5, stepSize 0,1 | **0,8889** | **82,77 %** |
| risk_gbt_deep | maxIter 100, maxDepth 6, stepSize 0,08 | 0,8885 | 82,58 % |

Le config **`risk_gbt_50`** est retenu : même performance (légèrement meilleure)
avec moins de complexité.

### 5.1. Résultats par fold — `risk_gbt_50`

| Fold | AUC | Accuracy | F1 | Taux de vol élevée |
|---|---:|---:|---:|---:|
| 1 | 0,9019 | 86,30 % | 0,6702 | 22,5 % |
| 2 | 0,8920 | 84,43 % | 0,6781 | 27,4 % |
| 3 | 0,8729 | 77,59 % | 0,7810 | 56,7 % |

Le taux de vol élevée varie fortement selon le régime de marché, mais l'AUC
reste au-dessus de 0,87 sur les trois folds.

### 5.2. Baseline persistance par fold

| Fold | AUC baseline |
|---|---:|
| 1 | 0,8682 |
| 2 | 0,8536 |
| 3 | 0,8299 |
| **Moyenne** | **0,8506** |

---

## 6. Résultat sur le test final de 30 jours

### 6.1. Métriques

| Métrique | Valeur |
|---|---:|
| ROC AUC | **0,8611** |
| Accuracy | **77,57 %** |
| F1 | **0,7872** |
| Précision | 82,53 % |
| Rappel | 75,25 % |
| Balanced accuracy | 77,83 % |
| Spécificité | 80,41 % |
| Baseline majoritaire | 55,15 % |
| Lignes de test | 172 740 |
| Taux de vol élevée dans le test | 55,15 % |

### 6.2. Matrice de confusion

| | Prédit basse vol | Prédit haute vol |
|---|---:|---:|
| Réel basse vol | 62 294 | 15 174 |
| Réel haute vol | 23 578 | 71 694 |

### 6.3. Lecture

- parmi les périodes prédites « haute volatilité », **82,53 %** l'étaient vraiment ;
- **75,25 %** des périodes réellement agitées ont été détectées ;
- accuracy 77,57 % contre une baseline majoritaire de 55,15 % ;
- le balanced accuracy de 77,83 % confirme que le modèle ne profite pas seulement
  du déséquilibre des classes.

C'est un modèle **réellement utile pour le risque**.

---

## 7. Importance des features — modèle final

| Feature | Importance |
|---|---:|
| `atr_14` | 0,5182 |
| `volatility_60m` | 0,1942 |
| `hour_cos` | 0,0474 |
| `hour_sin` | 0,0355 |
| `volume_sma_5` | 0,0251 |
| `high_low_range` | 0,0230 |
| `bb_pctb_20` | 0,0205 |
| `volatility_15m` | 0,0151 |
| `return_60m` | 0,0145 |
| `volume_ratio_15` | 0,0138 |
| `dow_sin` | 0,0078 |
| `trade_count_ratio_15` | 0,0074 |
| `trade_count` | 0,0066 |
| `ema_15` | 0,0065 |
| `volume_zscore_60` | 0,0061 |
| `volatility_1m` | 0,0061 |

Le modèle utilise surtout **ATR 14** et **volatilité 60 minutes**, avec un
complément d'heure et d'activité de volume. C'est cohérent avec la persistance
des régimes de volatilité.

---

## 8. MLflow et prédictions

### 8.1. MLflow

```text
Expérience         : binance_risk_volatility
Run                : cd7455e106014c42ae4d2e4355ee7390
Modèle enregistré  : binance_risk_volatility_gbt
Version            : 1 — READY
Chemin S3A         : s3a://lakehouse/models/risk_gbt_vol15_v1
Table de métriques : s3a://lakehouse/gold/ml_runs_risk_vol_v1
Run id métriques   : risk_gbt_vol15_v1_20261228T145404Z
```

### 8.2. Prédictions batch

```text
s3a://lakehouse/gold/ml_predictions_risk_vol15_v1
```

Chaque ligne contient :

- `symbol` ;
- `window_start` ;
- `prediction` (0 = vol basse, 1 = vol élevée) ;
- `probability` de volatilité élevée ;
- `model_version` ;
- `prediction_time`.

Attention : `prediction` est la classe « haute volatilité », **pas une prédiction
de hausse du prix**.

### 8.3. Utilisation pratique

Exemple d'usage :

- probabilité haute volatilité < 0,5 : régime calme, le modèle de direction peut
  être utilisé avec une taille normale ;
- probabilité haute volatilité > 0,5 : réduire la taille, élargir les stops,
  déclencher une alerte, éviter les nouvelles positions risquées.

Les probabilités ne sont pas encore calibrées. Pour un usage opérationnel, il
faut choisir un seuil sur validation et surveiller la dérive en production.

---

## 9. Reproductibilité

```powershell
# Prérequis : features v2 (180 jours) déjà présentes
docker run --rm --user 0:0 --network projet-bigdata-binance_bigdata-net `
  -e MINIO_ROOT_USER=minioadmin -e MINIO_ROOT_PASSWORD=minioadmin123 `
  -e MINIO_ENDPOINT=http://minio:9000 `
  -v "${PWD}\spark_jobs:/opt/spark_jobs:ro" -v "${PWD}\data:/opt/data" `
  lakehouse-spark:3.5.1 /opt/spark/bin/spark-submit --master local[4] `
  --driver-memory 3g --conf spark.sql.shuffle.partitions=16 `
  --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension `
  --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog `
  /opt/spark_jobs/walk_forward_volatility.py `
  --output-json /opt/data/walk_forward_volatility_results.json `
  --model-version risk_gbt_vol15_v1 `
  --model-path s3a://lakehouse/models/risk_gbt_vol15_v1 `
  --metrics-table s3a://lakehouse/gold/ml_runs_risk_vol_v1

# Inférence
# batch_inference.py avec features v2, modèle risk_gbt_vol15_v1,
# sortie ml_predictions_risk_vol15_v1
```

Résultats détaillés :

- [risk_volatility_model_results.json](risk_volatility_model_results.json).

---

## 10. Limites

- Ce n'est **pas un modèle de direction** ni de rendement.
- La volatilité est réalisée à partir des rendements 1 minute ; elle ne capture
  pas les sauts intra-minute.
- Les seuils de « vol élevée » varient selon le régime ; le taux de positifs
  passe de 22 % à 57 % selon les folds.
- Les probabilités ne sont pas calibrées.
- Pas de données de carnet d'ordres ni de flux futures.
- Pas de backtest de stratégie de trading ; le modèle est évalué comme
  classifieur.
- Le modèle de direction v2 reste quasi aléatoire et ne doit pas être utilisé
  seul pour trader.
- Il faut surveiller la dérive : si la volatilité structurelle change, le seuil
  et les features devront être recalibrés.

---

## 11. Conclusion

Le modèle de **risque de volatilité** est le premier modèle réel du projet qui
présente une performance réellement utile :

```text
AUC test          : 0,8611
Accuracy test     : 77,57 %
F1 test           : 0,7872
Précision         : 82,53 %
Rappel            : 75,25 %
Balanced accuracy : 77,83 %
```

Il ne prédit pas la direction du marché, mais il détecte correctement les
périodes à risque élevé. C'est un outil exploitable pour le dimensionnement des
positions et la gestion du risque, à condition de l'utiliser avec un seuil
validé et un monitoring de dérive.
