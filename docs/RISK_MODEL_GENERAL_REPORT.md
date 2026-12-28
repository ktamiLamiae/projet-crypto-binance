# Rapport général — modèle de risque de volatilité à 15 minutes

**Date :** 28 décembre 2026  
**Modèle :** `risk_gbt_vol15_v1`  
**Ce qu'il prédit :** « la volatilité des 15 prochaines minutes sera-t-elle élevée ? »  
**Performance test :** AUC **0,8611**, accuracy **77,57 %**, F1 **0,7872**

---

## 1. En bref

### 1.1. Le problème du modèle de direction

Le modèle qui cherche à prédire si le prix va monter ou descendre dans 5 minutes
a été corrigé d'une fuite de données importante. Après correction, son AUC est
seulement de **0,5237** et son accuracy de **51,73 %** : il n'a presque aucun
pouvoir prédictif.

### 1.2. La solution retenue

Plutôt que de forcer un modèle de direction qui n'apprend rien, un **modèle de
risque** a été construit.

Il prédit si la volatilité des **15 prochaines minutes** sera **haute** ou
**basse**.

> Ce modèle ne dit pas si le prix va monter ou descendre. Il dit si le marché
> risque de devenir agité. C'est un outil de **gestion du risque**, pas de
> prédiction de rendement.

### 1.3. Résultats

| Métrique | Test final |
|---|---:|
| ROC AUC | **0,8611** |
| Accuracy | **77,57 %** |
| F1 | **0,7872** |
| Précision | **82,53 %** |
| Rappel | **75,25 %** |
| Balanced accuracy | 77,83 % |
| Baseline majoritaire | 55,15 % |

Le modèle détecte correctement les périodes agitées et bat clairement une règle
triviale.

---

## 2. Pourquoi ce modèle est utile

La volatilité est **persistante** : quand le marché devient agité, il a tendance
à le rester pendant un certain temps. C'est très différent de la direction à
court terme, beaucoup plus imprévisible.

Un modèle fiable de volatilité permet de :

1. **réduire la taille des positions** quand le risque augmente ;
2. **élargir les stops** ou prendre moins de risque ;
3. **déclencher une alerte** avant une période agitée ;
4. **filtrer** les périodes où le modèle de direction est peu fiable ;
5. **adapter le levier** ou la gestion du portefeuille.

C'est donc un modèle réellement exploitable pour un **système de risque**.

---

## 3. Ce que le modèle prédit exactement

Pour chaque minute et chaque symbole :

```text
future_vol_15m = écart-type des 15 prochains rendements log 1 minute
```

Puis :

```text
label haute volatilité = 1 si future_vol_15m > 75e percentile du train
```

Les 75 % des périodes les moins volatiles sont donc la classe « basse
volatilité » et les 25 % les plus agitées forment la classe « haute volatilité ».

Le seuil est recalculé à partir du **train de chaque fold** ; il n'est jamais
choisi sur la validation ou sur le test.

---

## 4. Données et features

### 4.1. Données

- 180 jours de klines Binance 1 minute ;
- BTCUSDT, ETHUSDT, BNBUSDT, SOLUSDT ;
- 1 036 800 lignes brutes ;
- 1 036 552 lignes exploitables ;
- période du 2026-07-01 au 2026-12-28.

### 4.2. Features

Les 54 features du modèle v2 sont utilisées :

- rendements 1/5/15/30/60 minutes ;
- SMA/EMA, RSI 7/14/28, MACD, Bollinger ;
- volatilité 1/5/15/60 minutes, ATR, range, close location ;
- volumes et nombre de trades ;
- pression acheteur et VWAP gap ;
- heure et jour de semaine ;
- features cross-asset : BTC, marché, breadth, dispersion.

Toutes les features regardent uniquement `t` et le passé.

---

## 5. Validation

### 5.1. Pourquoi une validation walk-forward

Un unique split train/validation/test peut donner une estimation trop optimiste.
Le modèle a donc été évalué sur plusieurs périodes successives.

### 5.2. Protocole

- 3 folds de validation de 20 jours ;
- purge de 15 minutes entre entraînement et validation (le target utilise les
  15 prochaines minutes) ;
- test final de 30 jours, jamais utilisé pour choisir le modèle ;
- sélection du modèle uniquement sur l'AUC moyenne de validation ;
- comparaison à une baseline de persistance : utiliser la volatilité passée des
  15 dernières minutes comme score.

### 5.3. Baseline persistance

| Modèle | AUC moyenne validation |
|---|---:|
| Volatilité passée seule | 0,8506 |
| GBT `risk_gbt_50` | **0,8889** |

Le GBT apporte donc un gain réel par rapport à la simple persistance de la
volatilité.

### 5.4. Configs comparées

| Config | AUC validation | Accuracy validation |
|---|---:|---:|
| **`risk_gbt_50`** | **0,8889** | **82,77 %** |
| `risk_gbt_deep` | 0,8885 | 82,58 % |

Le modèle simple `risk_gbt_50` est retenu : même performance, moins de
complexité.

---

## 6. Résultats

### 6.1. Par fold

| Fold | AUC | Accuracy | F1 |
|---|---:|---:|---:|
| 1 | 0,9019 | 86,30 % | 0,6702 |
| 2 | 0,8920 | 84,43 % | 0,6781 |
| 3 | 0,8729 | 77,59 % | 0,7810 |

### 6.2. Test final de 30 jours

| Métrique | Valeur |
|---|---:|
| ROC AUC | **0,8611** |
| Accuracy | **77,57 %** |
| F1 | **0,7872** |
| Précision | **82,53 %** |
| Rappel | **75,25 %** |
| Balanced accuracy | 77,83 % |
| Spécificité | 80,41 % |
| Lignes de test | 172 740 |
| Taux de volatilité élevée | 55,15 % |
| Baseline majoritaire | 55,15 % |

### 6.3. Matrice de confusion

| | Prédit basse vol | Prédit haute vol |
|---|---:|---:|
| Réel basse vol | 62 294 | 15 174 |
| Réel haute vol | 23 578 | 71 694 |

### 6.4. Lecture

- **82,53 %** des périodes prédites « haute volatilité » le sont réellement ;
- **75,25 %** des périodes réellement agitées sont détectées ;
- l'accuracy est de **77,57 %** contre 55,15 % pour une règle naïve ;
- le balanced accuracy de 77,83 % montre que le modèle ne profite pas seulement
  du déséquilibre des classes.

---

## 7. Features importantes

| Feature | Importance |
|---|---:|
| `atr_14` | 51,8 % |
| `volatility_60m` | 19,4 % |
| `hour_cos` | 4,7 % |
| `hour_sin` | 3,5 % |
| `volume_sma_5` | 2,5 % |
| `high_low_range` | 2,3 % |
| `bb_pctb_20` | 2,1 % |
| `volatility_15m` | 1,5 % |

Le modèle s'appuie logiquement sur l'ATR, la volatilité passée et l'activité de
volume. C'est cohérent avec l'idée de **persistance des régimes de volatilité**.

---

## 8. Comment l'utiliser

### 8.1. Sortie du modèle

Chaque prédiction contient :

- `prediction = 1` : volatilité élevée attendue ;
- `probability` : probabilité de volatilité élevée ;
- `model_version`.

Ce n'est **pas** une prédiction de hausse du prix.

### 8.2. Exemple d'intégration

```text
probability < 0.5  : régime calme
                     → risque normal, positionnement standard

probability > 0.5  : risque élevé
                     → réduire la taille, élargir les stops,
                       déclencher une alerte, éviter de nouveaux trades risqués
```

Avant un usage réel, il faut choisir un seuil de probabilité sur la validation
et surveiller la dérive des données.

---

## 9. MLflow et fichiers

```text
Expérience        : binance_risk_volatility
Run               : cd7455e106014c42ae4d2e4355ee7390
Modèle enregistré : binance_risk_volatility_gbt
Version           : 1 — READY
Chemin modèle     : s3a://lakehouse/models/risk_gbt_vol15_v1
Prédictions       : s3a://lakehouse/gold/ml_predictions_risk_vol15_v1
Résultats JSON    : docs/risk_volatility_model_results.json
```

Rapport technique détaillé :

[RISK_MODEL_TECHNICAL_REPORT.md](RISK_MODEL_TECHNICAL_REPORT.md)

---

## 10. Limites

1. Ce modèle ne prédit **pas la direction** du prix.
2. Il prédit une volatilité réalisée intra-barre, pas les sauts ni la liquidité.
3. Les seuils de volatilité élevée varient selon le régime de marché.
4. Les probabilités ne sont pas calibrées.
5. Pas de données de carnet d'ordres, funding rate ou open interest.
6. Pas de backtest de stratégie de trading : le modèle est évalué comme
   classifieur de risque.
7. Le modèle de direction reste quasi aléatoire et ne doit pas être utilisé seul
   pour trader.

---

## 11. Conclusion

Le modèle de direction à 5 minutes n'est pas performant et ne peut pas être
présenté comme « very good » sur données réelles.

En revanche, le modèle de **risque de volatilité** est réellement utile :

```text
AUC test          : 0,8611
Accuracy test     : 77,57 %
F1 test           : 0,7872
Précision         : 82,53 %
Rappel            : 75,25 %
Balanced accuracy : 77,83 %
```

Il détecte correctement les périodes où le marché risque de devenir agité.
C'est un outil de gestion du risque et de dimensionnement des positions, à
utiliser avec un seuil validé et un suivi de dérive.
