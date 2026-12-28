# Rapport gÃ©nÃ©ral â€” modÃ¨le de risque de volatilitÃ© Ã  15 minutes

**Date :** 28 dÃ©cembre 2026  
**ModÃ¨le :** `risk_gbt_vol15_v1`  
**Ce qu'il prÃ©dit :** Â« la volatilitÃ© des 15 prochaines minutes sera-t-elle Ã©levÃ©e ? Â»  
**Performance test :** AUC **0,8611**, accuracy **77,57 %**, F1 **0,7872**

---

## 1. En bref

### 1.1. Le problÃ¨me du modÃ¨le de direction

Le modÃ¨le qui cherche Ã  prÃ©dire si le prix va monter ou descendre dans 5 minutes
a Ã©tÃ© corrigÃ© d'une fuite de donnÃ©es importante. AprÃ¨s correction, son AUC est
seulement de **0,5237** et son accuracy de **51,73 %** : il n'a presque aucun
pouvoir prÃ©dictif.

### 1.2. La solution retenue

PlutÃ´t que de forcer un modÃ¨le de direction qui n'apprend rien, un **modÃ¨le de
risque** a Ã©tÃ© construit.

Il prÃ©dit si la volatilitÃ© des **15 prochaines minutes** sera **haute** ou
**basse**.

> Ce modÃ¨le ne dit pas si le prix va monter ou descendre. Il dit si le marchÃ©
> risque de devenir agitÃ©. C'est un outil de **gestion du risque**, pas de
> prÃ©diction de rendement.

### 1.3. RÃ©sultats

| MÃ©trique | Test final |
|---|---:|
| ROC AUC | **0,8611** |
| Accuracy | **77,57 %** |
| F1 | **0,7872** |
| PrÃ©cision | **82,53 %** |
| Rappel | **75,25 %** |
| Balanced accuracy | 77,83 % |
| Baseline majoritaire | 55,15 % |

Le modÃ¨le dÃ©tecte correctement les pÃ©riodes agitÃ©es et bat clairement une rÃ¨gle
triviale.

---

## 2. Pourquoi ce modÃ¨le est utile

La volatilitÃ© est **persistante** : quand le marchÃ© devient agitÃ©, il a tendance
Ã  le rester pendant un certain temps. C'est trÃ¨s diffÃ©rent de la direction Ã 
court terme, beaucoup plus imprÃ©visible.

Un modÃ¨le fiable de volatilitÃ© permet de :

1. **rÃ©duire la taille des positions** quand le risque augmente ;
2. **Ã©largir les stops** ou prendre moins de risque ;
3. **dÃ©clencher une alerte** avant une pÃ©riode agitÃ©e ;
4. **filtrer** les pÃ©riodes oÃ¹ le modÃ¨le de direction est peu fiable ;
5. **adapter le levier** ou la gestion du portefeuille.

C'est donc un modÃ¨le rÃ©ellement exploitable pour un **systÃ¨me de risque**.

---

## 3. Ce que le modÃ¨le prÃ©dit exactement

Pour chaque minute et chaque symbole :

```text
future_vol_15m = Ã©cart-type des 15 prochains rendements log 1 minute
```

Puis :

```text
label haute volatilitÃ© = 1 si future_vol_15m > 75e percentile du train
```

Les 75 % des pÃ©riodes les moins volatiles sont donc la classe Â« basse
volatilitÃ© Â» et les 25 % les plus agitÃ©es forment la classe Â« haute volatilitÃ© Â».

Le seuil est recalculÃ© Ã  partir du **train de chaque fold** ; il n'est jamais
choisi sur la validation ou sur le test.

---

## 4. DonnÃ©es et features

### 4.1. DonnÃ©es

- 180 jours de klines Binance 1 minute ;
- BTCUSDT, ETHUSDT, BNBUSDT, SOLUSDT ;
- 1 036 800 lignes brutes ;
- 1 036 552 lignes exploitables ;
- pÃ©riode du 2026-07-01 au 2026-12-28.

### 4.2. Features

Les 54 features du modÃ¨le v2 sont utilisÃ©es :

- rendements 1/5/15/30/60 minutes ;
- SMA/EMA, RSI 7/14/28, MACD, Bollinger ;
- volatilitÃ© 1/5/15/60 minutes, ATR, range, close location ;
- volumes et nombre de trades ;
- pression acheteur et VWAP gap ;
- heure et jour de semaine ;
- features cross-asset : BTC, marchÃ©, breadth, dispersion.

Toutes les features regardent uniquement `t` et le passÃ©.

---

## 5. Validation

### 5.1. Pourquoi une validation walk-forward

Un unique split train/validation/test peut donner une estimation trop optimiste.
Le modÃ¨le a donc Ã©tÃ© Ã©valuÃ© sur plusieurs pÃ©riodes successives.

### 5.2. Protocole

- 3 folds de validation de 20 jours ;
- purge de 15 minutes entre entraÃ®nement et validation (le target utilise les
  15 prochaines minutes) ;
- test final de 30 jours, jamais utilisÃ© pour choisir le modÃ¨le ;
- sÃ©lection du modÃ¨le uniquement sur l'AUC moyenne de validation ;
- comparaison Ã  une baseline de persistance : utiliser la volatilitÃ© passÃ©e des
  15 derniÃ¨res minutes comme score.

### 5.3. Baseline persistance

| ModÃ¨le | AUC moyenne validation |
|---|---:|
| VolatilitÃ© passÃ©e seule | 0,8506 |
| GBT `risk_gbt_50` | **0,8889** |

Le GBT apporte donc un gain rÃ©el par rapport Ã  la simple persistance de la
volatilitÃ©.

### 5.4. Configs comparÃ©es

| Config | AUC validation | Accuracy validation |
|---|---:|---:|
| **`risk_gbt_50`** | **0,8889** | **82,77 %** |
| `risk_gbt_deep` | 0,8885 | 82,58 % |

Le modÃ¨le simple `risk_gbt_50` est retenu : mÃªme performance, moins de
complexitÃ©.

---

## 6. RÃ©sultats

### 6.1. Par fold

| Fold | AUC | Accuracy | F1 |
|---|---:|---:|---:|
| 1 | 0,9019 | 86,30 % | 0,6702 |
| 2 | 0,8920 | 84,43 % | 0,6781 |
| 3 | 0,8729 | 77,59 % | 0,7810 |

### 6.2. Test final de 30 jours

| MÃ©trique | Valeur |
|---|---:|
| ROC AUC | **0,8611** |
| Accuracy | **77,57 %** |
| F1 | **0,7872** |
| PrÃ©cision | **82,53 %** |
| Rappel | **75,25 %** |
| Balanced accuracy | 77,83 % |
| SpÃ©cificitÃ© | 80,41 % |
| Lignes de test | 172 740 |
| Taux de volatilitÃ© Ã©levÃ©e | 55,15 % |
| Baseline majoritaire | 55,15 % |

### 6.3. Matrice de confusion

| | PrÃ©dit basse vol | PrÃ©dit haute vol |
|---|---:|---:|
| RÃ©el basse vol | 62 294 | 15 174 |
| RÃ©el haute vol | 23 578 | 71 694 |

### 6.4. Lecture

- **82,53 %** des pÃ©riodes prÃ©dites Â« haute volatilitÃ© Â» le sont rÃ©ellement ;
- **75,25 %** des pÃ©riodes rÃ©ellement agitÃ©es sont dÃ©tectÃ©es ;
- l'accuracy est de **77,57 %** contre 55,15 % pour une rÃ¨gle naÃ¯ve ;
- le balanced accuracy de 77,83 % montre que le modÃ¨le ne profite pas seulement
  du dÃ©sÃ©quilibre des classes.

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

Le modÃ¨le s'appuie logiquement sur l'ATR, la volatilitÃ© passÃ©e et l'activitÃ© de
volume. C'est cohÃ©rent avec l'idÃ©e de **persistance des rÃ©gimes de volatilitÃ©**.

---

## 8. Comment l'utiliser

### 8.1. Sortie du modÃ¨le

Chaque prÃ©diction contient :

- `prediction = 1` : volatilitÃ© Ã©levÃ©e attendue ;
- `probability` : probabilitÃ© de volatilitÃ© Ã©levÃ©e ;
- `model_version`.

Ce n'est **pas** une prÃ©diction de hausse du prix.

### 8.2. Exemple d'intÃ©gration

```text
probability < 0.5  : rÃ©gime calme
                     â†’ risque normal, positionnement standard

probability > 0.5  : risque Ã©levÃ©
                     â†’ rÃ©duire la taille, Ã©largir les stops,
                       dÃ©clencher une alerte, Ã©viter de nouveaux trades risquÃ©s
```

Avant un usage rÃ©el, il faut choisir un seuil de probabilitÃ© sur la validation
et surveiller la dÃ©rive des donnÃ©es.

---

## 9. MLflow et fichiers

```text
ExpÃ©rience        : binance_risk_volatility
Run               : cd7455e106014c42ae4d2e4355ee7390
ModÃ¨le enregistrÃ© : binance_risk_volatility_gbt
Version           : 1 â€” READY
Chemin modÃ¨le     : s3a://lakehouse/models/risk_gbt_vol15_v1
PrÃ©dictions       : s3a://lakehouse/gold/ml_predictions_risk_vol15_v1
RÃ©sultats JSON    : docs/risk_volatility_model_results.json
```

Rapport technique dÃ©taillÃ© :

[03_MODELE_RISQUE_TECHNIQUE.md](03_MODELE_RISQUE_TECHNIQUE.md)

---

## 10. Limites

1. Ce modÃ¨le ne prÃ©dit **pas la direction** du prix.
2. Il prÃ©dit une volatilitÃ© rÃ©alisÃ©e intra-barre, pas les sauts ni la liquiditÃ©.
3. Les seuils de volatilitÃ© Ã©levÃ©e varient selon le rÃ©gime de marchÃ©.
4. Les probabilitÃ©s ne sont pas calibrÃ©es.
5. Pas de donnÃ©es de carnet d'ordres, funding rate ou open interest.
6. Pas de backtest de stratÃ©gie de trading : le modÃ¨le est Ã©valuÃ© comme
   classifieur de risque.
7. Le modÃ¨le de direction reste quasi alÃ©atoire et ne doit pas Ãªtre utilisÃ© seul
   pour trader.

---

## 11. Conclusion

Le modÃ¨le de direction Ã  5 minutes n'est pas performant et ne peut pas Ãªtre
prÃ©sentÃ© comme Â« very good Â» sur donnÃ©es rÃ©elles.

En revanche, le modÃ¨le de **risque de volatilitÃ©** est rÃ©ellement utile :

```text
AUC test          : 0,8611
Accuracy test     : 77,57 %
F1 test           : 0,7872
PrÃ©cision         : 82,53 %
Rappel            : 75,25 %
Balanced accuracy : 77,83 %
```

Il dÃ©tecte correctement les pÃ©riodes oÃ¹ le marchÃ© risque de devenir agitÃ©.
C'est un outil de gestion du risque et de dimensionnement des positions, Ã 
utiliser avec un seuil validÃ© et un suivi de dÃ©rive.

