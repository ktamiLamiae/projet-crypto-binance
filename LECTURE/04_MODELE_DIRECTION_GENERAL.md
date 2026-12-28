# Rapport gÃ©nÃ©ral â€” nouveau modÃ¨le rÃ©el Binance v2

**Date :** 28 dÃ©cembre 2026
**Version :** v2 corrigÃ©e
**DonnÃ©es :** 180 jours de klines Binance rÃ©elles, 4 paires
**ModÃ¨le :** Gradient Boosted Trees `gbt_real_v2`

> **ModÃ¨le rÃ©ellement utile :** le modÃ¨le de direction dÃ©crit ici reste proche
> du hasard. Un modÃ¨le de **risque de volatilitÃ© Ã  15 minutes** performant
> (AUC 0,8611) est dÃ©crit dans
> [02_MODELE_RISQUE_GENERAL.md](02_MODELE_RISQUE_GENERAL.md).

---

## 1. En bref

### 1.1. Ce qui a Ã©tÃ© fait

J'ai rÃ©entraÃ®nÃ© le modÃ¨le sur **180 jours de donnÃ©es Binance rÃ©elles**, avec
**54 features** et une validation **walk-forward** plus rigoureuse.

### 1.2. RÃ©sultat rÃ©el

| MÃ©trique | Valeur |
|---|---:|
| Accuracy test | **51,73 %** |
| ROC AUC test | **0,5237** |
| F1 test | 0,4951 |
| PrÃ©cision | 50,18 % |
| Rappel | 48,87 % |
| Baseline majoritaire | 51,56 % |

Le modÃ¨le dÃ©passe la baseline de seulement **0,17 point d'accuracy**.

### 1.3. Le point le plus important

Le prÃ©cÃ©dent rÃ©sultat de **70,92 % d'accuracy** Ã©tait faux : il venait d'une
**erreur de fuite temporelle** dans le label.

Le label Ã©tait construit avec le prix de **t - 5 minutes** au lieu de
**t + 5 minutes**. Le modÃ¨le pouvait donc Â« prÃ©dire Â» le futur en lisant une
feature qui contenait dÃ©jÃ  le rendement passÃ©. Une fois l'erreur corrigÃ©e, les
scores sont revenus Ã  un niveau proche du hasard.

---

## 2. Ce qui a Ã©tÃ© corrigÃ©

### 2.1. Le bug

Ancien label :

```text
close(t - 5) / close(t) - 1
```

Label correct :

```text
close(t + 5) / close(t) - 1
```

### 2.2. Preuve du bug

Avant correction :

```text
AUC de la feature return_5m seule â‰ˆ 0,99998
```

AprÃ¨s correction :

```text
AUC de la feature return_5m seule â‰ˆ 0,52388
```

La chute spectaculaire montre que le modÃ¨le prÃ©cÃ©dent utilisait une information
passÃ©e Â« Ã©tiquetÃ©e par erreur comme future Â».

### 2.3. Ce qui a Ã©tÃ© changÃ©

- correction de la jointure du label dans `build_features.py` ;
- correction dans `build_features_v2.py` ;
- ajout de tests manuels de cohÃ©rence : `close(t)` â†’ `close(t+5)` ;
- marquage des anciens modÃ¨les MLflow comme `INVALID_LABEL_LEAKAGE` ;
- remplacement des anciens rapports par cette version corrigÃ©e.

---

## 3. Les donnÃ©es

### 3.1. Source

API publique Binance :

```text
https://api.binance.com/api/v3/klines
```

### 3.2. CaractÃ©ristiques

| Ã‰lÃ©ment | Valeur |
|---|---:|
| PÃ©riode | 180 jours |
| DÃ©but UTC | 2026-07-01 13:36 |
| Fin UTC | 2026-12-28 13:35 |
| Paires | BTCUSDT, ETHUSDT, BNBUSDT, SOLUSDT |
| Intervalle | 1 minute |
| Lignes | 1 036 800 |
| Bougies par paire | 259 200 |

### 3.3. QualitÃ©

- aucune duplication `(symbol, window_start)` ;
- aucun OHLC incohÃ©rent ;
- aucun volume nÃ©gatif ;
- 4 symboles complets sur toute la pÃ©riode.

---

## 4. Construction du modÃ¨le

### 4.1. Gold rÃ©el

Chaque kline est transformÃ©e en ligne de marchÃ© :

```text
OHLC + volume + volume quote + VWAP
+ volume acheteur agressif
+ ratio acheteur/vendeur
+ volatilitÃ© 1 minute
+ nombre de trades
```

La volatilitÃ© 1 minute est estimÃ©e par **Parkinson** :

```text
sqrt( ln(high / low)Â² / (4 Ã— ln 2) )
```

Cette dÃ©finition diffÃ¨re du mock, qui utilisait l'Ã©cart-type des log-prix des
trades individuels.

### 4.2. Features â€” 54 au total

| Groupe | Exemples |
|---|---|
| Rendement | `return_1m`, `return_5m`, `return_15m`, `return_30m`, `return_60m` |
| Tendance | `sma_5`, `sma_15`, `ema_5`, `ema_15` |
| Momentum | `rsi_7`, `rsi_14`, `rsi_28`, `macd`, `macd_signal`, `macd_hist` |
| VolatilitÃ© | `volatility_5m`, `volatility_15m`, `volatility_60m`, `atr_14`, `high_low_range` |
| Bandes | `bb_pctb_20`, `bb_width_20` |
| Volume | `volume_ratio`, `volume_ratio_15`, `volume_zscore_60`, `trade_count_ratio_15` |
| Pression acheteur | `buy_sell_ratio`, `buy_volume_share`, `buy_sell_ratio_sma_5` |
| Intrabar | `close_location`, `vwap_gap` |
| Calendrier | `hour_sin`, `hour_cos`, `dow_sin`, `dow_cos` |
| Cross-asset | retours / volatilitÃ© / RSI du marchÃ© et de BTC, breadth, dispersion |

Les features `order_book_imbalance` et `spread` ne sont pas utilisÃ©es : le depth
rÃ©el n'est pas disponible dans les klines.

### 4.3. Label

Pour chaque ligne Ã  `t` :

```text
target_return_5m = close(t+5) / close(t) - 1
label_up_next    = 1 si close(t+5) > close(t), sinon 0
```

La jointure est maintenant tournÃ©e vers le futur.

---

## 5. Validation

### 5.1. Pourquoi pas un simple test unique

Un seul split train/validation/test peut Ãªtre chanceux ou dÃ©pendre d'un seul
rÃ©gime de marchÃ©. Pour cette version, une validation **walk-forward** a Ã©tÃ©
utilisÃ©e.

### 5.2. Protocole

- 30 derniers jours rÃ©servÃ©s au test final ;
- 3 folds de validation de 20 jours sur les 150 premiers jours ;
- purge de 5 minutes entre entraÃ®nement et validation pour Ã©viter que les
  labels Ã  5 minutes se chevauchent ;
- sÃ©lection du modÃ¨le uniquement sur la validation ;
- Ã©valuation unique sur le test final.

### 5.3. PÃ©riodes

| Ensemble | PÃ©riode |
|---|---|
| DÃ©veloppement | 2026-07-01 â†’ 2026-11-28 |
| Test final | 2026-11-28 13:31 â†’ 2026-12-28 13:30 |
| Lignes de test | 172 800 |

### 5.4. Configs testÃ©es

| Config | Features | ParamÃ¨tres |
|---|---:|---|
| `gbt_base12` | 12 | GBT 50 iters, profondeur 5 |
| `gbt_v2_50` | 54 | GBT 50 iters, profondeur 5 |
| `gbt_v2_deep` | 54 | GBT 100 iters, profondeur 6 |

### 5.5. RÃ©sultats validation

| Config | AUC validation moyenne | Accuracy moyenne |
|---|---:|---:|
| `gbt_base12` | 0,5204 | 0,5178 |
| **`gbt_v2_50`** | **0,5238** | **0,5192** |
| `gbt_v2_deep` | 0,5205 | 0,5166 |

Le meilleur config est `gbt_v2_50`.

---

## 6. RÃ©sultat final

### 6.1. MÃ©triques

| MÃ©trique | Valeur |
|---|---:|
| Accuracy | **0,5173** |
| ROC AUC | **0,5237** |
| F1 | 0,4951 |
| PrÃ©cision | 0,5018 |
| Rappel | 0,4887 |
| Baseline majoritaire | 0,5156 |

### 6.2. Matrice de confusion

| | PrÃ©dit 0 | PrÃ©dit 1 |
|---|---:|---:|
| RÃ©el 0 | 48 481 | 40 616 |
| RÃ©el 1 | 42 799 | 40 904 |

### 6.3. Ce que cela veut dire

Le modÃ¨le est **trÃ¨s loin d'Ãªtre bon** :

- AUC 0,5237 â‰ˆ 0,5 : presque aucun pouvoir de discrimination ;
- accuracy 51,73 % contre 51,56 % pour une rÃ¨gle triviale ;
- F1 0,495 : mauvais Ã©quilibre prÃ©cision/rappel ;
- les faux positifs sont presque aussi nombreux que les vrais positifs.

### 6.4. Features importantes

Les features les plus utilisÃ©es sont :

```text
hour_cos                 8,6 %
hour_sin                 8,5 %
market_volatility_15m    6,6 %
btc_volatility_15m       6,5 %
dow_sin                  6,2 %
dow_cos                  4,1 %
btc_return_15m           3,9 %
return_60m               3,3 %
```

Le modÃ¨le s'appuie beaucoup sur le **moment de la journÃ©e** et la **volatilitÃ©
de marchÃ©**, mais ces signaux restent faibles.

---

## 7. Backtest

Le backtest corrigÃ©, sur le test final de 30 jours :

| Ã‰lÃ©ment | Valeur |
|---|---:|
| PÃ©riodes de 5 minutes | 8 640 |
| Signaux d'achat | 16 265 |
| Taux de trades gagnants | 49,80 % |
| Rendement stratÃ©gie | **-56,70 %** |
| Buy & hold Ã©gal-pondÃ©rÃ© | -14,06 % |
| Max drawdown | -57,01 % |

Le modÃ¨le **perd de l'argent** et fait moins bien qu'un buy & hold passif. Il
n'y a aucun edge exploitable.

---

## 8. Qu'a-t-on essayÃ© pour amÃ©liorer ?

1. Plus d'historique : 180 jours au lieu de 60.
2. 54 features au lieu de 12.
3. Validation walk-forward Ã  3 folds.
4. Purge des labels chevauchants.
5. Comparaison de 3 configs GBT.
6. Test d'horizons alternatifs : 15, 30 et 60 minutes.
7. Calcul d'AUC univariÃ©e pour dÃ©tecter les fuites de donnÃ©es.

Aucune variante n'a donnÃ© un signal fort. Les horizons 15/30/60 minutes ont des
AUC de validation de 0,5225 / 0,5218 / 0,5202, donc pas mieux que le 5 minutes.

---

## 9. MLflow

Le modÃ¨le v2 corrigÃ© est enregistrÃ© sous :

```text
ExpÃ©rience : binance_direction_real_v2
Run         : 32658d896cbf4da68af1b2ff91a94ba1
ModÃ¨le      : binance_direction_gbt_real_v2
Version     : 1 â€” READY
Chemin      : s3a://lakehouse/models/gbt_real_v2
```

Les anciens modÃ¨les sont marquÃ©s comme invalides :

```text
binance_direction_gbt_real       â†’ INVALID_LABEL_LEAKAGE
binance_direction_gbt            â†’ INVALID_LABEL_LEAKAGE
```

---

## 10. Conclusion

### 10.1. Ce que nous avons appris

1. Le prÃ©cÃ©dent Â« bon Â» modÃ¨le Ã©tait le rÃ©sultat d'un **bug de label**.
2. Avec une Ã©valuation correcte, la direction Ã  5 minutes Ã  partir de klines
   OHLCV est **trÃ¨s difficile Ã  prÃ©dire**.
3. Ajouter des features techniques et de la complexitÃ© ne suffit pas : il faut
   une **information rÃ©ellement nouvelle**.
4. La dÃ©marche de validation est maintenant plus saine : walk-forward, purge,
   test final indÃ©pendant, traÃ§abilitÃ© MLflow.

### 10.2. Statut du modÃ¨le

```text
ModÃ¨le de recherche : oui
ModÃ¨le exploitable en trading : non
ModÃ¨le Â« very good Â» : non, pas encore
```

### 10.3. Pour aller plus loin

- ajouter le **carnet d'ordres rÃ©el** : imbalance, spread, profondeur ;
- ajouter des donnÃ©es de **flux** : funding rate, open interest, liquidations ;
- tester une cible de **volatilitÃ©** ou de **rÃ©gime de marchÃ©** ;
- faire un walk-forward sur 6â€“12 mois ;
- tester des modÃ¨les sÃ©parÃ©s par symbole ;
- Ã©valuer diffÃ©rentes dÃ©finitions de label (seuil de mouvement, triple barrier) ;
- intÃ©grer les nouvelles tables au catalogue de gouvernance.

**Conclusion honnÃªte :** le pipeline et la validation sont maintenant corrects,
mais le modÃ¨le de direction Ã  5 minutes n'est pas performant. Le rÃ©sultat de
70,92 % ne doit plus Ãªtre utilisÃ© dans le rapport.

