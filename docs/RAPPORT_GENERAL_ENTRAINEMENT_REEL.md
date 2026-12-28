# Rapport général — nouveau modèle réel Binance v2

**Date :** 28 décembre 2026
**Version :** v2 corrigée
**Données :** 180 jours de klines Binance réelles, 4 paires
**Modèle :** Gradient Boosted Trees `gbt_real_v2`

> **Modèle réellement utile :** le modèle de direction décrit ici reste proche
> du hasard. Un modèle de **risque de volatilité à 15 minutes** performant
> (AUC 0,8611) est décrit dans
> [RISK_MODEL_GENERAL_REPORT.md](RISK_MODEL_GENERAL_REPORT.md).

---

## 1. En bref

### 1.1. Ce qui a été fait

J'ai réentraîné le modèle sur **180 jours de données Binance réelles**, avec
**54 features** et une validation **walk-forward** plus rigoureuse.

### 1.2. Résultat réel

| Métrique | Valeur |
|---|---:|
| Accuracy test | **51,73 %** |
| ROC AUC test | **0,5237** |
| F1 test | 0,4951 |
| Précision | 50,18 % |
| Rappel | 48,87 % |
| Baseline majoritaire | 51,56 % |

Le modèle dépasse la baseline de seulement **0,17 point d'accuracy**.

### 1.3. Le point le plus important

Le précédent résultat de **70,92 % d'accuracy** était faux : il venait d'une
**erreur de fuite temporelle** dans le label.

Le label était construit avec le prix de **t - 5 minutes** au lieu de
**t + 5 minutes**. Le modèle pouvait donc « prédire » le futur en lisant une
feature qui contenait déjà le rendement passé. Une fois l'erreur corrigée, les
scores sont revenus à un niveau proche du hasard.

---

## 2. Ce qui a été corrigé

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
AUC de la feature return_5m seule ≈ 0,99998
```

Après correction :

```text
AUC de la feature return_5m seule ≈ 0,52388
```

La chute spectaculaire montre que le modèle précédent utilisait une information
passée « étiquetée par erreur comme future ».

### 2.3. Ce qui a été changé

- correction de la jointure du label dans `build_features.py` ;
- correction dans `build_features_v2.py` ;
- ajout de tests manuels de cohérence : `close(t)` → `close(t+5)` ;
- marquage des anciens modèles MLflow comme `INVALID_LABEL_LEAKAGE` ;
- remplacement des anciens rapports par cette version corrigée.

---

## 3. Les données

### 3.1. Source

API publique Binance :

```text
https://api.binance.com/api/v3/klines
```

### 3.2. Caractéristiques

| Élément | Valeur |
|---|---:|
| Période | 180 jours |
| Début UTC | 2026-07-01 13:36 |
| Fin UTC | 2026-12-28 13:35 |
| Paires | BTCUSDT, ETHUSDT, BNBUSDT, SOLUSDT |
| Intervalle | 1 minute |
| Lignes | 1 036 800 |
| Bougies par paire | 259 200 |

### 3.3. Qualité

- aucune duplication `(symbol, window_start)` ;
- aucun OHLC incohérent ;
- aucun volume négatif ;
- 4 symboles complets sur toute la période.

---

## 4. Construction du modèle

### 4.1. Gold réel

Chaque kline est transformée en ligne de marché :

```text
OHLC + volume + volume quote + VWAP
+ volume acheteur agressif
+ ratio acheteur/vendeur
+ volatilité 1 minute
+ nombre de trades
```

La volatilité 1 minute est estimée par **Parkinson** :

```text
sqrt( ln(high / low)² / (4 × ln 2) )
```

Cette définition diffère du mock, qui utilisait l'écart-type des log-prix des
trades individuels.

### 4.2. Features — 54 au total

| Groupe | Exemples |
|---|---|
| Rendement | `return_1m`, `return_5m`, `return_15m`, `return_30m`, `return_60m` |
| Tendance | `sma_5`, `sma_15`, `ema_5`, `ema_15` |
| Momentum | `rsi_7`, `rsi_14`, `rsi_28`, `macd`, `macd_signal`, `macd_hist` |
| Volatilité | `volatility_5m`, `volatility_15m`, `volatility_60m`, `atr_14`, `high_low_range` |
| Bandes | `bb_pctb_20`, `bb_width_20` |
| Volume | `volume_ratio`, `volume_ratio_15`, `volume_zscore_60`, `trade_count_ratio_15` |
| Pression acheteur | `buy_sell_ratio`, `buy_volume_share`, `buy_sell_ratio_sma_5` |
| Intrabar | `close_location`, `vwap_gap` |
| Calendrier | `hour_sin`, `hour_cos`, `dow_sin`, `dow_cos` |
| Cross-asset | retours / volatilité / RSI du marché et de BTC, breadth, dispersion |

Les features `order_book_imbalance` et `spread` ne sont pas utilisées : le depth
réel n'est pas disponible dans les klines.

### 4.3. Label

Pour chaque ligne à `t` :

```text
target_return_5m = close(t+5) / close(t) - 1
label_up_next    = 1 si close(t+5) > close(t), sinon 0
```

La jointure est maintenant tournée vers le futur.

---

## 5. Validation

### 5.1. Pourquoi pas un simple test unique

Un seul split train/validation/test peut être chanceux ou dépendre d'un seul
régime de marché. Pour cette version, une validation **walk-forward** a été
utilisée.

### 5.2. Protocole

- 30 derniers jours réservés au test final ;
- 3 folds de validation de 20 jours sur les 150 premiers jours ;
- purge de 5 minutes entre entraînement et validation pour éviter que les
  labels à 5 minutes se chevauchent ;
- sélection du modèle uniquement sur la validation ;
- évaluation unique sur le test final.

### 5.3. Périodes

| Ensemble | Période |
|---|---|
| Développement | 2026-07-01 → 2026-11-28 |
| Test final | 2026-11-28 13:31 → 2026-12-28 13:30 |
| Lignes de test | 172 800 |

### 5.4. Configs testées

| Config | Features | Paramètres |
|---|---:|---|
| `gbt_base12` | 12 | GBT 50 iters, profondeur 5 |
| `gbt_v2_50` | 54 | GBT 50 iters, profondeur 5 |
| `gbt_v2_deep` | 54 | GBT 100 iters, profondeur 6 |

### 5.5. Résultats validation

| Config | AUC validation moyenne | Accuracy moyenne |
|---|---:|---:|
| `gbt_base12` | 0,5204 | 0,5178 |
| **`gbt_v2_50`** | **0,5238** | **0,5192** |
| `gbt_v2_deep` | 0,5205 | 0,5166 |

Le meilleur config est `gbt_v2_50`.

---

## 6. Résultat final

### 6.1. Métriques

| Métrique | Valeur |
|---|---:|
| Accuracy | **0,5173** |
| ROC AUC | **0,5237** |
| F1 | 0,4951 |
| Précision | 0,5018 |
| Rappel | 0,4887 |
| Baseline majoritaire | 0,5156 |

### 6.2. Matrice de confusion

| | Prédit 0 | Prédit 1 |
|---|---:|---:|
| Réel 0 | 48 481 | 40 616 |
| Réel 1 | 42 799 | 40 904 |

### 6.3. Ce que cela veut dire

Le modèle est **très loin d'être bon** :

- AUC 0,5237 ≈ 0,5 : presque aucun pouvoir de discrimination ;
- accuracy 51,73 % contre 51,56 % pour une règle triviale ;
- F1 0,495 : mauvais équilibre précision/rappel ;
- les faux positifs sont presque aussi nombreux que les vrais positifs.

### 6.4. Features importantes

Les features les plus utilisées sont :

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

Le modèle s'appuie beaucoup sur le **moment de la journée** et la **volatilité
de marché**, mais ces signaux restent faibles.

---

## 7. Backtest

Le backtest corrigé, sur le test final de 30 jours :

| Élément | Valeur |
|---|---:|
| Périodes de 5 minutes | 8 640 |
| Signaux d'achat | 16 265 |
| Taux de trades gagnants | 49,80 % |
| Rendement stratégie | **-56,70 %** |
| Buy & hold égal-pondéré | -14,06 % |
| Max drawdown | -57,01 % |

Le modèle **perd de l'argent** et fait moins bien qu'un buy & hold passif. Il
n'y a aucun edge exploitable.

---

## 8. Qu'a-t-on essayé pour améliorer ?

1. Plus d'historique : 180 jours au lieu de 60.
2. 54 features au lieu de 12.
3. Validation walk-forward à 3 folds.
4. Purge des labels chevauchants.
5. Comparaison de 3 configs GBT.
6. Test d'horizons alternatifs : 15, 30 et 60 minutes.
7. Calcul d'AUC univariée pour détecter les fuites de données.

Aucune variante n'a donné un signal fort. Les horizons 15/30/60 minutes ont des
AUC de validation de 0,5225 / 0,5218 / 0,5202, donc pas mieux que le 5 minutes.

---

## 9. MLflow

Le modèle v2 corrigé est enregistré sous :

```text
Expérience : binance_direction_real_v2
Run         : 32658d896cbf4da68af1b2ff91a94ba1
Modèle      : binance_direction_gbt_real_v2
Version     : 1 — READY
Chemin      : s3a://lakehouse/models/gbt_real_v2
```

Les anciens modèles sont marqués comme invalides :

```text
binance_direction_gbt_real       → INVALID_LABEL_LEAKAGE
binance_direction_gbt            → INVALID_LABEL_LEAKAGE
```

---

## 10. Conclusion

### 10.1. Ce que nous avons appris

1. Le précédent « bon » modèle était le résultat d'un **bug de label**.
2. Avec une évaluation correcte, la direction à 5 minutes à partir de klines
   OHLCV est **très difficile à prédire**.
3. Ajouter des features techniques et de la complexité ne suffit pas : il faut
   une **information réellement nouvelle**.
4. La démarche de validation est maintenant plus saine : walk-forward, purge,
   test final indépendant, traçabilité MLflow.

### 10.2. Statut du modèle

```text
Modèle de recherche : oui
Modèle exploitable en trading : non
Modèle « very good » : non, pas encore
```

### 10.3. Pour aller plus loin

- ajouter le **carnet d'ordres réel** : imbalance, spread, profondeur ;
- ajouter des données de **flux** : funding rate, open interest, liquidations ;
- tester une cible de **volatilité** ou de **régime de marché** ;
- faire un walk-forward sur 6–12 mois ;
- tester des modèles séparés par symbole ;
- évaluer différentes définitions de label (seuil de mouvement, triple barrier) ;
- intégrer les nouvelles tables au catalogue de gouvernance.

**Conclusion honnête :** le pipeline et la validation sont maintenant corrects,
mais le modèle de direction à 5 minutes n'est pas performant. Le résultat de
70,92 % ne doit plus être utilisé dans le rapport.
