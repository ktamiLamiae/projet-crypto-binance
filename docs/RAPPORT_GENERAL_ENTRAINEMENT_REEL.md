# Rapport général — entraînement du modèle sur données réelles Binance

**Date du run :** 27 décembre 2026  
**Objet :** premier entraînement du modèle de prédiction sur des données de marché réelles  
**Modèle retenu :** GBT `gbt_real_v1`

---

## 1. Résumé général

### 1.1. Ce qui a été fait

Un nouveau modèle de prédiction a été entraîné sur **60 jours de données Binance réelles**, et non sur les mocks utilisés jusqu'ici.

La chaîne complète est :

```text
API Binance
  → 345 600 klines 1 minute
  → Gold réel
  → features + label à 5 minutes
  → split chronologique
  → GBT et Random Forest
  → évaluation
  → MLflow
  → prédictions batch
```

### 1.2. Résultat principal

Le modèle GBT retenu atteint, sur le **test chronologique** :

| Métrique | Valeur |
|---|---:|
| Accuracy | **70,92 %** |
| ROC AUC | **0,7879** |
| F1 | **0,6973** |
| Précision | 68,99 % |
| Rappel | 70,48 % |
| Baseline majoritaire | 52,48 % |

Le modèle compare donc mieux que la classe majoritaire sur cette période.  
Pour comparaison, le précédent modèle mock avait une accuracy de 68,10 % et un AUC de 0,7420. **Les deux résultats ne sont pas strictement comparables**, car les données, la volatilité et les features diffèrent.

### 1.3. Choix méthodologique important

Le flux NiFi avait collecté 35 814 trades réels, mais sur seulement **8 minutes**. Cela ne produisait que 28 bougies Gold 1 minute : trop peu pour un entraînement fiable.

Le modèle réel a donc été entraîné sur **l'historique officiel de klines Binance 1 minute, sur 60 jours**.

NiFi reste validé pour démontrer l'ingestion temps réel. Il pourra alimenter un futur réentraînement lorsque l'historique sera suffisant.

### 1.4. Avertissement

Les scores sont élevés. Ils constituent une **première baseline réelle**, pas une preuve de rentabilité :

- le test ne couvre que 9 jours ;
- les labels de 5 minutes se chevauchent ;
- il n'y a pas encore de walk-forward sur plusieurs périodes ;
- le carnet d'ordres réel n'est pas utilisé ;
- le backtest ne modélise pas le slippage ni la latence.

---

## 2. Les données

### 2.1. Source

Les données viennent de l'API publique de Binance :

```text
https://api.binance.com/api/v3/klines
```

Les quatre paires utilisées sont celles du projet :

```text
BTCUSDT   ETHUSDT   BNBUSDT   SOLUSDT
```

### 2.2. Collecte

Un script a été ajouté : `scripts/fetch_binance_klines.py`.

Caractéristiques de la collecte :

- intervalle : 1 minute ;
- profondeur : 60 jours ;
- pagination de 1 000 bougies par appel ;
- 87 appels par symbole ;
- gestion des erreurs HTTP et pauses entre appels ;
- dernière minute incomplète exclue ;
- timestamps convertis en UTC.

### 2.3. Période couverte

```text
Début : 2026-10-28 20:12 UTC
Fin   : 2026-12-27 20:11 UTC
```

### 2.4. Volume

| Symbole | Bougies |
|---|---:|
| BTCUSDT | 86 400 |
| ETHUSDT | 86 400 |
| BNBUSDT | 86 400 |
| SOLUSDT | 86 400 |
| **Total** | **345 600** |

Chaque symbole couvre exactement 60 jours × 1 440 minutes. Aucune duplication ni lacune n'a été détectée.

### 2.5. Qualité

| Contrôle | Résultat |
|---|---:|
| Doublons `(symbol, window_start)` | 0 |
| OHLC incohérents | 0 |
| Volumes négatifs | 0 |
| Lignes Gold | 345 600 |
| Symboles | 4 |

### 2.6. Limite des klines

Les klines ne contiennent pas le carnet d'ordres. Deux features du modèle mock ne sont donc pas disponibles :

```text
order_book_imbalance
spread
```

Elles sont remplies à `NULL` et automatiquement écartées par le script d'entraînement. Le modèle réel utilise **12 features**, contre 14 pour le mock.

---

## 3. Préparation des données

### 3.1. Principe

Un script Spark transforme chaque kline en ligne compatible avec le schéma Gold du projet :

```text
s3a://lakehouse/real/klines_1m
  → s3a://lakehouse/gold/real_market_metrics_1m
```

La table Gold est partitionnée par `symbol`.

### 3.2. Champs construits

| Champ | Origine |
|---|---|
| `window_start` | heure d'ouverture de la bougie |
| `window_end` | `window_start + 1 minute` |
| `open/high/low/close` | OHLC Binance |
| `total_volume` | volume en actif de base |
| `quote_volume` | volume en USDT |
| `vwap` | `quote_volume / total_volume` |
| `buy_volume` | volume acheteur agressif (`taker_buy_base_volume`) |
| `sell_volume` | `total_volume - buy_volume` |
| `buy_sell_ratio` | `buy_volume / (sell_volume + ε)` |
| `trade_count` | nombre de trades de la bougie |
| `volatility_1m` | estimateur de Parkinson |

### 3.3. Volatilité

Pour les trades mocks, la volatilité était l'écart-type des log-prix des trades individuels.

Pour les klines, la volatilité est estimée par l'estimateur de Parkinson :

```text
volatility_1m = sqrt( ln(high / low)² / (4 × ln 2) )
```

C'est une différence méthodologique à signaler dans le rapport académique. Le signal est voisin, mais pas strictement identique au Gold mock.

### 3.4. Stockage

```text
s3a://lakehouse/real/klines_1m               # klines brutes réelles
s3a://lakehouse/gold/real_market_metrics_1m  # Gold réel compatible M2
```

Le fichier local `data/binance_klines_1m.parquet` est conservé mais `data/` est ignoré par Git.

---

## 4. Feature engineering

### 4.1. Features de prix

| Feature | Rôle |
|---|---|
| `return_1m` | rendement simple sur 1 minute |
| `log_return_1m` | rendement logarithmique |
| `sma_5`, `sma_15` | tendance court et moyen terme |
| `ema_5`, `ema_15` | tendance lissée exponentielle |

### 4.2. Momentum

```text
rsi_14
```

RSI sur 14 périodes, à partir des gains et pertes moyens des 14 dernières bougies.

### 4.3. Volume et activité

```text
volume_sma_5
volume_ratio
trade_count
```

- `volume_sma_5` : moyenne glissante du volume ;
- `volume_ratio` : volume courant divisé par cette moyenne ;
- `trade_count` : nombre de trades dans la bougie.

### 4.4. Pression acheteur

```text
buy_sell_ratio
```

Calculé à partir du volume acheteur agresseur Binance (`taker_buy_base_volume`) et du volume vendeur déduit. C'est une approximation cohérente du `buy_sell_ratio` du modèle mock.

### 4.5. Features indisponibles

Comme le depth réel n'est pas ingéré :

```text
order_book_imbalance = NULL
spread                = NULL
mid_price             = NULL
```

`mid_price` n'était pas une feature du modèle. Les deux autres sont écartées automatiquement par la sélection de features (moins de 50 % de valeurs non nulles).

### 4.6. Liste finale des features

```text
return_1m
log_return_1m
sma_5
sma_15
ema_5
ema_15
rsi_14
volume_sma_5
volume_ratio
volatility_1m
buy_sell_ratio
trade_count
```

### 4.7. Optimisation de l'EMA

L'ancien calcul de l'EMA recalculait la moyenne sur toute la liste des valeurs à chaque ligne : coût quadratique, impossible sur 86 400 lignes par symbole.

L'EMA est désormais calculée par `pandas.ewm(..., adjust=False)` à l'intérieur d'un `applyInPandas`, donc en temps linéaire.

Un test de non-régression sur le mock a montré une différence maximale de **0,0** entre les anciennes et nouvelles valeurs EMA.

---

## 5. Label et horizon

### 5.1. Définition

Pour chaque ligne `(symbol, t)` :

```text
target_return_5m = close(t + 5 min) / close(t) - 1
label_up_next    = 1 si close(t + 5) > close(t), sinon 0
```

### 5.2. Position du label

Le label est construit par jointure exacte entre la ligne courante et la ligne située à `window_start + 5 minutes`. On n'utilise pas un simple `lead()` qui serait faux en cas de bougie manquante.

### 5.3. Absence de fuite future

Les features utilisent uniquement :

- la bougie courante et les bougies précédentes ;
- aucun prix situé après `t`.

Le label est la seule colonne qui dépend du futur, et il est exclu du vecteur de features.

### 5.4. Lignes perdues

- Les 5 dernières minutes de chaque symbole n'ont pas de future bougie : **20 lignes** sans label.
- Les 14 premières lignes de chaque symbole n'ont pas de RSI : **56 lignes** avec RSI nul.

Après nettoyage, le dataset de modélisation contient :

```text
345 544 lignes
```

---

## 6. Découpage chronologique

### 6.1. Principe

Le split est fait sur les timestamps distincts triés :

```text
train      : 70 % des timestamps les plus anciens
validation : 15 % suivants
test       : 15 % les plus récents
```

Aucun mélange aléatoire : toutes les lignes d'une même minute restent dans le même ensemble.

### 6.2. Dates et volumes

| Ensemble | Période | Lignes |
|---|---|---:|
| Train | 2026-10-28 20:26 → 2026-12-09 20:15 | 241 880 |
| Validation | 2026-12-09 20:16 → 2026-12-18 20:13 | 51 832 |
| Test | 2026-12-18 20:14 → 2026-12-27 20:11 | 51 832 |

Le test représente environ 9 jours.

### 6.3. Pourquoi ce découpage

Un split aléatoire aurait mélangé des minutes proches dans train et test, ce qui aurait surévalué les performances. Le découpage temporel simule mieux un usage réel : entraîner sur le passé, prédire le futur.

### 6.4. Équilibre des classes

| Ensemble | Label 0 | Label 1 |
|---|---:|---:|
| Train | 118 909 | 122 971 |
| Test | 27 203 | 24 629 |

Baseline « toujours la classe majoritaire » sur le test : **52,48 %**.

---

## 7. Modèles entraînés

### 7.1. Pipeline commun

```text
12 features
  → VectorAssembler
  → classifieur binaire Spark MLlib
  → prédiction à seuil 0,5
```

Pas de normalisation : les arbres ne sont pas sensibles à l'échelle. Les lignes incomplètes sont ignorées par le VectorAssembler.

### 7.2. Gradient Boosted Trees — `gbt_real_v1`

```text
maxIter  = 50
maxDepth = 5
seed     = 42
```

### 7.3. Random Forest — `rf_real_v1`

```text
numTrees = 60
maxDepth = 5
seed     = 42
```

### 7.4. Sélection

Aucune recherche d'hyperparamètres n'a été faite : ce sont les paramètres par défaut du projet, pour disposer d'une baseline reproductible.

Le modèle est choisi sur l'**AUC de validation** :

| Modèle | AUC validation | AUC test |
|---|---:|---:|
| **GBT** | **0,7856** | **0,7879** |
| Random Forest | 0,7750 | 0,7774 |

Le test n'a pas été utilisé pour choisir le modèle.

---

## 8. Résultats sur le test

### 8.1. Métriques

| Métrique | GBT | Random Forest |
|---|---:|---:|
| Accuracy | **0,7092** | 0,7067 |
| ROC AUC | **0,7879** | 0,7774 |
| F1 | 0,6973 | **0,6988** |
| Précision | **0,6899** | 0,6824 |
| Rappel | 0,7048 | **0,7161** |

### 8.2. Matrice de confusion GBT

| | Prédit 0 | Prédit 1 |
|---|---:|---:|
| Réel 0 | 19 401 | 7 802 |
| Réel 1 | 7 270 | 17 359 |

### 8.3. Importance des features — GBT

| Feature | Importance |
|---|---:|
| `rsi_14` | 0,5601 |
| `return_1m` | 0,1952 |
| `buy_sell_ratio` | 0,0795 |
| `volume_ratio` | 0,0678 |
| `volume_sma_5` | 0,0347 |
| `trade_count` | 0,0281 |
| `volatility_1m` | 0,0236 |
| autres | < 0,004 chacun |

### 8.4. Interprétation

Le modèle s'appuie principalement sur :

1. le **RSI 14** ;
2. le **rendement 1 minute** ;
3. le **ratio acheteur/vendeur** ;
4. l'activité de volume.

Le signal appris est donc essentiellement un signal de **momentum court terme**. Le modèle n'utilise pas le carnet d'ordres réel dans ce run.

---

## 9. Backtest

### 9.1. Problème de l'ancien backtest

La fonction historique `backtest_*` de `train_ml_model.py` parcourt toutes les lignes des 4 symboles à chaque minute multiple de 5 et compose leurs rendements séquentiellement. Cela revient à traiter les 4 performances parallèles comme une seule série.

Elle produit par exemple :

```text
+2656 % pour le GBT
```

**Ce chiffre est trompeur et ne doit pas être utilisé.**

### 9.2. Backtest corrigé

Le script `analyze_real_model.py` calcule un backtest long-only égal-pondéré :

- uniquement sur le test ;
- une position par symbole à chaque pas de 5 minutes ;
- uniquement sur les symboles prédits à la hausse ;
- pondération égale entre symboles sélectionnés ;
- coût de 1 bp par trade ;
- cash si aucun signal.

Résultat GBT :

| Élément | Valeur |
|---|---:|
| Périodes | 2 592 |
| Signaux/trades | 4 919 |
| Hit rate | 70,52 % |
| Rendement stratégie | **+150,50 %** |
| Buy & hold égal-pondéré | -6,63 % |
| Sharpe non annualisé | 15,61 |
| Max drawdown | -0,70 % |

### 9.3. Réserves

Ces chiffres restent à interpréter avec prudence :

- test de 9 jours seulement ;
- labels chevauchants à horizon 5 minutes ;
- une seule période de test ;
- pas de slippage, latence, profondeur ou impact marché ;
- coût fixé à 1 bp ;
- pas de depth réel ;
- une seule sélection de modèle sur validation.

Le backtest est un **diagnostic**, pas une stratégie de production.

---

## 10. MLflow et inférence

### 10.1. MLflow

```text
Expérience        : binance_direction_real
Run MLflow        : 2de1692de76745ba80706e69218d32b7
Modèle enregistré : binance_direction_gbt_real
Version           : 1
Statut            : READY
Chemin modèle     : s3a://lakehouse/models/gbt_real_v1
```

Le run contient :

- l'accuracy, l'AUC, le F1, la précision, le rappel ;
- les métriques corrigées `ew_*` du backtest égal-pondéré ;
- un tag `backtest_note` qui signale que les métriques `backtest_*` historiques ne sont pas comparables ;
- le rapport Markdown et les deux JSON de métriques en artefacts.

### 10.2. Prédictions batch

```text
s3a://lakehouse/gold/ml_predictions_real_gbt   : 345 544 lignes
s3a://lakehouse/gold/ml_predictions_real_rf    : 345 544 lignes
```

Les prédictions sont batch. Il n'y a pas encore de scoring en ligne.

---

## 11. Reproductibilité

### 11.1. Scripts ajoutés ou modifiés

- `scripts/fetch_binance_klines.py` — téléchargement API ;
- `spark_jobs/klines_to_gold_metrics.py` — klines → Gold ;
- `spark_jobs/build_features.py` — features ; EMA pandas ;
- `spark_jobs/train_ml_model.py` — entraînement existant réutilisé ;
- `spark_jobs/batch_inference.py` — inférence existante réutilisée ;
- `spark_jobs/analyze_real_model.py` — analyse détaillée et backtest corrigé ;
- `spark_jobs/log_mlflow.py` — ajout de l'option `--run-id`.

### 11.2. Tables produites

```text
real/klines_1m
gold/real_market_metrics_1m
gold/ml_features_real_1m
gold/ml_runs_real
gold/ml_predictions_real_gbt
gold/ml_predictions_real_rf
models/gbt_real_v1
models/rf_real_v1
```

### 11.3. Documentation détaillée

Pour les commandes exhaustives et les justifications techniques :

[REAL_MODEL_TRAINING_REPORT.md](REAL_MODEL_TRAINING_REPORT.md)

Métriques brutes :

[real_model_metrics_gbt.json](real_model_metrics_gbt.json)  
[real_model_metrics_rf.json](real_model_metrics_rf.json)

---

## 12. Limites et suites

### 12.1. Limites actuelles

1. Test de 9 jours seulement.
2. Labels de 5 minutes chevauchants.
3. Une seule fenêtre d'entraînement / validation / test.
4. Pas de walk-forward.
5. Pas de depth réel ni de features de carnet d'ordres.
6. Backtest sans slippage/latence.
7. Pas de tuning d'hyperparamètres.
8. Signal principalement RSI + rendement : à vérifier sur d'autres régimes.
9. Les tables réelles ne sont pas encore intégrées au catalogue de gouvernance.

### 12.2. Prochaines étapes

1. Collecter plusieurs semaines de trades NiFi puis comparer klines vs trades.
2. Faire une validation walk-forward sur plusieurs mois.
3. Ajouter le depth réel via NiFi (`@depth`).
4. Tester une validation purgée / non chevauchante.
5. Améliorer le backtest (frais réels, slippage, exécution).
6. Ajouter les tables réelles au catalogue et aux contrôles qualité.
7. Envisager un modèle par régime de marché ou des features de microstructure.

---

## 13. Conclusion

Le projet dispose maintenant d'un modèle entraîné sur des **données Binance réelles** :

```text
60 jours × 4 paires × 1 440 bougies/jour = 345 600 bougies
345 544 lignes exploitables
12 features
split chronologique 70/15/15
```

Modèle retenu : **GBT `gbt_real_v1`**, enregistré dans MLflow sous `binance_direction_gbt_real` version 1.

```text
Accuracy test : 70,92 %
ROC AUC test  : 0,7879
F1 test       : 0,6973
Baseline      : 52,48 %
```

Les résultats sont prometteurs, mais ils doivent être confirmés par une validation hors échantillon plus large avant toute conclusion de rentabilité.
