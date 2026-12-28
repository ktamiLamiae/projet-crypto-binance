# Résumé exécutif — projet ML Binance

**Version :** 28 décembre 2026  
**Périmètre :** analyse prédictive M2 sur données Binance réelles  
**Question posée :** « avons-nous un modèle utile, et pourquoi ses performances
sont-elles limitées ? »

---

## 1. Le projet en une page

Le projet construit et exploite une plateforme Big Data de marché :

```text
Binance WebSocket
  → NiFi
  → Kafka
  → Bronze (Delta)
  → Silver (Delta)
  → Gold (Delta)
  → Spark MLlib
  → MLflow
  → Spark Thrift → Superset
  → Prometheus / Grafana
```

Les autres briques du projet :

- MinIO comme stockage S3 local ;
- Spark 3.5.1 + Delta Lake ;
- Airflow pour l'orchestration ;
- Superset pour la BI ;
- Prometheus, cAdvisor, Kafka Exporter et Grafana pour le monitoring ;
- gouvernance : catalogue, lignage, contrôle qualité, RBAC, PIA RGPD, rétention.

Le pipeline a été validé avec :

- des **mocks** pour la démonstration complète ;
- de vrais trades **NiFi → Kafka → Bronze → Silver** ;
- des **klines Binance réelles** pour l'entraînement ML.

---

## 2. Les deux modèles à connaître

### 2.1. Modèle de risque de volatilité — le modèle utile

```text
risk_gbt_vol15_v1
```

**But :** prédire si la volatilité des **15 prochaines minutes** sera élevée ou
basse.

**Cible :**

```text
future_vol_15m = stddev des 15 prochains log-rendements 1 minute
label haute volatilité = future_vol_15m > 75e percentile du train
```

**Performance (test final de 30 jours) :**

| Métrique | Valeur |
|---|---:|
| ROC AUC | **0,8611** |
| Accuracy | **77,57 %** |
| F1 | **0,7872** |
| Précision | **82,53 %** |
| Rappel | **75,25 %** |
| Balanced accuracy | 77,83 % |
| Baseline majoritaire | 55,15 % |

**Validation :** 3 folds walk-forward, purge de 15 minutes, test final de 30
jours. Le GBT fait mieux que la persistance de la volatilité passée (AUC
validation 0,8889 contre 0,8506).

**Usage :** gestion du risque, réduction de position ou de levier, alertes,
élargissement des stops, filtrage des périodes instables.

**Limite fondamentale :** ce modèle ne dit **pas si le prix monte ou descend**.

### 2.2. Modèle de direction à 5 minutes — le modèle faible

```text
gbt_real_v2
```

**But :** prédire si `close(t+5) > close(t)`.

**Performance (test final de 30 jours) :**

| Métrique | Valeur |
|---|---:|
| ROC AUC | **0,5237** |
| Accuracy | **51,73 %** |
| F1 | 0,4951 |
| Précision | 50,18 % |
| Rappel | 48,87 % |
| Baseline majoritaire | 51,56 % |
| Backtest corrigé | **−56,70 %** |

**Validation :** 180 jours de klines, 54 features, 3 folds walk-forward,
purge de 5 minutes, test final de 30 jours.

**Verdict :** le modèle est presque aléatoire et perd de l'argent en backtest.
Il est conservé comme baseline de recherche, pas pour trader.

---

## 3. Ce que le bug de label a changé

Le premier modèle réel affichait :

```text
Accuracy 70,92 % — AUC 0,7879 — backtest +150 %
```

Ces chiffres étaient **faux**. Le label était construit sur :

```text
close(t-5) / close(t) - 1
```

au lieu de :

```text
close(t+5) / close(t) - 1
```

La feature `return_5m` reproduisait donc le label presque parfaitement (AUC
univariée 0,99998). Après correction de la jointure, son AUC univariée est
tombée à 0,5239 et le modèle de direction est revenu autour de 51,7 %.

**Les anciens modèles et rapports sont donc invalides.** Ils sont marqués
`INVALID_LABEL_LEAKAGE` dans MLflow.

Leçon : toujours vérifier manuellement quelques lignes de label et calculer
l'AUC univariée des features candidates.

---

## 4. Pourquoi le modèle de direction a des limites

### 4.1. Peu d'information dans les klines

Les klines contiennent OHLC, volume, nombre de trades et volume acheteur
agresseur. Elles ne contiennent pas :

- la profondeur du carnet d'ordres ;
- le spread et l'imbalance réelle ;
- le funding rate ;
- l'open interest ;
- les liquidations ;
- le flux des acteurs ;
- les données macro ou on-chain.

Or ces éléments sont précisément ceux qui peuvent influencer le prix à court
terme. Sans eux, prédire la direction à 5 minutes est très difficile.

### 4.2. Le signal est noyé dans le bruit

La variation de prix sur 5 minutes est extrêmement bruitée. Les features
techniques décrivent le passé, mais ne donnent pas d'avantage systématique sur
le futur immédiat.

### 4.3. Les labels se chevauchent

Un label à `t` utilise les 5 minutes qui suivent. Les lignes voisines partagent
4 minutes de futur. Les observations ne sont donc pas indépendantes, ce qui
rend l'évaluation plus incertaine.

### 4.4. Le régime de marché change

La volatilité et les tendances changent avec le temps. Un modèle entraîné sur
une période peut se dégrader sur une autre. C'est pourquoi une validation
walk-forward et un suivi de dérive sont nécessaires.

### 4.5. Le backtest est imparfait

Le backtest ne modélise pas parfaitement :

- le slippage ;
- la latence ;
- la liquidité ;
- la profondeur ;
- les frais réels ;
- l'impact de marché.

Mais même avec ces limites, le modèle de direction perd 56,70 %, ce qui est un
signal très clair de son absence d'utilité.

---

## 5. Pourquoi le modèle de volatilité fonctionne mieux

La volatilité est **persistante** : une période agitée a tendance à rester
agitée, et une période calme à rester calme. Les données passées contiennent
donc une information réelle sur le risque futur.

C'est ce qu'on appelle le **volatility clustering**. Le modèle de risque
exploite cette propriété avec succès :

- AUC test 0,8611 ;
- accuracy 77,57 % ;
- précision 82,53 % ;
- rappel 75,25 % ;
- meilleur que la persistance simple de la volatilité passée.

### Limites du modèle de volatilité

- il ne dit pas si le prix va monter ou descendre ;
- il ne prédit pas les sauts soudains ;
- les seuils de « volatilité élevée » varient avec le régime ;
- les probabilités ne sont pas encore calibrées ;
- il n'a pas été testé comme stratégie de trading.

---

## 6. Ce qu'il faut présenter

### Le modèle à mettre en avant

```text
risk_gbt_vol15_v1
MLflow : binance_risk_volatility_gbt, version 1 — READY
Run    : cd7455e106014c42ae4d2e4355ee7390
```

### Le modèle à présenter comme limite de recherche

```text
gbt_real_v2
MLflow : binance_direction_gbt_real_v2, version 1
AUC test 0,5237 → signal faible, non exploitable pour trader
```

### Ce qu'il ne faut plus présenter

```text
Ancien modèle de direction 70,92 % → INVALIDE (label leakage)
```

---

## 7. Phrases prêtes pour le rapport

> « Le modèle de direction à 5 minutes a été corrigé d'une fuite temporelle. Son
> AUC test est de 0,5237 et son accuracy de 51,73 %, ce qui est presque équivalent
> au hasard. Le modèle n'est donc pas exploitable pour anticiper la direction du
> prix. En revanche, nous avons développé un modèle de risque qui prédit la
> volatilité élevée des 15 prochaines minutes avec une AUC de 0,8611 et une
> accuracy de 77,57 %. Ce modèle est utile pour la gestion du risque et le
> dimensionnement des positions, mais il ne prédit pas le rendement. »

---

## 8. Priorités suivantes

1. Ajouter le **carnet d'ordres réel** via NiFi : imbalance, spread, profondeur.
2. Ajouter le **funding rate**, l'**open interest** et les **liquidations**.
3. Faire une validation walk-forward sur 6 à 12 mois.
4. Calibrer les probabilités du modèle de risque.
5. Choisir un seuil de probabilité sur validation et le surveiller en production.
6. Intégrer le score de risque au sizing et aux alertes.
7. Réentraîner périodiquement et surveiller la dérive.

---

## 9. Fichiers à consulter

- [00_COMMENCER_ICI.md](00_COMMENCER_ICI.md)
- [02_MODELE_RISQUE_GENERAL.md](02_MODELE_RISQUE_GENERAL.md)
- [03_MODELE_RISQUE_TECHNIQUE.md](03_MODELE_RISQUE_TECHNIQUE.md)
- [04_MODELE_DIRECTION_GENERAL.md](04_MODELE_DIRECTION_GENERAL.md)
- [05_MODELE_DIRECTION_TECHNIQUE.md](05_MODELE_DIRECTION_TECHNIQUE.md)
- [06_GLOSSAIRE.md](06_GLOSSAIRE.md)
- [07_FAQ_LIMITES.md](07_FAQ_LIMITES.md)
- [08_CARTE_DES_SOURCES.md](08_CARTE_DES_SOURCES.md)
