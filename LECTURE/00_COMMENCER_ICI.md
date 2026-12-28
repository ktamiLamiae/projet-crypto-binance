# Commencer ici — dossier de lecture du projet ML Binance

**Dossier créé le :** 28 décembre 2026  
**Objet :** tout ce qu'il faut lire pour comprendre le projet, les modèles, les
résultats et les limites.

Ce dossier est un **classeur de lecture autonome** : les rapports principaux y
sont copiés, accompagnés d'un résumé, d'un glossaire, d'une FAQ et d'une carte
des sources.

---

## 1. L'essentiel en 30 secondes

Le projet construit une chaîne de données de marché :

```text
Binance → NiFi → Kafka → Bronze → Silver → Gold → ML → MLflow
                                        ↓
                             Spark Thrift → Superset
                                        ↓
                                Prometheus / Grafana
```

Pour le Machine Learning, il y a **deux modèles à distinguer** :

| Modèle | Cible | Résultat honnête | Usage |
|---|---|---|---|
| **`risk_gbt_vol15_v1`** | volatilité élevée dans les 15 prochaines minutes ? | **AUC test 0,8611 ; accuracy 77,57 %** | **à utiliser pour le risque** |
| **`gbt_real_v2`** | prix en hausse dans 5 minutes ? | AUC test 0,5237 ; accuracy 51,73 % | baseline de recherche, **pas pour trader** |

### Les anciens modèles de direction sont invalides

Les anciens résultats (**70,92 % d'accuracy**, AUC 0,7879) étaient faux. Le label
utilisait le prix de **t − 5 minutes** au lieu de **t + 5 minutes**. Le modèle
prédisait donc un rendement passé déjà connu dans une feature.

Ils sont marqués `INVALID_LABEL_LEAKAGE` dans MLflow et ne doivent plus être
présentés.

---

## 2. Ce qu'il faut comprendre avant tout

### 2.1. Le modèle de risque est le modèle utile

Le modèle de risque prédit :

```text
la volatilité des 15 prochaines minutes sera-t-elle élevée ?
```

Ce n'est **pas** une prédiction de hausse ou de baisse du prix. Il sert à :

- réduire la taille des positions ;
- limiter le levier ;
- élargir les stops ;
- déclencher des alertes ;
- filtrer les périodes dangereuses.

### 2.2. Le modèle de direction est presque aléatoire

Après correction du bug :

- accuracy 51,73 % contre 51,56 % pour la classe majoritaire ;
- AUC 0,5237 ;
- backtest négatif (−56,70 %).

La direction à 5 minutes à partir de klines OHLCV est très difficile à prédire.
Ce n'est pas un échec de code : c'est une limite de l'information disponible.

### 2.3. Pourquoi on ne peut pas simplement « faire mieux » ?

Parce que les features n'ont pas accès à l'information qui fait bouger le prix
à court terme : carnet d'ordres, liquidité, funding, open interest,
liquidations, données on-chain. Les klines sont une agrégation pauvre pour la
direction à 5 minutes.

En revanche, la **volatilité est persistante** et donc beaucoup plus prévisible.

---

## 3. Ordre de lecture recommandé

### Parcours découverte — 30 à 40 minutes

Pour comprendre sans entrer dans le code.

1. **[01_RESUME_EXECUTIF.md](01_RESUME_EXECUTIF.md)** — panorama complet en quelques pages.
2. **[06_GLOSSAIRE.md](06_GLOSSAIRE.md)** — mots techniques expliqués simplement.
3. **[07_FAQ_LIMITES.md](07_FAQ_LIMITES.md)** — pourquoi les limites existent et comment les expliquer.
4. **[02_MODELE_RISQUE_GENERAL.md](02_MODELE_RISQUE_GENERAL.md)** — le modèle utile en langage clair.
5. **[04_MODELE_DIRECTION_GENERAL.md](04_MODELE_DIRECTION_GENERAL.md)** — le modèle de direction et le bug corrigé.

### Parcours technique — 1h à 1h30

Pour défendre le travail devant un jury ou relire les calculs.

1. Relire les points 2 et 3 du parcours découverte.
2. **[03_MODELE_RISQUE_TECHNIQUE.md](03_MODELE_RISQUE_TECHNIQUE.md)** — cible de volatilité, folds, seuils, métriques.
3. **[05_MODELE_DIRECTION_TECHNIQUE.md](05_MODELE_DIRECTION_TECHNIQUE.md)** — bug de label, 180 jours, 54 features, walk-forward.
4. **[08_CARTE_DES_SOURCES.md](08_CARTE_DES_SOURCES.md)** — où trouver les scripts, données, modèles et preuves.
5. Pour lancer le projet : [GUIDE_TEST_COMPLET.md](../GUIDE_TEST_COMPLET.md) (hors de ce dossier).

### Parcours projet complet — notions M1/M3

Une fois les modèles compris, les documents suivants complètent le contexte :

- [INTEGRATION.md](../INTEGRATION.md) — intégration M1/M2/M3 ;
- [docs/NIFI.md](../docs/NIFI.md) — ingestion réelle NiFi ;
- [docs/GOVERNANCE.md](../docs/GOVERNANCE.md) — qualité, catalogue, lignage, RGPD ;
- [docs/MONITORING.md](../docs/MONITORING.md) — Prometheus / Grafana ;
- [docs/MLFLOW.md](../docs/MLFLOW.md) — suivi ML et Model Registry ;
- [docs/SUPERSET.md](../docs/SUPERSET.md) — BI et dashboards.

---

## 4. Ce qu'il faut savoir dire dans le rapport

### 4.1. Phrase synthétique

> Le modèle de direction à 5 minutes initialement présenté a été invalidé par une
> fuite temporelle dans le label. Après correction, il reste proche du hasard
> (AUC 0,5237). En revanche, un modèle de risque de volatilité à 15 minutes
> obtient une AUC de 0,8611 et une accuracy de 77,57 %, ce qui en fait un outil
> utile pour le dimensionnement des positions et la gestion du risque, sans
> prédire la direction du prix.

### 4.2. Ce qu'il ne faut pas dire

- ❌ « Notre modèle prédit la direction avec 70 % d'accuracy. »
- ❌ « Le backtest donne +150 % de rendement. »
- ❌ « Le modèle de risque prédit les hausses. »
- ❌ « Le modèle de direction est bon. »

### 4.3. Ce qu'il faut dire

- ✅ Le modèle de direction a été corrigé et évalué honnêtement.
- ✅ Le modèle de direction n'a pas de pouvoir prédictif exploitable.
- ✅ Le modèle de risque de volatilité est performant (AUC 0,8611).
- ✅ Il sert au risque et au sizing, pas à prédire le prix.
- ✅ Les limites viennent des données disponibles et du signal très faible à 5 minutes.

---

## 5. Les chiffres à retenir

### Modèle de risque `risk_gbt_vol15_v1`

```text
AUC test          : 0,8611
Accuracy test     : 77,57 %
F1 test           : 0,7872
Précision         : 82,53 %
Rappel            : 75,25 %
Balanced accuracy : 77,83 %
Baseline majoritaire : 55,15 %
```

### Modèle de direction `gbt_real_v2`

```text
AUC test       : 0,5237
Accuracy test  : 51,73 %
F1 test        : 0,4951
Baseline       : 51,56 %
Backtest       : -56,70 %
```

### Ancien résultat invalide

```text
Accuracy 70,92 % / AUC 0,7879 → INVALIDE (bug de label)
```

---

## 6. Fichiers de ce dossier

| Fichier | Rôle |
|---|---|
| `00_COMMENCER_ICI.md` | ce guide |
| `01_RESUME_EXECUTIF.md` | résumé général du projet et des modèles |
| `02_MODELE_RISQUE_GENERAL.md` | rapport général du modèle de risque |
| `03_MODELE_RISQUE_TECHNIQUE.md` | rapport technique du modèle de risque |
| `04_MODELE_DIRECTION_GENERAL.md` | rapport général du modèle de direction corrigé |
| `05_MODELE_DIRECTION_TECHNIQUE.md` | rapport technique du modèle de direction corrigé |
| `06_GLOSSAIRE.md` | glossaire des termes |
| `07_FAQ_LIMITES.md` | FAQ sur les limites et les choix |
| `08_CARTE_DES_SOURCES.md` | carte des documents, scripts, tables et modèles |
| `risk_volatility_model_results.json` | résultats détaillés du modèle de risque |
| `real_v2_walk_forward.json` | résultats walk-forward direction v2 |
| `real_v2_model_analysis.json` | analyse du modèle de direction v2 |

---

## 7. Ce qu'il reste à faire pour aller plus loin

Pour obtenir un **bon modèle de direction**, il faut ajouter :

1. le carnet d'ordres réel (imbalance, spread, profondeur) ;
2. le funding rate et l'open interest ;
3. les liquidations ;
4. éventuellement des données on-chain ou de sentiment ;
5. un historique plus long et plusieurs régimes de marché.

Pour utiliser le modèle de risque en production, il faut aussi :

1. calibrer les probabilités ;
2. choisir un seuil sur validation ;
3. surveiller la dérive ;
4. intégrer le score au dimensionnement des positions.

---

**À retenir :** les modèles utiles sont dans ce dossier, et les chiffres sont
ceux de l'évaluation corrigée. Le modèle de direction n'est pas bon ; le modèle
de risque est bon.
