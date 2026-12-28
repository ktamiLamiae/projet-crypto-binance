# Carte des sources — où trouver quoi

**Dossier de lecture :** `LECTURE/`  
**Sources originales :** `docs/`, `spark_jobs/`, `scripts/`, MinIO et MLflow.

---

## 1. Rapports principaux

| Sujet | Fichier original | Copie dans ce dossier |
|---|---|---|
| Modèle de risque — général | [docs/RISK_MODEL_GENERAL_REPORT.md](../docs/RISK_MODEL_GENERAL_REPORT.md) | [02_MODELE_RISQUE_GENERAL.md](02_MODELE_RISQUE_GENERAL.md) |
| Modèle de risque — technique | [docs/RISK_MODEL_TECHNICAL_REPORT.md](../docs/RISK_MODEL_TECHNICAL_REPORT.md) | [03_MODELE_RISQUE_TECHNIQUE.md](03_MODELE_RISQUE_TECHNIQUE.md) |
| Modèle de direction v2 — général | [docs/RAPPORT_GENERAL_ENTRAINEMENT_REEL.md](../docs/RAPPORT_GENERAL_ENTRAINEMENT_REEL.md) | [04_MODELE_DIRECTION_GENERAL.md](04_MODELE_DIRECTION_GENERAL.md) |
| Modèle de direction v2 — technique | [docs/REAL_MODEL_TRAINING_REPORT.md](../docs/REAL_MODEL_TRAINING_REPORT.md) | [05_MODELE_DIRECTION_TECHNIQUE.md](05_MODELE_DIRECTION_TECHNIQUE.md) |

---

## 2. Preuves et résultats

| Fichier | Contenu |
|---|---|
| [risk_volatility_model_results.json](risk_volatility_model_results.json) | folds, baseline, test final, matrice de confusion et importances du modèle de risque |
| [real_v2_walk_forward.json](real_v2_walk_forward.json) | protocole, folds et test final du modèle de direction v2 |
| [real_v2_model_analysis.json](real_v2_model_analysis.json) | matrice de confusion, importance et backtest du modèle de direction v2 |

---

## 3. Code associé

### Collecte et préparation

- [scripts/fetch_binance_klines.py](../scripts/fetch_binance_klines.py) — téléchargement des klines réelles ;
- [spark_jobs/klines_to_gold_metrics.py](../spark_jobs/klines_to_gold_metrics.py) — klines → Gold réel ;
- [spark_jobs/build_features.py](../spark_jobs/build_features.py) — features v1 / mock, label corrigé ;
- [spark_jobs/build_features_v2.py](../spark_jobs/build_features_v2.py) — 54 features réelles.

### Entraînement et évaluation

- [spark_jobs/train_ml_model.py](../spark_jobs/train_ml_model.py) — entraînement MLlib historique ;
- [spark_jobs/walk_forward_real.py](../spark_jobs/walk_forward_real.py) — sélection et test du modèle de direction v2 ;
- [spark_jobs/walk_forward_volatility.py](../spark_jobs/walk_forward_volatility.py) — modèle de risque de volatilité ;
- [spark_jobs/batch_inference.py](../spark_jobs/batch_inference.py) — prédictions batch ;
- [spark_jobs/analyze_real_model.py](../spark_jobs/analyze_real_model.py) — matrice, importances, backtest ;
- [spark_jobs/log_mlflow.py](../spark_jobs/log_mlflow.py) — enregistrement MLflow.

### Exploration / contrôles

- [data/check_leak.py](../data/check_leak.py) — contrôle d'AUC univariée des features ;
- [data/volatility_experiment.py](../data/volatility_experiment.py) — première vérification de la cible de volatilité.

> `data/` est ignoré par Git ; ces scripts sont des utilitaires locaux.

---

## 4. Tables MinIO

### Données réelles

```text
s3a://lakehouse/real/klines_1m_180d
s3a://lakehouse/gold/real_market_metrics_1m_180d
s3a://lakehouse/gold/ml_features_real_v2_1m
```

### Modèle de risque

```text
s3a://lakehouse/gold/ml_runs_risk_vol_v1
s3a://lakehouse/gold/ml_predictions_risk_vol15_v1
s3a://lakehouse/models/risk_gbt_vol15_v1
```

### Modèle de direction v2

```text
s3a://lakehouse/gold/ml_runs_real_v2
s3a://lakehouse/gold/ml_predictions_real_v2
s3a://lakehouse/models/gbt_real_v2
```

### Anciennes tables invalides (à ne pas utiliser)

```text
s3a://lakehouse/gold/ml_features_real_1m
s3a://lakehouse/gold/ml_runs_real
s3a://lakehouse/models/gbt_real_v1
s3a://lakehouse/models/rf_real_v1
```

---

## 5. MLflow

### Modèle de risque — modèle à utiliser

```text
Expérience        : binance_risk_volatility
Run               : cd7455e106014c42ae4d2e4355ee7390
Modèle enregistré : binance_risk_volatility_gbt
Version           : 1 — READY
```

### Modèle de direction v2 — baseline de recherche

```text
Expérience        : binance_direction_real_v2
Run               : 32658d896cbf4da68af1b2ff91a94ba1
Modèle enregistré : binance_direction_gbt_real_v2
Version           : 1 — READY
Statut            : signal faible, non exploitable en trading
```

### Anciens modèles invalides

```text
binance_direction_gbt_real  → INVALID_LABEL_LEAKAGE
binance_direction_gbt       → INVALID_LABEL_LEAKAGE
```

Interface : <http://localhost:5000>

---

## 6. Documentation du reste du projet

- [README.md](../README.md) — vue d'ensemble du dépôt ;
- [GUIDE_TEST_COMPLET.md](../GUIDE_TEST_COMPLET.md) — démarrer et tester toute la plateforme ;
- [INTEGRATION.md](../INTEGRATION.md) — intégration M1/M2/M3 ;
- [docs/NIFI.md](../docs/NIFI.md) — ingestion NiFi réelle validée ;
- [docs/GOVERNANCE.md](../docs/GOVERNANCE.md) — qualité, catalogue, lignage, rétention, RBAC ;
- [docs/PIA_RGPD.md](../docs/PIA_RGPD.md) — analyse RGPD ;
- [docs/SECURITY.md](../docs/SECURITY.md) — RBAC MinIO ;
- [docs/RETENTION_POLICY.md](../docs/RETENTION_POLICY.md) — rétention et VACUUM ;
- [docs/DATA_LINEAGE.md](../docs/DATA_LINEAGE.md) — lignage ;
- [docs/MONITORING.md](../docs/MONITORING.md) — Prometheus / Grafana ;
- [docs/SUPERSET.md](../docs/SUPERSET.md) — Superset et dashboards ;
- [docs/MLFLOW.md](../docs/MLFLOW.md) — MLflow et Model Registry ;
- [docs/STEP2_GOLD.md](../docs/STEP2_GOLD.md) — construction Gold ;
- [docs/STEP3_ML.md](../docs/STEP3_ML.md) — ancien guide ML (scores mock historiques invalidés) ;
- [RETOUR_EXPERIENCE.md](../RETOUR_EXPERIENCE.md) — retour d'expérience complet.

---

## 7. Ce qu'il faut retenir de cette carte

- **Le rapport de risque est le document à présenter en priorité.**
- **Le rapport de direction v2 est le document de limite / d'honnêteté.**
- Les anciennes tables v1 et les anciens modèles MLflow sont conservés pour
  l'audit mais marqués invalides.
- Le code de collecte, de features et de validation est reproductible.
