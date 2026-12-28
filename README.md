# Crypto Market Analytics & Prediction (Binance), architecture Kappa

Pipeline : Binance WebSocket -> NiFi -> Kafka -> Bronze -> Silver -> Gold (Delta Lake / MinIO) -> Spark SQL / MLlib -> Airflow + MLflow -> Superset + Grafana.

## Répartition
| Membre | Périmètre | Dossiers |
|---|---|---|
| **1** | Ingestion, Bronze/Silver, qualité | `nifi/`, `great_expectations/`, `spark_jobs/bronze_to_silver.py` |
| **2** | Gold, cube analytique, ML, backtest | `spark_jobs/build_gold_metrics.py`, `build_features.py`, `train_ml_model.py`, `batch_inference.py` |
| **3** | Orchestration, MLOps, viz, gouvernance | `airflow/`, `dashboards/`, MLflow, catalogue, RGPD |

Commun : `contracts/`, `docker-compose.yml`, `docs/`.

## Démarrage rapide
```bash
cp .env.example .env              # puis modifier les mots de passe
pip install pandas numpy pyarrow
python mocks/generate_silver_mock.py  # mock Silver (Membre 2), 50 000 lignes
python mocks/generate_depth_mock.py   # mock carnet d'ordres, 9 928 snapshots
python mocks/generate_mocks.py        # mock Gold (Membre 3) — NE PAS relancer pour Silver
docker compose --profile core up -d
```
Développer sans attendre les autres : `USE_MOCKS=1` lit `mocks/*.parquet`.
- Membre 2 travaille sur `mocks/silver_trades.parquet`.
- Membre 3 travaille sur `mocks/gold_metrics.parquet`.

## Gold (Membre 2)
```powershell
# Rejeu complet sur le mock Delta
powershell.exe -NoProfile -ExecutionPolicy Bypass -File scripts/run_gold.ps1 `
  -Mode reprocess -InputPath s3a://lakehouse/mock/silver/trades `
  -DepthPath s3a://lakehouse/mock/silver/depth

# Test du streaming (traite l'existant puis s'arrête)
powershell.exe -NoProfile -ExecutionPolicy Bypass -File scripts/run_gold.ps1 `
  -Mode stream -Once -InputPath s3a://lakehouse/mock/silver/trades `
  -DepthPath s3a://lakehouse/mock/silver/depth
```
Sorties : `s3a://lakehouse/gold/market_metrics_1m`, `..._5m` et `..._1h`, partitionnées par `symbol`.

## ML et Cube (Membre 2)
```powershell
# Features, MLlib, évaluation/backtest, inférence
powershell.exe -NoProfile -ExecutionPolicy Bypass -File scripts/run_ml_pipeline.ps1 `
  -ModelType gbt -ModelVersion gbt_v1

# Spark Thrift Server (Cube SQL, port 10000)
docker compose --profile core up -d spark-thrift
```
Tables : `gold.ml_features_1m`, `gold.ml_runs`, `gold.ml_predictions`.

## Gouvernance (Membre 2/3)
```powershell
# Qualité + catalogue + lignage
powershell.exe -NoProfile -ExecutionPolicy Bypass -File scripts/run_governance.ps1

# RBAC MinIO
powershell.exe -NoProfile -ExecutionPolicy Bypass -File scripts/setup_minio_rbac.ps1

# Rétention / VACUUM (exemple sur une table)
powershell.exe -NoProfile -ExecutionPolicy Bypass -File scripts/run_retention.ps1 -Only gold.market_metrics_5m
```
Tables : `governance.quality_results`, `governance.catalog`, `governance.lineage`.

Documentation :
- [Vue générale du projet](PROJET_VUE_GENERALE.md)
- [Explication détaillée de l'architecture](PROJET_EXPLICATION_DETAILLEE.md)
- [Retour d'expérience et problèmes rencontrés](RETOUR_EXPERIENCE.md)
- [Technologies utilisées](docs/TECHNOLOGIES.md)
- [Explication détaillée du Step 2 Gold](docs/STEP2_GOLD.md)
- [Explication du Step 3 ML / backtest](docs/STEP3_ML.md)
- [Runbook Step 1](docs/STEP1_RUNBOOK.md)
- [Compte rendu Step 1](COMPTE_RENDU_STEP1.md)
- [Guide de démarrage rapide](DEMARRAGE_RAPIDE.md)
- [Charger et exécuter le projet pas à pas](CHARGER_LE_PROJET.md)
- [Commencer la lecture — dossier LECTURE](LECTURE/00_COMMENCER_ICI.md)
- [Guide de démarrage et de test complet](GUIDE_TEST_COMPLET.md)
- [Intégration M1 + M2 + M3](INTEGRATION.md)
- [Gouvernance : métadonnées, lignage, qualité, sécurité, RGPD](docs/GOVERNANCE.md)
- [PIA RGPD](docs/PIA_RGPD.md)
- [Sécurité](docs/SECURITY.md)
- [Politique de rétention](docs/RETENTION_POLICY.md)
- [Lignage](docs/DATA_LINEAGE.md)
- [MLflow : suivi et Model Registry](docs/MLFLOW.md)
- [Monitoring Prometheus / Grafana](docs/MONITORING.md)
- [Superset : cube analytique et dashboard](docs/SUPERSET.md)
- [NiFi : ingestion réelle Binance → Kafka](docs/NIFI.md)
- [Entraîner et évaluer le modèle sur données réelles](docs/REAL_DATA_ML.md)
- [Rapport général — modèle de risque volatilité 15 min](docs/RISK_MODEL_GENERAL_REPORT.md)
- [Rapport technique — modèle de risque volatilité 15 min](docs/RISK_MODEL_TECHNICAL_REPORT.md)
- [Rapport général — modèle réel v2 corrigé](docs/RAPPORT_GENERAL_ENTRAINEMENT_REEL.md)
- [Rapport technique — modèle réel v2 corrigé (180 jours, klines 1m)](docs/REAL_MODEL_TRAINING_REPORT.md)
- [Modèle direction v3 — données dérivées et carnet d’ordres (gain marginal, non déployé)](docs/DIRECTION_V3_BOOKDEPTH_REPORT.md)

## Règles Git
- `main` = stable (démo). Jamais de push direct : une branche par tâche (`feat/m1-nifi`, `feat/m2-gold`, `feat/m3-airflow`) + Pull Request relue par un autre membre.
- Chacun reste dans ses dossiers. Modifier `contracts/`, `docker-compose.yml` ou les mocks = prévenir les 2 autres.
- Ne jamais commiter `.env` ni de clés.

## Kappa : à démontrer (voir docs/)
Rejeu depuis Kafka après changement de logique (reset des offsets, reconstruction de Silver/Gold). Rétention Kafka : 7 jours.
