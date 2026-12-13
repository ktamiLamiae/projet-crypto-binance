# Crypto Market Analytics & Prediction (Binance), architecture Kappa

Pipeline : Binance WebSocket -> NiFi -> Kafka -> Bronze -> Silver -> Gold (Delta Lake / MinIO) -> Spark SQL / MLlib -> Airflow + MLflow -> Superset + Grafana.

## Répartition
| Membre | Périmètre | Dossiers |
|---|---|---|
| **1** | Ingestion, Bronze/Silver, qualité | `nifi/`, `great_expectations/`, `spark_jobs/bronze_to_silver.py` |
| **2** | Gold, cube analytique, ML | `spark_jobs/build_gold_metrics.py`, `train_ml_model.py`, `batch_inference.py` |
| **3** | Orchestration, MLOps, viz, gouvernance | `airflow/`, `dashboards/`, MLflow, catalogue, RGPD |

Commun : `contracts/`, `docker-compose.yml`, `docs/`.

## Démarrage rapide
```bash
cp .env.example .env              # puis modifier les mots de passe
pip install pandas numpy pyarrow
python mocks/generate_silver_mock.py  # mock Silver (Membre 2), 50 000 lignes
python mocks/generate_mocks.py        # mock Gold (Membre 3) — NE PAS relancer pour Silver
docker compose --profile core up -d
```
Développer sans attendre les autres : `USE_MOCKS=1` lit `mocks/*.parquet`.
- Membre 2 travaille sur `mocks/silver_trades.parquet`.
- Membre 3 travaille sur `mocks/gold_metrics.parquet`.

## Règles Git
- `main` = stable (démo). Jamais de push direct : une branche par tâche (`feat/m1-nifi`, `feat/m2-gold`, `feat/m3-airflow`) + Pull Request relue par un autre membre.
- Chacun reste dans ses dossiers. Modifier `contracts/`, `docker-compose.yml` ou les mocks = prévenir les 2 autres.
- Ne jamais commiter `.env` ni de clés.

## Kappa : à démontrer (voir docs/)
Rejeu depuis Kafka après changement de logique (reset des offsets, reconstruction de Silver/Gold). Rétention Kafka : 7 jours.
