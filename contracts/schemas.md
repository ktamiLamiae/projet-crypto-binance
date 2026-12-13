# Contrats de données (à figer au Jour 1, modifier = prévenir les 2 autres)

## Topic Kafka `binance.trades`
Message JSON issu du stream Binance `<symbol>@trade` (champs bruts conservés).
Clé Kafka = symbol. Rétention : 7 jours (fenêtre de rejeu Kappa).

## Bronze `s3a://bronze/trades` (Delta) : produit par NiFi / Spark (Membre 1)
Message brut + `ingestion_ts` (timestamp) + `source` (string). Aucune perte.

## Silver `s3a://lakehouse/silver/trades` (Delta) : produit par `bronze_to_silver.py` (Membre 1)
| colonne | type | note |
|---|---|---|
| trade_id | long | clé de déduplication avec symbol |
| symbol | string | BTCUSDT, ETHUSDT, BNBUSDT, SOLUSDT |
| price | decimal(18,8) | > 0 |
| quantity | decimal(18,8) | > 0 |
| quote_volume | decimal(18,8) | price * quantity |
| is_buyer_maker | boolean | |
| event_time | timestamp (UTC) | heure du trade |
| ingestion_time | timestamp (UTC) | |

Mock : `mocks/silver_trades.parquet` (50 000 lignes, généré par `mocks/generate_silver_mock.py`).
Copie Delta de travail : `s3a://lakehouse/mock/silver/trades` (uploadée par `spark_jobs/upload_silver_mock.py`).

## Gold `s3a://lakehouse/gold/metrics_1m` (Delta) : produit par `build_gold_metrics.py` (Membre 2)
Une ligne par (symbol, minute).
| colonne | type |
|---|---|
| symbol | string |
| window_start / window_end | timestamp |
| open, high, low, close | double |
| volume | double |
| vwap | double |
| trade_count | long |
| volatility | double |
| buy_sell_ratio | double |
| return_1m | double |
| label_up_next | int (0/1, cible ML) |

Mock : `mocks/gold_metrics.parquet`

## Prédictions `s3a://lakehouse/gold/predictions` : produit par `batch_inference.py` (Membre 2)
symbol, window_start, prediction (0/1), probability (double), model_version (string).
