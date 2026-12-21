# Contrats de données (à figer au Jour 1, modifier = prévenir les 2 autres)

## Topic Kafka `binance.trades.raw`
Message JSON issu du stream Binance `<symbol>@trade` (champs bruts conservés).
Clé Kafka = symbol. Rétention : 7 jours (fenêtre de rejeu Kappa).

## Bronze `s3a://lakehouse/bronze/trades` (Delta) : produit par NiFi / Spark (Membre 1)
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

## Silver depth `s3a://lakehouse/silver/depth` (Delta) : Membre 1
Carnet simplifié au meilleur bid/ask, nécessaire à l'order book imbalance.

| colonne | type |
|---|---|
| symbol | string |
| event_time | timestamp (UTC) |
| best_bid / best_ask | decimal(18,8) |
| bid_volume / ask_volume | decimal(18,8) |
| ingestion_time | timestamp (UTC) |

Mock : `mocks/silver_depth.parquet` ; copie Delta : `s3a://lakehouse/mock/silver/depth`.

## Gold `s3a://lakehouse/gold/market_metrics_1m`, `..._5m`, `..._1h` (Delta) : `build_gold_metrics.py` (Membre 2)
Une ligne par `(symbol, window_start)`. Tables partitionnées par `symbol`.
La table 1 min porte `volatility_1m`, la 5 min `volatility_5m`, la 1 h `volatility_1h`.

| colonne | type | note |
|---|---|---|
| symbol | string | partition |
| window_start / window_end | timestamp | fenêtre event-time |
| open_price / high_price / low_price / close_price | decimal(18,8) | OHLC, open/close ordonnés par `(event_time, trade_id)` |
| total_volume | decimal(28,8) | somme des quantités |
| quote_volume | decimal(28,8) | somme des notionnels |
| vwap | decimal(38,8) | `sum(price*quantity)/sum(quantity)` |
| buy_volume | decimal(28,8) | `is_buyer_maker = false` (acheteur agressif) |
| sell_volume | decimal(28,8) | `is_buyer_maker = true` (vendeur agressif) |
| buy_sell_ratio | double | `buy_volume / (sell_volume + 1e-9)` |
| volatility_1m / volatility_5m / volatility_1h | double | `stddev(log(price))` sur la fenêtre |
| order_book_imbalance | double | moyenne de `(bid_volume - ask_volume)/(bid_volume + ask_volume + 1e-9)` |
| spread | double | moyenne de `best_ask - best_bid` |
| mid_price | double | moyenne de `(best_ask + best_bid)/2` |
| trade_count | long | `count(trade_id)` |

## Features ML `s3a://lakehouse/gold/ml_features_1m` (Delta) : `build_features.py` (Membre 2)
`symbol, window_start, close_price, total_volume, return_1m, log_return_1m, sma_5, sma_15, ema_5, ema_15, rsi_14, volume_sma_5, volume_ratio, volatility_1m, buy_sell_ratio, order_book_imbalance, spread, trade_count, target_return_5m, label_up_next`.

## Prédictions `s3a://lakehouse/gold/ml_predictions` (Delta) : `batch_inference.py` (Membre 2)
`symbol, window_start, prediction (0/1), probability (double), close_price, model_version (string), prediction_time`.

## Métriques ML `s3a://lakehouse/gold/ml_runs` (Delta) : `train_ml_model.py` (Membre 2)
`run_id, run_timestamp, model_type, model_version, model_path, features, train_rows, validation_rows, test_rows, auc_validation, auc_test, f1_test, precision_test, recall_test, accuracy_test, backtest_strategy_return, backtest_buy_hold_return, backtest_trades, backtest_hit_rate, backtest_sharpe`.
