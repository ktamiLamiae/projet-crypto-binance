# Data Lineage — du WebSocket Binance aux dashboards

> Généré depuis `governance/lineage.json` par `governance/generate_lineage.py`.

```mermaid
flowchart LR
    binance_websocket_trades["binance.websocket.trades"]
    nifi_binance_flow["nifi.binance_flow"]
    binance_websocket_trades -->|ConnectWebSocket| nifi_binance_flow
    kafka_binance_trades_raw["kafka.binance.trades.raw"]
    nifi_binance_flow -->|PublishKafka_2_6| kafka_binance_trades_raw
    bronze_trades["bronze.trades"]
    kafka_binance_trades_raw -->|Spark Structured Streaming Kafka -> Delta| bronze_trades
    silver_trades["silver.trades"]
    bronze_trades -->|parsing + qualité + déduplication| silver_trades
    quarantine_trades["quarantine.trades"]
    bronze_trades -->|rejet des lignes invalides| quarantine_trades
    gold_market_metrics_1m["gold.market_metrics_1m"]
    silver_trades -->|agrégation fenêtre 1 min| gold_market_metrics_1m
    gold_market_metrics_5m["gold.market_metrics_5m"]
    silver_trades -->|agrégation fenêtre 5 min| gold_market_metrics_5m
    gold_market_metrics_1h["gold.market_metrics_1h"]
    silver_trades -->|agrégation fenêtre 1 h| gold_market_metrics_1h
    silver_depth["silver.depth"]
    silver_depth -->|join order book imbalance| gold_market_metrics_1m
    silver_depth -->|join order book imbalance| gold_market_metrics_5m
    silver_depth -->|join order book imbalance| gold_market_metrics_1h
    mock_silver_trades["mock.silver.trades"]
    mock_silver_trades -->|agrégation fenêtre 1 min (mock)| gold_market_metrics_1m
    mock_silver_trades -->|agrégation fenêtre 5 min (mock)| gold_market_metrics_5m
    mock_silver_trades -->|agrégation fenêtre 1 h (mock)| gold_market_metrics_1h
    mock_silver_depth["mock.silver.depth"]
    mock_silver_depth -->|join order book imbalance (mock)| gold_market_metrics_1m
    mock_silver_depth -->|join order book imbalance (mock)| gold_market_metrics_5m
    mock_silver_depth -->|join order book imbalance (mock)| gold_market_metrics_1h
    gold_ml_features_1m["gold.ml_features_1m"]
    gold_market_metrics_1m -->|feature engineering| gold_ml_features_1m
    models_gbt_v1["models.gbt_v1"]
    gold_ml_features_1m -->|entraînement GBTClassifier| models_gbt_v1
    gold_ml_predictions["gold.ml_predictions"]
    gold_ml_features_1m -->|inférence batch| gold_ml_predictions
    models_gbt_v1 -->|application du modèle| gold_ml_predictions
    gold_ml_runs["gold.ml_runs"]
    mlflow["mlflow"]
    gold_ml_runs -->|tracking des runs| mlflow
    spark_thrift["spark.thrift"]
    gold_market_metrics_5m -->|exposition SQL (cube)| spark_thrift
    gold_market_metrics_1m -->|exposition SQL (cube)| spark_thrift
    gold_market_metrics_1h -->|exposition SQL (cube)| spark_thrift
    gold_ml_predictions -->|exposition SQL (cube)| spark_thrift
    superset_dashboards["superset.dashboards"]
    spark_thrift -->|requêtes JDBC/Thrift| superset_dashboards
    governance_quality_results["governance.quality_results"]
    gold_market_metrics_5m -->|contrôles qualité| governance_quality_results
    gold_market_metrics_1m -->|contrôles qualité| governance_quality_results
    gold_market_metrics_1h -->|contrôles qualité| governance_quality_results
    gold_ml_predictions -->|contrôles qualité| governance_quality_results
    gold_ml_features_1m -->|contrôles qualité| governance_quality_results
    mock_silver_trades -->|contrôles qualité mock| governance_quality_results
    mock_silver_depth -->|contrôles qualité mock| governance_quality_results
    governance_catalog["governance.catalog"]
    openmetadata["openmetadata"]
    governance_catalog -->|ingestion du catalogue| openmetadata
    governance_lineage["governance.lineage"]
    governance_lineage -->|ingestion du lignage| openmetadata
    governance_quality_results -->|taux de conformité qualité| superset_dashboards
```

## Détail des dépendances

| Source | Cible | Transformation | Propriétaire |
|---|---|---|---|
| `binance.websocket.trades` | `nifi.binance_flow` | ConnectWebSocket | M1 |
| `nifi.binance_flow` | `kafka.binance.trades.raw` | PublishKafka_2_6 | M1 |
| `kafka.binance.trades.raw` | `bronze.trades` | Spark Structured Streaming Kafka -> Delta | M1 |
| `bronze.trades` | `silver.trades` | parsing + qualité + déduplication | M1 |
| `bronze.trades` | `quarantine.trades` | rejet des lignes invalides | M1 |
| `silver.trades` | `gold.market_metrics_1m` | agrégation fenêtre 1 min | M2 |
| `silver.trades` | `gold.market_metrics_5m` | agrégation fenêtre 5 min | M2 |
| `silver.trades` | `gold.market_metrics_1h` | agrégation fenêtre 1 h | M2 |
| `silver.depth` | `gold.market_metrics_1m` | join order book imbalance | M2 |
| `silver.depth` | `gold.market_metrics_5m` | join order book imbalance | M2 |
| `silver.depth` | `gold.market_metrics_1h` | join order book imbalance | M2 |
| `mock.silver.trades` | `gold.market_metrics_1m` | agrégation fenêtre 1 min (mock) | M2 |
| `mock.silver.trades` | `gold.market_metrics_5m` | agrégation fenêtre 5 min (mock) | M2 |
| `mock.silver.trades` | `gold.market_metrics_1h` | agrégation fenêtre 1 h (mock) | M2 |
| `mock.silver.depth` | `gold.market_metrics_1m` | join order book imbalance (mock) | M2 |
| `mock.silver.depth` | `gold.market_metrics_5m` | join order book imbalance (mock) | M2 |
| `mock.silver.depth` | `gold.market_metrics_1h` | join order book imbalance (mock) | M2 |
| `gold.market_metrics_1m` | `gold.ml_features_1m` | feature engineering | M2 |
| `gold.ml_features_1m` | `models.gbt_v1` | entraînement GBTClassifier | M2 |
| `gold.ml_features_1m` | `gold.ml_predictions` | inférence batch | M2 |
| `models.gbt_v1` | `gold.ml_predictions` | application du modèle | M2 |
| `gold.ml_runs` | `mlflow` | tracking des runs | M3 |
| `gold.market_metrics_5m` | `spark.thrift` | exposition SQL (cube) | M2 |
| `gold.market_metrics_1m` | `spark.thrift` | exposition SQL (cube) | M2 |
| `gold.market_metrics_1h` | `spark.thrift` | exposition SQL (cube) | M2 |
| `gold.ml_predictions` | `spark.thrift` | exposition SQL (cube) | M2 |
| `spark.thrift` | `superset.dashboards` | requêtes JDBC/Thrift | M3 |
| `gold.market_metrics_5m` | `governance.quality_results` | contrôles qualité | M2/M3 |
| `gold.market_metrics_1m` | `governance.quality_results` | contrôles qualité | M2/M3 |
| `gold.market_metrics_1h` | `governance.quality_results` | contrôles qualité | M2/M3 |
| `gold.ml_predictions` | `governance.quality_results` | contrôles qualité | M2/M3 |
| `gold.ml_features_1m` | `governance.quality_results` | contrôles qualité | M2/M3 |
| `mock.silver.trades` | `governance.quality_results` | contrôles qualité mock | M2/M3 |
| `mock.silver.depth` | `governance.quality_results` | contrôles qualité mock | M2/M3 |
| `governance.catalog` | `openmetadata` | ingestion du catalogue | M3 |
| `governance.lineage` | `openmetadata` | ingestion du lignage | M3 |
| `governance.quality_results` | `superset.dashboards` | taux de conformité qualité | M3 |
