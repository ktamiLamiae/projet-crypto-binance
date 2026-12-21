# Démonstration lecture seule du périmètre M2.
# Affiche les tables Gold, le Cube SQL et les résultats ML déjà calculés.
# Usage :
#   powershell.exe -NoProfile -ExecutionPolicy Bypass -File scripts/demo_m2.ps1
$ErrorActionPreference = "Stop"
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root

Write-Host "== Demarrage des services (si necessaire) ==" -ForegroundColor Cyan
docker compose --profile core up -d minio spark-master spark-worker spark-thrift | Out-Null
Start-Sleep -Seconds 5
docker compose --profile core ps --format "table {{.Name}}\t{{.Status}}\t{{.Ports}}"

$dockerExec = @(
    "exec", "-e", "HOME=/tmp", "projet-bigdata-binance-spark-thrift-1",
    "/opt/spark/bin/beeline",
    "-u", "jdbc:hive2://localhost:10000/default",
    "-n", "spark", "--silent=true", "-e"
)

function Show-Query {
    param([string]$Title, [string]$Sql)
    Write-Host ""
    Write-Host "== $Title ==" -ForegroundColor Cyan
    & docker @dockerExec $Sql
}

Show-Query "Gold : nombre de lignes par table" @'
SELECT '1 min' AS granularite, COUNT(*) AS lignes FROM delta.`s3a://lakehouse/gold/market_metrics_1m`
UNION ALL
SELECT '5 min', COUNT(*) FROM delta.`s3a://lakehouse/gold/market_metrics_5m`
UNION ALL
SELECT '1 h', COUNT(*) FROM delta.`s3a://lakehouse/gold/market_metrics_1h`;
'@

Show-Query "Gold 5 min : extrait (BTCUSDT)" @'
SELECT symbol, window_start, close_price, vwap, buy_sell_ratio,
       ROUND(volatility_5m, 6) AS volatility_5m,
       ROUND(order_book_imbalance, 4) AS order_book_imbalance
FROM delta.`s3a://lakehouse/gold/market_metrics_5m`
WHERE symbol = 'BTCUSDT'
ORDER BY window_start
LIMIT 5;
'@

Show-Query "ML : runs d'entrainement" @'
SELECT run_id, model_type, ROUND(auc_test, 4) AS auc_test,
       ROUND(f1_test, 4) AS f1_test,
       ROUND(backtest_strategy_return, 4) AS backtest_return,
       backtest_trades
FROM delta.`s3a://lakehouse/gold/ml_runs`
ORDER BY run_timestamp;
'@

Show-Query "ML : predictions" @'
SELECT model_version, COUNT(*) AS predictions,
       ROUND(AVG(probability), 3) AS avg_probability
FROM delta.`s3a://lakehouse/gold/ml_predictions`
GROUP BY model_version;
'@

Write-Host ""
Write-Host "Console MinIO : http://localhost:9001  (minioadmin / minioadmin123)" -ForegroundColor Green
Write-Host "Parcourir : lakehouse/gold/ (market_metrics_*, ml_features_1m, ml_runs, ml_predictions)" -ForegroundColor Green
