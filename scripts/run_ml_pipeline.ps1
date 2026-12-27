# Chaîne ML M2 : features -> entraînement/évaluation/backtest -> inférence.
# Exemple :
#   powershell.exe -NoProfile -ExecutionPolicy Bypass -File scripts/run_ml_pipeline.ps1 `
#       -ModelType gbt -ModelVersion gbt_v1
param(
    [ValidateSet("gbt", "rf")]
    [string]$ModelType = "gbt",
    [string]$ModelVersion = "gbt_v1",
    [double]$CostBps = 1.0,
    [string]$InputGoldPath = "s3a://lakehouse/gold/market_metrics_1m",
    [string]$FeaturesPath = "s3a://lakehouse/gold/ml_features_1m",
    [string]$MetricsPath = "s3a://lakehouse/gold/ml_runs",
    [string]$PredictionsPath = "s3a://lakehouse/gold/ml_predictions",
    [string]$ModelPath = "",
    [switch]$UseRbac
)

$ErrorActionPreference = "Stop"
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root

$envVars = @{}
Get-Content ".env" | ForEach-Object {
    if ($_ -match '^\s*([A-Za-z_][A-Za-z0-9_]*)\s*=\s*(.*)\s*$') {
        $envVars[$matches[1]] = $matches[2].Trim()
    }
}
$user = $envVars["MINIO_ROOT_USER"]
$pass = $envVars["MINIO_ROOT_PASSWORD"]
if ($UseRbac) {
    $user = "mlops"
    $pass = $envVars["MINIO_RBAC_ML_PASSWORD"]
    if (-not $pass) { throw "MINIO_RBAC_ML_PASSWORD absent de .env" }
}
$network = (docker network ls --filter "name=bigdata-net" --format "{{.Name}}" | Select-Object -First 1)
if (-not $network) { throw "Réseau bigdata-net introuvable : lance docker compose d'abord" }

$image = "lakehouse-spark:3.5.1"
docker image inspect $image *> $null
if ($LASTEXITCODE -ne 0) {
    docker build -t $image -f docker/spark/Dockerfile .
    if ($LASTEXITCODE -ne 0) { throw "Build de l'image Spark impossible" }
}

$featuresPath = $FeaturesPath
$modelPath = if ($ModelPath) { $ModelPath } else { "s3a://lakehouse/models/$ModelVersion" }
$metricsPath = $MetricsPath
$predictionsPath = $PredictionsPath

$spark = @(
    "run", "--rm", "--network", $network,
    "-e", "MINIO_ROOT_USER=$user",
    "-e", "MINIO_ROOT_PASSWORD=$pass",
    "-e", "MINIO_ENDPOINT=http://minio:9000",
    "--mount", "type=bind,source=$root/spark_jobs,target=/opt/spark_jobs,readonly",
    $image,
    "/opt/spark/bin/spark-submit",
    "--master", "local[2]",
    "--conf", "spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension",
    "--conf", "spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog"
)

Write-Host "== 1. Feature engineering ==" -ForegroundColor Cyan
$args1 = $spark + @("/opt/spark_jobs/build_features.py", "--input-path", $InputGoldPath, "--output-path", $featuresPath)
docker @args1
if ($LASTEXITCODE -ne 0) { throw "build_features.py a échoué" }

Write-Host "== 2. Entraînement + évaluation + backtest ==" -ForegroundColor Cyan
$args2 = $spark + @(
    "/opt/spark_jobs/train_ml_model.py",
    "--features-path", $featuresPath,
    "--model-type", $ModelType,
    "--model-version", $ModelVersion,
    "--model-path", $modelPath,
    "--metrics-path", $metricsPath,
    "--cost-bps", "$CostBps"
)
docker @args2
if ($LASTEXITCODE -ne 0) { throw "train_ml_model.py a échoué" }

Write-Host "== 3. Inférence batch ==" -ForegroundColor Cyan
$args3 = $spark + @(
    "/opt/spark_jobs/batch_inference.py",
    "--features-path", $featuresPath,
    "--model-path", $modelPath,
    "--model-version", $ModelVersion,
    "--output-path", $predictionsPath
)
docker @args3
if ($LASTEXITCODE -ne 0) { throw "batch_inference.py a échoué" }

Write-Host ""
Write-Host "OK - Modèle : $modelPath" -ForegroundColor Green
Write-Host "OK - Métriques : $metricsPath" -ForegroundColor Green
Write-Host "OK - Prédictions : $predictionsPath" -ForegroundColor Green
