# Lance build_gold_metrics.py dans le conteneur Spark, avec les jars Delta/S3A.
# Exemples :
#   powershell.exe -NoProfile -ExecutionPolicy Bypass -File scripts/run_gold.ps1
#   powershell.exe -NoProfile -ExecutionPolicy Bypass -File scripts/run_gold.ps1 `
#       -Mode reprocess -InputPath s3a://lakehouse/mock/silver/trades
#   powershell.exe -NoProfile -ExecutionPolicy Bypass -File scripts/run_gold.ps1 `
#       -Mode stream -Once -InputPath s3a://lakehouse/mock/silver/trades
param(
    [ValidateSet("stream", "reprocess")]
    [string]$Mode = "reprocess",
    [string]$InputPath = "s3a://lakehouse/silver/trades",
    [string]$Output1m = "s3a://lakehouse/gold/market_metrics_1m",
    [string]$Output5m = "s3a://lakehouse/gold/market_metrics_5m",
    [string]$Output1h = "s3a://lakehouse/gold/market_metrics_1h",
    [string]$DepthPath = "s3a://lakehouse/silver/depth",
    [string]$CheckpointRoot = "s3a://lakehouse/gold/_checkpoints",
    [switch]$Once,
    [string]$Watermark = "2 minutes",
    [string]$Trigger = "1 minute",
    [switch]$NoDepth,
    [switch]$UseRbac
)

$ErrorActionPreference = "Stop"
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root

if ($Once -and $Mode -ne "stream") {
    throw "-Once n'est valide qu'avec -Mode stream"
}

$envVars = @{}
Get-Content ".env" | ForEach-Object {
    if ($_ -match '^\s*([A-Za-z_][A-Za-z0-9_]*)\s*=\s*(.*)\s*$') {
        $envVars[$matches[1]] = $matches[2].Trim()
    }
}
$user = $envVars["MINIO_ROOT_USER"]
$pass = $envVars["MINIO_ROOT_PASSWORD"]
if ($UseRbac) {
    $user = "etl"
    $pass = $envVars["MINIO_RBAC_ETL_PASSWORD"]
    if (-not $pass) { throw "MINIO_RBAC_ETL_PASSWORD absent de .env" }
}
$network = (docker network ls --filter "name=bigdata-net" --format "{{.Name}}" | Select-Object -First 1)
if (-not $network) { throw "Réseau bigdata-net introuvable : lance docker compose d'abord" }

$image = "lakehouse-spark:3.5.1"
docker image inspect $image *> $null
if ($LASTEXITCODE -ne 0) {
    Write-Host "Image $image absente : construction..." -ForegroundColor Yellow
    docker build -t $image -f docker/spark/Dockerfile .
    if ($LASTEXITCODE -ne 0) { throw "Build de l'image Spark impossible" }
}

$scriptArgs = @(
    "--input-path", $InputPath,
    "--mode", $Mode,
    "--output-1m", $Output1m,
    "--output-5m", $Output5m,
    "--output-1h", $Output1h,
    "--depth-path", $DepthPath,
    "--checkpoint-root", $CheckpointRoot,
    "--watermark", $Watermark,
    "--trigger", $Trigger
)
if ($Once) { $scriptArgs += "--once" }
if ($NoDepth) { $scriptArgs += "--no-depth" }

docker run --rm --network $network `
    -e "MINIO_ROOT_USER=$user" `
    -e "MINIO_ROOT_PASSWORD=$pass" `
    -e "MINIO_ENDPOINT=http://minio:9000" `
    --mount "type=bind,source=$root/spark_jobs,target=/opt/spark_jobs,readonly" `
    --mount "type=bind,source=$root/mocks,target=/opt/mocks,readonly" `
    $image `
    /opt/spark/bin/spark-submit `
    --master local[2] `
    --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension `
    --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog `
    /opt/spark_jobs/build_gold_metrics.py @scriptArgs

if ($LASTEXITCODE -ne 0) { throw "build_gold_metrics.py a échoué (code $LASTEXITCODE)" }
