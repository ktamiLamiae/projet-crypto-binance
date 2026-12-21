# Step 1 - Mock Silver -> MinIO en Delta Lake
# Usage : powershell.exe -NoProfile -ExecutionPolicy Bypass -File scripts/step1_mock_to_minio.ps1
$ErrorActionPreference = "Stop"

$root = Split-Path -Parent $PSScriptRoot
Set-Location $root

if (-not (Test-Path ".env")) { throw ".env manquant : copie .env.example vers .env" }
if (-not (Test-Path "mocks/silver_trades.parquet")) {
    throw "Mock manquant : lance d'abord python mocks/generate_silver_mock.py"
}

# Lire .env sans l'injecter dans tout le processus
$envVars = @{}
Get-Content ".env" | ForEach-Object {
    if ($_ -match '^\s*([A-Za-z_][A-Za-z0-9_]*)\s*=\s*(.*)\s*$') {
        $envVars[$matches[1]] = $matches[2].Trim()
    }
}
$user = $envVars["MINIO_ROOT_USER"]
$pass = $envVars["MINIO_ROOT_PASSWORD"]
if (-not $user -or -not $pass) { throw "MINIO_ROOT_USER / MINIO_ROOT_PASSWORD absents de .env" }

Write-Host "== 1. Verification de Docker ==" -ForegroundColor Cyan
docker info --format "Docker {{.ServerVersion}} ({{.OSType}})" | Out-Host

Write-Host "== 2. Demarrage de MinIO + Spark ==" -ForegroundColor Cyan
docker compose --profile core up -d minio spark-master spark-worker | Out-Host

Write-Host "== 3. Attente de MinIO ==" -ForegroundColor Cyan
$ready = $false
for ($i = 0; $i -lt 60; $i++) {
    try {
        Invoke-RestMethod -Uri "http://localhost:9000/minio/health/live" -TimeoutSec 2 | Out-Null
        $ready = $true; break
    } catch { Start-Sleep -Seconds 2 }
}
if (-not $ready) { throw "MinIO n'est pas pret sur http://localhost:9000" }
Write-Host "MinIO pret : http://localhost:9000 (console http://localhost:9001)" -ForegroundColor Green

Write-Host "== 4. Creation du bucket lakehouse ==" -ForegroundColor Cyan
$network = (docker network ls --filter "name=bigdata-net" --format "{{.Name}}" | Select-Object -First 1)
if (-not $network) { throw "Reseau bigdata-net introuvable" }
docker run --rm --network $network -e "MC_HOST_local=http://${user}:${pass}@minio:9000" `
    --entrypoint /opt/bitnami/minio-client/bin/mc bitnamilegacy/minio:latest `
    mb --ignore-existing local/lakehouse | Out-Host

Write-Host "== 5. Ecriture Delta via Spark (S3A) ==" -ForegroundColor Cyan
$image = "lakehouse-spark:3.5.1"
docker image inspect $image *> $null
if ($LASTEXITCODE -ne 0) {
    Write-Host "Image $image absente : construction..." -ForegroundColor Yellow
    docker build -t $image -f docker/spark/Dockerfile .
    if ($LASTEXITCODE -ne 0) { throw "Build de l'image Spark impossible" }
}
$sparkArgs = @(
    "run", "--rm", "--network", $network,
    "-e", "MINIO_ROOT_USER=$user",
    "-e", "MINIO_ROOT_PASSWORD=$pass",
    "-e", "MINIO_ENDPOINT=http://minio:9000",
    "-e", "MOCK_SILVER_PATH=s3a://lakehouse/mock/silver/trades",
    "-v", "${root}/spark_jobs:/opt/spark_jobs:ro",
    "-v", "${root}/mocks:/opt/mocks:ro",
    $image,
    "/opt/spark/bin/spark-submit",
    "--master", "local[2]",
    "--conf", "spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension",
    "--conf", "spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog",
    "/opt/spark_jobs/upload_silver_mock.py"
)
docker @sparkArgs
if ($LASTEXITCODE -ne 0) { throw "spark-submit a echoue (code $LASTEXITCODE)" }

if (Test-Path "mocks/silver_depth.parquet") {
    Write-Host "== 5b. Ecriture Delta du mock depth ==" -ForegroundColor Cyan
    $depthArgs = $sparkArgs.Clone()
    $depthArgs[-1] = "/opt/spark_jobs/upload_depth_mock.py"
    docker @depthArgs
    if ($LASTEXITCODE -ne 0) { throw "upload depth a echoue (code $LASTEXITCODE)" }
} else {
    Write-Host "Mock depth absent : lance python mocks/generate_depth_mock.py puis relance ce script." -ForegroundColor Yellow
}

Write-Host "== 6. Verification du Delta dans MinIO ==" -ForegroundColor Cyan
docker run --rm --network $network -e "MC_HOST_local=http://${user}:${pass}@minio:9000" `
    --entrypoint /opt/bitnami/minio-client/bin/mc bitnamilegacy/minio:latest `
    ls --recursive local/lakehouse/mock/silver/trades | Select-Object -First 12 | Out-Host

if (Test-Path "mocks/silver_depth.parquet") {
    docker run --rm --network $network -e "MC_HOST_local=http://${user}:${pass}@minio:9000" `
        --entrypoint /opt/bitnami/minio-client/bin/mc bitnamilegacy/minio:latest `
        ls --recursive local/lakehouse/mock/silver/depth | Select-Object -First 8 | Out-Host
}

Write-Host ""
Write-Host "OK - Delta trades : s3a://lakehouse/mock/silver/trades" -ForegroundColor Green
Write-Host "OK - Delta depth  : s3a://lakehouse/mock/silver/depth" -ForegroundColor Green
Write-Host "Console MinIO : http://localhost:9001  ($user / $pass)" -ForegroundColor Green
