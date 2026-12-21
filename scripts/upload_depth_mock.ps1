# Upload du mock depth vers s3a://lakehouse/mock/silver/depth (Delta).
# Prérequis : scripts/step1_mock_to_minio.ps1 déjà exécuté, et
# python mocks/generate_depth_mock.py déjà exécuté.
$ErrorActionPreference = "Stop"
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root

if (-not (Test-Path "mocks/silver_depth.parquet")) {
    throw "mocks/silver_depth.parquet absent : lance python mocks/generate_depth_mock.py"
}

$envVars = @{}
Get-Content ".env" | ForEach-Object {
    if ($_ -match '^\s*([A-Za-z_][A-Za-z0-9_]*)\s*=\s*(.*)\s*$') {
        $envVars[$matches[1]] = $matches[2].Trim()
    }
}
$user = $envVars["MINIO_ROOT_USER"]
$pass = $envVars["MINIO_ROOT_PASSWORD"]
$network = (docker network ls --filter "name=bigdata-net" --format "{{.Name}}" | Select-Object -First 1)
if (-not $network) { throw "Réseau bigdata-net introuvable : lance docker compose d'abord" }

$image = "lakehouse-spark:3.5.1"
docker image inspect $image *> $null
if ($LASTEXITCODE -ne 0) {
    docker build -t $image -f docker/spark/Dockerfile .
    if ($LASTEXITCODE -ne 0) { throw "Build de l'image Spark impossible" }
}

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
    /opt/spark_jobs/upload_depth_mock.py

if ($LASTEXITCODE -ne 0) { throw "upload_depth_mock.py a échoué (code $LASTEXITCODE)" }
