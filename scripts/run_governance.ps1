# Gouvernance : qualité, catalogue de métadonnées, lignage.
# Usage :
#   powershell.exe -NoProfile -ExecutionPolicy Bypass -File scripts/run_governance.ps1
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
$network = (docker network ls --filter "name=bigdata-net" --format "{{.Name}}" | Select-Object -First 1)
if (-not $network) { throw "Réseau bigdata-net introuvable : lance docker compose d'abord" }

$image = "lakehouse-spark:3.5.1"
docker image inspect $image *> $null
if ($LASTEXITCODE -ne 0) {
    docker build -t $image -f docker/spark/Dockerfile .
    if ($LASTEXITCODE -ne 0) { throw "Build de l'image Spark impossible" }
}

$spark = @(
    "run", "--rm", "--network", $network,
    "-e", "MINIO_ROOT_USER=$user",
    "-e", "MINIO_ROOT_PASSWORD=$pass",
    "-e", "MINIO_ENDPOINT=http://minio:9000",
    "--mount", "type=bind,source=$root/spark_jobs,target=/opt/spark_jobs,readonly",
    "--mount", "type=bind,source=$root/governance,target=/opt/governance,readonly",
    $image,
    "/opt/spark/bin/spark-submit",
    "--master", "local[2]",
    "--conf", "spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension",
    "--conf", "spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog"
)

Write-Host "== 1. Contrôles qualité ==" -ForegroundColor Cyan
$qualityArgs = $spark + @(
    "/opt/spark_jobs/data_quality.py",
    "--rules-path", "/opt/governance/quality_rules.json"
)
docker @qualityArgs
if ($LASTEXITCODE -ne 0) { throw "Des contrôles qualité critiques ont échoué" }

Write-Host "== 2. Publication catalogue + lignage ==" -ForegroundColor Cyan
$catalogArgs = $spark + @(
    "/opt/spark_jobs/publish_governance_catalog.py",
    "--catalog-path", "/opt/governance/catalog.json",
    "--lineage-path", "/opt/governance/lineage.json"
)
docker @catalogArgs
if ($LASTEXITCODE -ne 0) { throw "Publication du catalogue impossible" }

Write-Host "== 3. Génération du lignage Mermaid ==" -ForegroundColor Cyan
python governance\generate_lineage.py
if ($LASTEXITCODE -ne 0) { throw "Génération du lignage impossible" }

Write-Host ""
Write-Host "OK - Qualité : s3a://lakehouse/governance/quality_results" -ForegroundColor Green
Write-Host "OK - Catalogue : s3a://lakehouse/governance/catalog" -ForegroundColor Green
Write-Host "OK - Lignage : s3a://lakehouse/governance/lineage" -ForegroundColor Green
Write-Host "OK - Documentation : docs/DATA_LINEAGE.md" -ForegroundColor Green
