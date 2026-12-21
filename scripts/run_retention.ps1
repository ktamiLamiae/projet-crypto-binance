# Applique la politique de rétention (VACUUM Delta).
# Usage :
#   powershell.exe -NoProfile -ExecutionPolicy Bypass -File scripts/run_retention.ps1
#   powershell.exe -NoProfile -ExecutionPolicy Bypass -File scripts/run_retention.ps1 -Only gold.market_metrics_5m
param(
    [string]$Only = ""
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
$network = (docker network ls --filter "name=bigdata-net" --format "{{.Name}}" | Select-Object -First 1)
if (-not $network) { throw "Réseau bigdata-net introuvable" }

$image = "lakehouse-spark:3.5.1"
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
    "--conf", "spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog",
    "/opt/spark_jobs/retention_vacuum.py",
    "--policy-path", "/opt/governance/retention_policy.json"
)
if ($Only) { $spark += @("--only", $Only) }
docker @spark
if ($LASTEXITCODE -ne 0) { throw "VACUUM a échoué" }
