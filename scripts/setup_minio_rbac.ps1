# Crée les politiques et utilisateurs MinIO (RBAC) du projet.
# Les mots de passe viennent de .env (variables MINIO_RBAC_*).
param(
    [switch]$SkipStart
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

$required = @(
    "MINIO_ROOT_USER", "MINIO_ROOT_PASSWORD",
    "MINIO_RBAC_INGESTION_PASSWORD", "MINIO_RBAC_ETL_PASSWORD",
    "MINIO_RBAC_ML_PASSWORD", "MINIO_RBAC_ANALYST_PASSWORD",
    "MINIO_RBAC_AUDITOR_PASSWORD"
)
foreach ($name in $required) {
    if (-not $envVars[$name]) { throw "Variable absente de .env : $name" }
}

if (-not $SkipStart) {
    docker compose --profile core up -d minio | Out-Null
}
$network = (docker network ls --filter "name=bigdata-net" --format "{{.Name}}" | Select-Object -First 1)
if (-not $network) { throw "Réseau bigdata-net introuvable" }

$dockerArgs = @(
    "run", "--rm", "--network", $network,
    "-e", "MINIO_ROOT_USER=$($envVars['MINIO_ROOT_USER'])",
    "-e", "MINIO_ROOT_PASSWORD=$($envVars['MINIO_ROOT_PASSWORD'])",
    "-e", "MINIO_RBAC_INGESTION_PASSWORD=$($envVars['MINIO_RBAC_INGESTION_PASSWORD'])",
    "-e", "MINIO_RBAC_ETL_PASSWORD=$($envVars['MINIO_RBAC_ETL_PASSWORD'])",
    "-e", "MINIO_RBAC_ML_PASSWORD=$($envVars['MINIO_RBAC_ML_PASSWORD'])",
    "-e", "MINIO_RBAC_ANALYST_PASSWORD=$($envVars['MINIO_RBAC_ANALYST_PASSWORD'])",
    "-e", "MINIO_RBAC_AUDITOR_PASSWORD=$($envVars['MINIO_RBAC_AUDITOR_PASSWORD'])",
    "--mount", "type=bind,source=$root/governance/minio,target=/governance,readonly",
    "--entrypoint", "/bin/sh",
    "bitnamilegacy/minio:latest",
    "/governance/setup_rbac.sh"
)

docker @dockerArgs
if ($LASTEXITCODE -ne 0) { throw "Création RBAC MinIO impossible" }
