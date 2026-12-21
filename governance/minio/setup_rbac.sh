#!/bin/sh
# Crée les utilisateurs et politiques MinIO du projet.
# Exécution depuis un conteneur MinIO/mc connecté au réseau bigdata-net :
#   docker run --rm --network projet-bigdata-binance_bigdata-net \
#     -e MINIO_ROOT_USER -e MINIO_ROOT_PASSWORD ... \
#     -e MINIO_RBAC_INGESTION_PASSWORD ... \
#     -v "$PWD/governance/minio:/governance:ro" \
#     --entrypoint /bin/sh bitnamilegacy/minio:latest /governance/setup_rbac.sh
set -eu

MINIO_URL="${MINIO_URL:-http://minio:9000}"
: "${MINIO_ROOT_USER:?MINIO_ROOT_USER manquant}"
: "${MINIO_ROOT_PASSWORD:?MINIO_ROOT_PASSWORD manquant}"
: "${MINIO_RBAC_INGESTION_PASSWORD:?MINIO_RBAC_INGESTION_PASSWORD manquant}"
: "${MINIO_RBAC_ETL_PASSWORD:?MINIO_RBAC_ETL_PASSWORD manquant}"
: "${MINIO_RBAC_ML_PASSWORD:?MINIO_RBAC_ML_PASSWORD manquant}"
: "${MINIO_RBAC_ANALYST_PASSWORD:?MINIO_RBAC_ANALYST_PASSWORD manquant}"
: "${MINIO_RBAC_AUDITOR_PASSWORD:?MINIO_RBAC_AUDITOR_PASSWORD manquant}"

SCRIPT_DIR=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
ALIAS=governance
export MC_CONFIG_DIR="${MC_CONFIG_DIR:-/tmp/.mc}"

mc alias set "$ALIAS" "$MINIO_URL" "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null

create_policy() {
  name=$1
  file=$2
  mc admin policy create "$ALIAS" "proj-$name" "$file" >/dev/null 2>&1 || true
}

create_user() {
  user=$1
  pass=$2
  mc admin user add "$ALIAS" "$user" "$pass" >/dev/null 2>&1 || true
}

create_policy ingestion "$SCRIPT_DIR/policies/ingestion-rw.json"
create_policy etl "$SCRIPT_DIR/policies/etl-rw.json"
create_policy ml "$SCRIPT_DIR/policies/ml-rw.json"
create_policy analyst "$SCRIPT_DIR/policies/analyst-ro.json"
create_policy auditor "$SCRIPT_DIR/policies/auditor-ro.json"

create_user ingestion "$MINIO_RBAC_INGESTION_PASSWORD"
create_user etl "$MINIO_RBAC_ETL_PASSWORD"
create_user mlops "$MINIO_RBAC_ML_PASSWORD"
create_user analyst "$MINIO_RBAC_ANALYST_PASSWORD"
create_user auditor "$MINIO_RBAC_AUDITOR_PASSWORD"

mc admin policy attach "$ALIAS" proj-ingestion --user ingestion >/dev/null 2>&1 || true
mc admin policy attach "$ALIAS" proj-etl --user etl >/dev/null 2>&1 || true
mc admin policy attach "$ALIAS" proj-ml --user mlops >/dev/null 2>&1 || true
mc admin policy attach "$ALIAS" proj-analyst --user analyst >/dev/null 2>&1 || true
mc admin policy attach "$ALIAS" proj-auditor --user auditor >/dev/null 2>&1 || true

echo "Politiques et utilisateurs MinIO créés : ingestion, etl, mlops, analyst, auditor"
