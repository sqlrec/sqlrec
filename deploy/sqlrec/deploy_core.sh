#!/bin/bash
set -exo pipefail
dir="$(CDPATH= cd -- "$(dirname -- "$0")" && pwd -P)"

# Both deployment paths use an existing PostgreSQL database and Hive Metastore.
: "${POSTGRESQL_HOST:?Set POSTGRESQL_HOST}"
: "${META_DB_USER:?Set META_DB_USER}"
: "${META_DB_PASSWORD:?Set META_DB_PASSWORD}"
: "${HIVE_METASTORE_URI:?Set HIVE_METASTORE_URI}"
POSTGRESQL_PORT="${POSTGRESQL_PORT:-5432}"
POSTGRESQL_DB="${POSTGRESQL_DB:-sqlrec}"
if ! [[ "${POSTGRESQL_PORT}" =~ ^[1-9][0-9]{0,4}$ ]] || [ "${POSTGRESQL_PORT}" -gt 65535 ]; then
  echo "ERROR: invalid POSTGRESQL_PORT: ${POSTGRESQL_PORT}" >&2
  exit 1
fi
export META_DB_URL="jdbc:postgresql://${POSTGRESQL_HOST}:${POSTGRESQL_PORT}/${POSTGRESQL_DB}"
if [ -n "${PGSSLMODE:-}" ]; then
  META_DB_URL="${META_DB_URL}?sslmode=${PGSSLMODE}"
fi
export MODEL_BASE_PATH="${MODEL_BASE_PATH:-/user/sqlrec/models}"
export FLINK_SQL_GATEWAY_ADDRESS="${FLINK_SQL_GATEWAY_ADDRESS:-}"
export FLINK_SQL_GATEWAY_PORT="${FLINK_SQL_GATEWAY_PORT:-10000}"

# Check credentials before env.sh supplies development defaults.
case "${AUTH_ENABLED:-true}" in
  true)
    : "${AUTH_USERNAME:?Set AUTH_USERNAME}"
    : "${AUTH_PASSWORD:?Set AUTH_PASSWORD}"
    ;;
  false) ;;
  *) echo 'ERROR: AUTH_ENABLED must be true or false.' >&2; exit 1 ;;
esac

PSQL_MAX_ATTEMPTS="${PSQL_MAX_ATTEMPTS:-30}"
PSQL_RETRY_INTERVAL="${PSQL_RETRY_INTERVAL:-5}"
export PGCONNECT_TIMEOUT="${PGCONNECT_TIMEOUT:-10}"
if ! [[ "${PSQL_MAX_ATTEMPTS}" =~ ^[1-9][0-9]*$ ]] || ! [ "${PSQL_MAX_ATTEMPTS}" -gt 0 ]; then
  echo "ERROR: PSQL_MAX_ATTEMPTS must be a positive integer." >&2
  exit 1
fi
if ! [[ "${PSQL_RETRY_INTERVAL}" =~ ^(0|[1-9][0-9]*)$ ]] || ! [ "${PSQL_RETRY_INTERVAL}" -ge 0 ]; then
  echo "ERROR: PSQL_RETRY_INTERVAL must be a non-negative integer." >&2
  exit 1
fi
if ! [[ "${PGCONNECT_TIMEOUT}" =~ ^[1-9][0-9]*$ ]] || ! [ "${PGCONNECT_TIMEOUT}" -gt 0 ]; then
  echo "ERROR: PGCONNECT_TIMEOUT must be a positive integer." >&2
  exit 1
fi

# Standalone defaults. deploy.sh inherits the existing resource settings from env.sh.
export BASE_DIR="${BASE_DIR:-${dir%/*}/data/prod/${NAMESPACE:-sqlrec}}"
export RESOURCE_STORAGE_SIZE="${RESOURCE_STORAGE_SIZE:-20Gi}"
export CONTAINER_ARCH="${CONTAINER_ARCH:-amd64}"
source "${dir}/../env.sh"
require_commands kubectl envsubst psql
if [ "${AUTH_ENABLED}" = false ]; then
  unset AUTH_USERNAME AUTH_PASSWORD
fi

if [ "$#" -eq 0 ]; then
  : "${HADOOP_CONFIG_DIR:?Set HADOOP_CONFIG_DIR}"
  for file in core-site.xml hdfs-site.xml; do
    if [ ! -s "${HADOOP_CONFIG_DIR}/${file}" ]; then
      echo "ERROR: missing or empty ${HADOOP_CONFIG_DIR}/${file}" >&2
      exit 1
    fi
  done
  require_commands curl tar
  export STORAGE_MODE=shared
  namespace="$(kubectl get namespace "${NAMESPACE}" --ignore-not-found -o name)"
  if [ -z "${namespace}" ]; then
    kubectl create namespace "${NAMESPACE}"
  fi
  bash "${dir}/../storage/deploy.sh"
  bash "${dir}/../hadoop/init.sh" --container-only
  conf="${HADOOP_HOME}/etc/hadoop"
  cp "${HADOOP_CONFIG_DIR}/core-site.xml" "${HADOOP_CONFIG_DIR}/hdfs-site.xml" "${conf}/"
  if [ -s "${HADOOP_CONFIG_DIR}/hive-site.xml" ]; then
    cp "${HADOOP_CONFIG_DIR}/hive-site.xml" "${conf}/"
  else
    # Clear Hive settings left by a previous deployment.
    echo '<configuration/>' > "${conf}/hive-site.xml"
  fi
  bash "${dir}/../storage/sync.sh" --client-only
elif [ "$#" -eq 1 ] && [ "$1" = --reuse-resources ]; then
  # Reuse the resource PVC prepared during the initial deployment.
  kubectl get pvc "${RESOURCE_PVC_NAME}" -n "${NAMESPACE}" >/dev/null
else
  echo "Usage: $0 [--reuse-resources]" >&2
  exit 2
fi

if [ -n "${SQLREC_SERVICE_ACCOUNT:-}" ]; then
  kubectl get serviceaccount "${SQLREC_SERVICE_ACCOUNT}" -n "${NAMESPACE}" >/dev/null
else
  export SQLREC_SERVICE_ACCOUNT=sqlrec
  kubectl create serviceaccount sqlrec -n "${NAMESPACE}" --dry-run=client -o yaml | kubectl apply -f -
  kubectl create clusterrolebinding sqlrec-role --clusterrole=edit \
    --serviceaccount="${NAMESPACE}:sqlrec" --dry-run=client -o yaml | kubectl apply -f -
fi

export PGPASSWORD="${META_DB_PASSWORD}"
psql_args=(-X -w -h "${POSTGRESQL_HOST}" -p "${POSTGRESQL_PORT}" -U "${META_DB_USER}" -d "${POSTGRESQL_DB}" -v ON_ERROR_STOP=1)
# Retry connection readiness only; SQL errors must stop deployment immediately.
for ((attempt = 1; attempt <= PSQL_MAX_ATTEMPTS; attempt++)); do
  if psql "${psql_args[@]}" -c 'SELECT 1' >/dev/null; then
    break
  fi
  if [ "${attempt}" -eq "${PSQL_MAX_ATTEMPTS}" ]; then
    echo "ERROR: PostgreSQL is not ready after ${PSQL_MAX_ATTEMPTS} attempts." >&2
    exit 1
  fi
  echo "PostgreSQL is not ready; retrying in ${PSQL_RETRY_INTERVAL}s (${attempt}/${PSQL_MAX_ATTEMPTS})..." >&2
  sleep "${PSQL_RETRY_INTERVAL}"
done

if ! psql "${psql_args[@]}" --single-transaction -f "${dir}/../sql/master.sql"; then
  echo "ERROR: failed to initialize SQLRec schema; stopping deployment." >&2
  exit 1
fi

DEFAULT_JAVA_TOOL_OPTIONS="-XX:+UseCompactObjectHeaders -XX:+UseStringDeduplication"
export JAVA_TOOL_OPTIONS="${JAVA_TOOL_OPTIONS:-${DEFAULT_JAVA_TOOL_OPTIONS}}"
if [ "${DEBUG_MODE:-false}" = "true" ]; then
  export JAVA_TOOL_OPTIONS="-agentlib:jdwp=transport=dt_socket,server=y,suspend=n,address=*:${SQLREC_DEBUG_PORT}"
fi

export DEBUG_TRACE="${DEBUG_TRACE:-false}"
export TRACE_ENDPOINT="${TRACE_ENDPOINT:-}"
export TRACE_SERVICE_NAME="${TRACE_SERVICE_NAME:-sqlrec}"

envsubst < "${dir}/sqlrec.yaml" | kubectl apply -n "${NAMESPACE}" -f -
kubectl rollout status deployment/sqlrec -n "${NAMESPACE}" --timeout="${DEPLOY_TIMEOUT}s"
