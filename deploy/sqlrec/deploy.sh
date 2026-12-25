#!/bin/bash
set -exo pipefail
dir="$(CDPATH= cd -- "$(dirname -- "$0")" && pwd -P)"

# 1. Use the same namespace, PVC, client paths and service ports as the
# development stack. env.sh also provides SQLREC_VERSION and login credentials.
source "${dir}/../env.sh"
: "${NODE_IP:?Set NODE_IP to a reachable Kubernetes node address}"

# 2. Connect local psql and the SQLRec Pod to the same development database.
export POSTGRESQL_HOST="${NODE_IP}"
export POSTGRESQL_PORT="${SQLREC_POSTGRESQL_PORT}"
export POSTGRESQL_DB=sqlrec
export PGSSLMODE=disable
export META_DB_USER="${SQLREC_POSTGRESQL_USER}"
export META_DB_PASSWORD="${SQLREC_POSTGRESQL_PASSWORD}"
export META_DB_URL="jdbc:postgresql://${POSTGRESQL_HOST}:${POSTGRESQL_PORT}/${POSTGRESQL_DB}?sslmode=${PGSSLMODE}"

PSQL_MAX_ATTEMPTS="${PSQL_MAX_ATTEMPTS:-30}"
PSQL_RETRY_INTERVAL="${PSQL_RETRY_INTERVAL:-5}"  # Seconds between probes
export PGCONNECT_TIMEOUT="${PGCONNECT_TIMEOUT:-10}"  # Seconds per connection

require_commands psql
for name in PSQL_MAX_ATTEMPTS PGCONNECT_TIMEOUT; do
  if ! [[ "${!name}" =~ ^[1-9][0-9]*$ ]] || ! [ "${!name}" -gt 0 ]; then
    echo "ERROR: ${name} must be a positive integer." >&2
    exit 1
  fi
done
if ! [[ "${PSQL_RETRY_INTERVAL}" =~ ^(0|[1-9][0-9]*)$ ]] || ! [ "${PSQL_RETRY_INTERVAL}" -ge 0 ]; then
  echo "ERROR: PSQL_RETRY_INTERVAL must be a non-negative integer." >&2
  exit 1
fi

# 3. Configure the Pod. Reuse an explicitly supplied ServiceAccount.
export CREATE_SQLREC_SERVICE_ACCOUNT=false
if [ -z "${SQLREC_SERVICE_ACCOUNT:-}" ]; then
  export SQLREC_SERVICE_ACCOUNT=sqlrec
  export CREATE_SQLREC_SERVICE_ACCOUNT=true
fi

export HIVE_METASTORE_URI="thrift://${NODE_IP}:${HMS_PORT}"
export MODEL_BASE_PATH="${MODEL_BASE_PATH:-/user/sqlrec/models}"

DEFAULT_JAVA_TOOL_OPTIONS="-XX:+UseCompactObjectHeaders -XX:+UseStringDeduplication"
export JAVA_TOOL_OPTIONS="${JAVA_TOOL_OPTIONS:-${DEFAULT_JAVA_TOOL_OPTIONS}}"
if [ "${DEBUG_MODE:-false}" = true ]; then
  export JAVA_TOOL_OPTIONS="-agentlib:jdwp=transport=dt_socket,server=y,suspend=n,address=*:${SQLREC_DEBUG_PORT}"
fi

export DEBUG_TRACE="${DEBUG_TRACE:-false}"
export TRACE_ENDPOINT="${TRACE_ENDPOINT-http://${NODE_IP}:${JAEGER_OTLP_GRPC_PORT}}"
export TRACE_SERVICE_NAME="${TRACE_SERVICE_NAME:-sqlrec}"

# 4. Provision PostgreSQL. The cluster can report Ready before the NodePort
# accepts connections, so test it with the same credentials used for setup.
bash "${dir}/../postgresql/deploy.sh" \
  "${POSTGRESQL_DB}" "${POSTGRESQL_PORT}" "${META_DB_USER}" "${META_DB_PASSWORD}"

attempt=1
set +x  # Keep the password out of the probe trace.
until PGPASSWORD="${META_DB_PASSWORD}" psql -X -w \
    -h "${POSTGRESQL_HOST}" -p "${POSTGRESQL_PORT}" \
    -U "${META_DB_USER}" -d "${POSTGRESQL_DB}" -c 'SELECT 1' >/dev/null; do
  if [ "${attempt}" -ge "${PSQL_MAX_ATTEMPTS}" ]; then
    echo "ERROR: PostgreSQL is not ready after ${attempt} attempts." >&2
    exit 1
  fi
  echo "PostgreSQL is not ready. Retrying in ${PSQL_RETRY_INTERVAL}s (${attempt}/${PSQL_MAX_ATTEMPTS})..." >&2
  sleep "${PSQL_RETRY_INTERVAL}"
  attempt=$((attempt + 1))
done
set -x

# 5. Initialize the schema once and deploy SQLRec using the existing client PVC.
# The PV must already contain the unpacked Linux JDK and Hadoop client, including
# etc/hadoop/{core-site.xml,hdfs-site.xml} and optionally hive-site.xml.
# For the default jfs:// filesystem, deploy/hadoop/deploy.sh also installs
# juicefs-hadoop-*.jar in ${HADOOP_HOME}/share/hadoop/common/lib/.
# See stage 2 in deploy_core.sh for the layout. This command skips uploads.
bash "${dir}/deploy_core.sh" --reuse-resources
