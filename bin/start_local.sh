#!/bin/bash
set -eo pipefail

PROJECT_DIR="$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd -P)"

if [ "${1:-}" = "-h" ] || [ "${1:-}" = "--help" ]; then
    cat <<'EOF'
Usage: bash bin/start_local.sh [Main arguments...]

Start com.sqlrec.frontend.Main using the local shaded frontend JAR.
Build first: mvn package -pl sqlrec-frontend -am -DskipTests

Set SQL_SCHEMA_DIR to load SQL files locally. With remote metadata, set
META_DB_URL and HIVE_METASTORE_URI or use defaults from DEFAULT_TEST_IP,
NODE_IP, or Minikube, in that order. SQLREC_ENV_CONF can name an environment file.
Use JAVA_HOME to select JDK 21+ and JDK_JAVA_OPTIONS for JVM options.
REST/UI and Thrift use their application defaults (30001 and 30000).
Override SQLREC_REST_PORT or SQLREC_THRIFT_PORT as needed.
Logs default to sqlrec-frontend/target/logs. Press Ctrl+C to stop.
EOF
    exit 0
fi

if [ -n "${SQLREC_ENV_CONF}" ]; then
    source "${SQLREC_ENV_CONF}"
fi

JARS=("${PROJECT_DIR}"/sqlrec-frontend/target/sqlrec-frontend-*.jar)
if [ ! -f "${JARS[0]}" ]; then
    echo "ERROR: No frontend JAR found. Run 'mvn package -pl sqlrec-frontend -am -DskipTests' first." >&2
    exit 1
fi
if [ "${#JARS[@]}" -ne 1 ]; then
    echo "ERROR: Multiple frontend JARs found. Run 'mvn clean package -pl sqlrec-frontend -am -DskipTests' first." >&2
    exit 1
fi

# Discover an address only when remote metadata needs a default endpoint.
DEFAULT_TEST_IP="${DEFAULT_TEST_IP:-${NODE_IP}}"
if [ -z "${SQL_SCHEMA_DIR}" ] && [ -z "${DEFAULT_TEST_IP}" ] \
    && { [ -z "${META_DB_URL+x}" ] || [ -z "${HIVE_METASTORE_URI+x}" ]; }; then
    if ! command -v minikube >/dev/null 2>&1 \
        || ! DEFAULT_TEST_IP="$(minikube -p minikube ip)" || [ -z "${DEFAULT_TEST_IP}" ]; then
        echo "ERROR: set META_DB_URL and HIVE_METASTORE_URI, set DEFAULT_TEST_IP or NODE_IP, or start Minikube." >&2
        exit 1
    fi
fi
if [ -n "${DEFAULT_TEST_IP}" ]; then
    export DEFAULT_TEST_IP
    export META_DB_URL="${META_DB_URL-jdbc:postgresql://${DEFAULT_TEST_IP}:${SQLREC_POSTGRESQL_PORT:-30005}/sqlrec?sslmode=disable}"
    export HIVE_METASTORE_URI="${HIVE_METASTORE_URI-thrift://${DEFAULT_TEST_IP}:${HMS_PORT:-30008}}"
    export FLINK_SQL_GATEWAY_ADDRESS="${FLINK_SQL_GATEWAY_ADDRESS-${DEFAULT_TEST_IP}}"
    export TRACE_ENDPOINT="${TRACE_ENDPOINT-http://${DEFAULT_TEST_IP}:${JAEGER_OTLP_GRPC_PORT:-30038}}"
fi
export META_DB_USER="${META_DB_USER-${SQLREC_POSTGRESQL_USER:-sqlrec}}"
export META_DB_PASSWORD="${META_DB_PASSWORD-${SQLREC_POSTGRESQL_PASSWORD:-abc123456}}"
export HADOOP_CONF_DIR="${HADOOP_CONF_DIR:-${BASE_DIR:-${PROJECT_DIR}/deploy}/data/resource/hadoop-${HADOOP_VERSION:-3.4.3}/etc/hadoop}"
export LOG_DIR="${LOG_DIR:-${PROJECT_DIR}/sqlrec-frontend/target/logs}"

# Use the shaded JAR explicitly so original-*.jar is excluded from the classpath.
CLASSPATH="${JARS[0]}:${HADOOP_CONF_DIR}${CLASSPATH:+:${CLASSPATH}}"
if [ -n "${HADOOP_HOME}" ]; then
    export PATH="${PATH}:${HADOOP_HOME}/bin"
    CLASSPATH="${CLASSPATH}:$("${HADOOP_HOME}/bin/hadoop" classpath)"
fi

mkdir -p "${LOG_DIR}"
cd "${PROJECT_DIR}"
exec "${JAVA_HOME:+${JAVA_HOME}/bin/}java" -cp "${CLASSPATH}" com.sqlrec.frontend.Main "$@"
