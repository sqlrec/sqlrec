#!/bin/bash
set -exo pipefail
dir="$(CDPATH= cd -- "$(dirname -- "$0")" && pwd -P)"
source "${dir}/../env.sh"

bash "${dir}/../postgresql/deploy.sh" sqlrec "${SQLREC_POSTGRESQL_PORT}" "${SQLREC_POSTGRESQL_USER}" "${SQLREC_POSTGRESQL_PASSWORD}"

export POSTGRESQL_HOST="${NODE_IP}"
export POSTGRESQL_PORT="${SQLREC_POSTGRESQL_PORT}"
export POSTGRESQL_DB=sqlrec
export PGSSLMODE=disable
export META_DB_USER="${SQLREC_POSTGRESQL_USER}"
export META_DB_PASSWORD="${SQLREC_POSTGRESQL_PASSWORD}"
export HIVE_METASTORE_URI="thrift://${NODE_IP}:${HMS_PORT}"
export TRACE_ENDPOINT="${TRACE_ENDPOINT-http://${NODE_IP}:${JAEGER_OTLP_GRPC_PORT}}"

bash "${dir}/deploy_core.sh" --reuse-resources
