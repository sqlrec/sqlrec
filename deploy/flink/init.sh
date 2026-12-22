#!/bin/bash
set -exo pipefail
dir="$(CDPATH= cd -- "$(dirname -- "$0")" && pwd -P)"
source "${dir}/../env.sh"

download_if_missing "${FLINK_HADOOP_JAR_URL}" "${RESOURCE_DIR}/${FLINK_HADOOP_JAR_NAME}"
download_if_missing "${FLINK_SQL_CONNECTOR_HIVE_JAR_URL}" "${RESOURCE_DIR}/${FLINK_SQL_CONNECTOR_HIVE_JAR_NAME}"
download_if_missing "${SQLREC_FLINK_JAR_URL}" "${RESOURCE_DIR}/${SQLREC_FLINK_JAR_NAME}"

helm repo add flink-operator-repo \
  "${FLINK_OPERATOR_HELM_REPOSITORY}" \
  --force-update
helm upgrade --install flink-kubernetes-operator \
  flink-operator-repo/flink-kubernetes-operator \
  --version "${FLINK_OPERATOR_VERSION}" \
  --set webhook.create=false \
  --namespace "${NAMESPACE}"
