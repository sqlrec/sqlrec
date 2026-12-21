#!/bin/bash
set -exo pipefail
dir="$(CDPATH= cd -- "$(dirname -- "$0")" && pwd -P)"
source "${dir}/../env.sh"

download_if_missing "${POSTGRESQL_CONNECTOR_JAR_URL}" "${LIB_DIR}/${POSTGRESQL_CONNECTOR_JAR_NAME}"
download_if_missing "${HIVE_CLIENT_URL}" "${CLIENT_DIR}/${HIVE_CLIENT_ARCH_NAME}"
if [ ! -e "${HIVE_HOME}" ]; then
  tar -xzf "${CLIENT_DIR}/${HIVE_CLIENT_ARCH_NAME}" -C "${CLIENT_DIR}"
fi

download_if_missing "${HIVE_COMMONS_COLLECTIONS_JAR_URL}" "${LIB_DIR}/${HIVE_COMMONS_COLLECTIONS_JAR_NAME}"
# Keep Hive's legacy dependency in its own classpath rather than depending on
# the Hadoop distribution to provide it. The client PVC also carries this JAR.
cp "${LIB_DIR}/${HIVE_COMMONS_COLLECTIONS_JAR_NAME}" "${HIVE_HOME}/lib/"
