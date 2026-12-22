#!/bin/bash
set -exo pipefail
dir="$(CDPATH= cd -- "$(dirname -- "$0")" && pwd -P)"
source "${dir}/../env.sh"

download_if_missing "${SPARK_CLIENT_URL}" "${RESOURCE_DIR}/${SPARK_CLIENT_ARCH_NAME}"
if [ ! -e "${SPARK_HOME}" ]; then
  tar -xzf "${RESOURCE_DIR}/${SPARK_CLIENT_ARCH_NAME}" -C "${RESOURCE_DIR}"
fi
