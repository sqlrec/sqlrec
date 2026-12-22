#!/bin/bash
set -exo pipefail
dir="$(CDPATH= cd -- "$(dirname -- "$0")" && pwd -P)"
source "${dir}/../env.sh"

download_if_missing "${KYUUBI_CLIENT_URL}" "${RESOURCE_DIR}/${KYUUBI_CLIENT_ARCH_NAME}"
if [ ! -d "${KYUUBI_HOME}" ]; then
  tar -xzf "${RESOURCE_DIR}/${KYUUBI_CLIENT_ARCH_NAME}" -C "${RESOURCE_DIR}"
fi
