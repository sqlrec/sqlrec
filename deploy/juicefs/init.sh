#!/bin/bash
set -exo pipefail
dir="$(CDPATH= cd -- "$(dirname -- "$0")" && pwd -P)"
source "${dir}/../env.sh"

download_if_missing "${JUICEFS_URL}" "${RESOURCE_DIR}/${JUICEFS_ARCH_NAME}"

# The CLI has an unversioned filename; replace it from the selected archive
# on every init so changing JFS_LATEST_TAG also upgrades an existing client.
tar -xzf "${RESOURCE_DIR}/${JUICEFS_ARCH_NAME}" -C "${RESOURCE_DIR}"

if [ -x "${RESOURCE_DIR}/juicefs" ]; then
  "${RESOURCE_DIR}/juicefs" version
else
  echo "ERROR: downloaded JuiceFS CLI is not executable: ${RESOURCE_DIR}/juicefs" >&2
  exit 1
fi

download_if_missing "${JUICEFS_HADOOP_JAR_URL}" "${RESOURCE_DIR}/${JUICEFS_HADOOP_JAR_NAME}"
