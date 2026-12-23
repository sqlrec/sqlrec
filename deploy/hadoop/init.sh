#!/bin/bash
set -exo pipefail
dir="$(CDPATH= cd -- "$(dirname -- "$0")" && pwd -P)"
source "${dir}/../env.sh"

download_if_missing "${HADOOP_CLIENT_URL}" "${RESOURCE_DIR}/${HADOOP_CLIENT_ARCH_NAME}"
if [ ! -e "${HADOOP_HOME}" ]; then
  tar -xzf "${RESOURCE_DIR}/${HADOOP_CLIENT_ARCH_NAME}" -C "${RESOURCE_DIR}"
else
  # Refresh native libraries on every run, preserving existing config and JARs.
  tar -xzf "${RESOURCE_DIR}/${HADOOP_CLIENT_ARCH_NAME}" -C "${RESOURCE_DIR}" \
    "${HADOOP_CLIENT_DIR_NAME}/lib/native"
fi

if [ "${1:-}" != --container-only ] && [ "${JAVA_CLIENT_ARCH_NAME}" != "${CONTAINER_JAVA_ARCH_NAME}" ]; then
  download_if_missing "${JAVA_CLIENT_URL}" "${RESOURCE_DIR}/${JAVA_CLIENT_ARCH_NAME}"
  if [ ! -e "${JAVA_HOME}" ]; then
    tar -xzf "${RESOURCE_DIR}/${JAVA_CLIENT_ARCH_NAME}" -C "${RESOURCE_DIR}"
  fi
fi

download_if_missing "${CONTAINER_JAVA_URL}" "${RESOURCE_DIR}/${CONTAINER_JAVA_ARCH_NAME}"
if [ ! -e "${CONTAINER_JAVA_HOME}" ]; then
  tar -xzf "${RESOURCE_DIR}/${CONTAINER_JAVA_ARCH_NAME}" -C "${RESOURCE_DIR}"
fi
