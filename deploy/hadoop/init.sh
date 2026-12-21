#!/bin/bash
set -exo pipefail
dir="$(CDPATH= cd -- "$(dirname -- "$0")" && pwd -P)"
source "${dir}/../env.sh"

download_if_missing "${HADOOP_CLIENT_URL}" "${CLIENT_DIR}/${HADOOP_CLIENT_ARCH_NAME}"
if [ ! -e "${HADOOP_HOME}" ]; then
  tar -xzf "${CLIENT_DIR}/${HADOOP_CLIENT_ARCH_NAME}" -C "${CLIENT_DIR}"
else
  # Refresh native libraries on every run, preserving existing config and JARs.
  tar -xzf "${CLIENT_DIR}/${HADOOP_CLIENT_ARCH_NAME}" -C "${CLIENT_DIR}" \
    "${HADOOP_CLIENT_DIR_NAME}/lib/native"
fi

download_if_missing "${JAVA_CLIENT_URL}" "${CLIENT_DIR}/${JAVA_CLIENT_ARCH_NAME}"
if [ ! -e "${JAVA_HOME}" ]; then
  tar -xzf "${CLIENT_DIR}/${JAVA_CLIENT_ARCH_NAME}" -C "${CLIENT_DIR}"
fi

if [ "${CONTAINER_JAVA_ARCH_NAME}" != "${JAVA_CLIENT_ARCH_NAME}" ]; then
  download_if_missing "${CONTAINER_JAVA_URL}" "${CLIENT_DIR}/${CONTAINER_JAVA_ARCH_NAME}"
  if [ ! -e "${CONTAINER_JAVA_HOME}" ]; then
    tar -xzf "${CLIENT_DIR}/${CONTAINER_JAVA_ARCH_NAME}" -C "${CLIENT_DIR}"
  fi
fi
