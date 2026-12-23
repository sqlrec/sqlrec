#!/bin/bash
set -exo pipefail
dir="$(CDPATH= cd -- "$(dirname -- "$0")" && pwd -P)"
source "${dir}/../env.sh"

case "${STORAGE_MODE}" in
  hostpath|shared) ;;
  *) echo "ERROR: unsupported STORAGE_MODE '${STORAGE_MODE}'." >&2; exit 1 ;;
esac

resources=("${HADOOP_HOME}" "${CONTAINER_JAVA_HOME}")
case "${1:-}" in
  --client-only)
    for binary in "${HADOOP_HOME}/bin/hadoop" "${CONTAINER_JAVA_HOME}/bin/java"; do
      if [ ! -s "${binary}" ] || [ ! -f "${binary}" ] || [ ! -x "${binary}" ]; then
        echo "ERROR: missing or unusable client ${binary}" >&2
        exit 1
      fi
    done
    ;;
  "")
    if [ "${STORAGE_MODE}" = shared ]; then
      validate_runtime_resources
    fi
    for config in "${CONF_DIR}"/*; do
      [ -f "${config}" ] || continue
      for destination in "${HADOOP_HOME}/etc/hadoop" "${HIVE_HOME}/conf" "${SPARK_HOME}/conf"; do
        [ -d "${destination}" ] || continue
        cp "${config}" "${destination}/"
      done
    done
    resources+=("${HIVE_HOME}" "${SPARK_HOME}" "${RESOURCE_DIR}"/*.jar)
    if [ -d "${KYUUBI_HOME}" ]; then
      resources+=("${KYUUBI_HOME}")
    fi
    ;;
  *) echo "Usage: $0 [--client-only]" >&2; exit 2 ;;
esac
if [ "${STORAGE_MODE}" = hostpath ]; then
  echo 'Skip resource upload: hostPath mounts the local resource directory.'
  exit 0
fi

require_commands kubectl envsubst
# Register cleanup only after creating our own Pod, never for another active upload.
envsubst < "${dir}/sync_pod.yaml" | kubectl create -f - -n "${NAMESPACE}"
trap 'kubectl delete pod "${RESOURCE_SYNC_POD_NAME}" -n "${NAMESPACE}" --ignore-not-found' EXIT
trap 'exit 1' HUP INT TERM
kubectl wait --for=condition=Ready "pod/${RESOURCE_SYNC_POD_NAME}" -n "${NAMESPACE}" --timeout="${DEPLOY_TIMEOUT}s"

for resource in "${resources[@]}"; do
  kubectl cp "${resource}" "${RESOURCE_SYNC_POD_NAME}:/sync/" -n "${NAMESPACE}"
done
