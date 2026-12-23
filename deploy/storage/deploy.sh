#!/bin/bash
set -exo pipefail
dir="$(CDPATH= cd -- "$(dirname -- "$0")" && pwd -P)"
source "${dir}/../env.sh"

require_commands kubectl envsubst
case "${STORAGE_MODE}" in
  hostpath) access_mode=ReadWriteOnce; storage_class="" ;;
  shared) access_mode=ReadWriteMany; storage_class="${STORAGE_CLASS}" ;;
  *) echo "ERROR: unsupported STORAGE_MODE '${STORAGE_MODE}'." >&2; exit 1 ;;
esac

# Reuse compatible claims without changing their capacity or storage class.
existing="$(kubectl get pvc "${RESOURCE_PVC_NAME}" -n "${NAMESPACE}" --ignore-not-found \
  -o jsonpath='{.spec.accessModes[*]}|{.spec.storageClassName}')"
if [ -n "${existing}" ]; then
  IFS='|' read -r modes class <<< "${existing}"
  if [ "${STORAGE_MODE}" = shared ] && [ -z "${storage_class}" ]; then
    storage_class="${class}"
  fi
  if [[ " ${modes} " != *" ${access_mode} "* || "${class}" != "${storage_class}" ]]; then
    echo "ERROR: PVC ${RESOURCE_PVC_NAME} uses '${existing}', expected '${access_mode}|${storage_class}'." >&2
    exit 1
  fi
  echo "Reusing PVC ${RESOURCE_PVC_NAME}."
  exit 0
fi

if [ "${STORAGE_MODE}" = shared ]; then
  : "${STORAGE_CLASS:?shared storage requires a StorageClass supporting ReadWriteMany}"
  kubectl get storageclass "${STORAGE_CLASS}" >/dev/null
fi
# The sync Pod is the first consumer for classes that defer volume binding.
envsubst < "${dir}/${STORAGE_MODE}_pvc.yaml" | kubectl apply -f - -n "${NAMESPACE}"
