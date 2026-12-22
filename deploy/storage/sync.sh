#!/bin/bash
set -exo pipefail
dir="$(CDPATH= cd -- "$(dirname -- "$0")" && pwd -P)"
source "${dir}/../env.sh"

case "${STORAGE_MODE}" in
  hostpath|shared) ;;
  *) echo "ERROR: unsupported STORAGE_MODE '${STORAGE_MODE}'." >&2; exit 1 ;;
esac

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
if [ "${STORAGE_MODE}" = hostpath ]; then
  echo 'Skip resource upload: hostPath mounts the local resource directory.'
  exit 0
fi

resources=("./${HADOOP_CLIENT_DIR_NAME}" "./${CONTAINER_JAVA_DIR_NAME}" "./${HIVE_CLIENT_DIR_NAME}" "./${SPARK_CLIENT_DIR_NAME}")
if [ -d "${KYUUBI_HOME}" ]; then
  resources+=("./${KYUUBI_CLIENT_DIR_NAME}")
fi
# Upload root-level JARs, excluding downloaded archives and host tools.
for jar in "${RESOURCE_DIR}"/*.jar; do
  [ -f "${jar}" ] && resources+=("./${jar##*/}")
done

require_commands kubectl envsubst tar find readlink || exit 1
if command -v sha256sum >/dev/null 2>&1; then
  hash_command=(sha256sum)
else
  require_commands shasum || exit 1
  hash_command=(shasum -a 256)
fi

temporary="$(mktemp -d "${TMPDIR:-/tmp}/sqlrec-sync.XXXXXX")"
export RESOURCE_SYNC_CONFIGMAP_NAME="sqlrec-sync-worker-$(printf '%s' "${temporary##*.}" | tr '[:upper:]' '[:lower:]')-$$"
pod_created=false
configmap_created=false
cleanup() {
  if [ "${configmap_created}" = true ]; then
    kubectl delete configmap "${RESOURCE_SYNC_CONFIGMAP_NAME}" -n "${NAMESPACE}" --ignore-not-found >/dev/null || true
  fi
  if [ "${pod_created}" = true ]; then
    kubectl delete pod "${RESOURCE_SYNC_POD_NAME}" -n "${NAMESPACE}" --ignore-not-found >/dev/null || true
  fi
  rm -rf "${temporary}"
}
trap cleanup EXIT
trap 'exit 1' HUP INT TERM

manifest="${temporary}/resources.manifest"
missing="${temporary}/resources.missing"
# Build one manifest with paths relative to the PVC root.
(
  CDPATH= cd -- "${RESOURCE_DIR}"
  find "${resources[@]}" \( -type d -o -type f -o -type l \) -print0 |
  while IFS= read -r -d '' path; do
    case "${path}" in
      *$'\n'*|*$'\t'*) echo "ERROR: resource names cannot contain tabs or newlines: ${path}" >&2; exit 1 ;;
    esac
    if [ -L "${path}" ]; then
      kind=L
      target="$(readlink "${path}")"
      case "${target}" in
        *$'\n'*) echo "ERROR: resource symlink targets cannot contain newlines: ${path}" >&2; exit 1 ;;
      esac
      digest="$(printf '%s' "${target}" | "${hash_command[@]}")"
    elif [ -d "${path}" ]; then
      kind=D
      digest=-
    else
      kind=F
      [ ! -x "${path}" ] || kind=X
      digest="$("${hash_command[@]}" < "${path}")"
    fi
    printf '%s\t%s\t%s\n' "${kind}" "${digest%% *}" "${path}"
  done
) > "${manifest}"

# Atomically reserve the helper name before creating its private ConfigMap.
# Never delete an existing helper: it may belong to an active deployment.
# Readiness also waits for WaitForFirstConsumer storage to bind.
envsubst < "${dir}/sync_pod.yaml" > "${temporary}/sync_pod.yaml"
if ! kubectl create -f "${temporary}/sync_pod.yaml" -n "${NAMESPACE}"; then
  echo "ERROR: could not create sync Pod ${RESOURCE_SYNC_POD_NAME}. If it already exists, wait for the active sync to finish; only remove it after confirming the previous sync has stopped." >&2
  exit 1
fi
pod_created=true
kubectl create configmap "${RESOURCE_SYNC_CONFIGMAP_NAME}" \
  --from-file="worker.sh=${dir}/sync_worker.sh" -n "${NAMESPACE}"
configmap_created=true
if ! kubectl wait --for=condition=Ready "pod/${RESOURCE_SYNC_POD_NAME}" \
  -n "${NAMESPACE}" --timeout="${DEPLOY_TIMEOUT}s"; then
  kubectl describe pod "${RESOURCE_SYNC_POD_NAME}" -n "${NAMESPACE}" >&2 || true
  exit 1
fi

remote_manifest="/tmp/sqlrec-resources.manifest"
remote_changed="/tmp/sqlrec-resources.changed"
kubectl exec -i "${RESOURCE_SYNC_POD_NAME}" -n "${NAMESPACE}" -- \
  sh -c 'cat > "$1"' sh "${remote_manifest}" < "${manifest}"
kubectl exec "${RESOURCE_SYNC_POD_NAME}" -n "${NAMESPACE}" -- \
  sh /scripts/worker.sh check /sync "${remote_manifest}" "${remote_changed}" > "${missing}"
if [ -s "${missing}" ]; then
  echo "Uploading $(wc -l < "${missing}" | tr -d ' ') changed resource files."
  while IFS= read -r path; do
    printf '%s\0' "${path}"
  done < "${missing}" > "${missing}.paths"
  # BSD and GNU tar both support --no-recursion. Only the paths reported by
  # the remote checker are sent, retaining executable modes and symlinks.
  COPYFILE_DISABLE=1 tar -C "${RESOURCE_DIR}" --null --no-recursion -cf - -T "${missing}.paths" | \
    kubectl exec -i "${RESOURCE_SYNC_POD_NAME}" -n "${NAMESPACE}" -- \
    sh /scripts/worker.sh install /sync "${remote_changed}"
  kubectl exec "${RESOURCE_SYNC_POD_NAME}" -n "${NAMESPACE}" -- \
    sh /scripts/worker.sh verify /sync "${remote_manifest}"
else
  echo "Skip resource upload: all files already match."
fi
echo 'Resource synchronization complete.'
