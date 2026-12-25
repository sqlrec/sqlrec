#!/bin/bash
set -exo pipefail
dir="$(CDPATH= cd -- "$(dirname -- "$0")" && pwd -P)"

if [ "$#" -eq 0 ]; then
  reuse_resources=false
elif [ "$#" -eq 1 ] && [ "$1" = --reuse-resources ]; then
  reuse_resources=true
else
  echo "Usage: $0 [--reuse-resources]" >&2
  exit 2
fi

# 1. Check inputs before changing the cluster. envsubst silently replaces
# missing variables with empty strings, so check the required values first.
echo "[1/5] Check deployment settings"
fail() {
  echo "ERROR: $*" >&2
  exit 1
}

for tool in kubectl envsubst psql; do
  command -v "${tool}" >/dev/null || fail "Missing command ${tool}"
done

# Point META_DB_URL (JDBC) and POSTGRESQL_* (psql) at the same database.
# Supply passwords through the deployment environment.
required=(
  NAMESPACE SQLREC_VERSION SQLREC_SERVICE_ACCOUNT DEPLOY_TIMEOUT
  SQLREC_REST_PORT SQLREC_THRIFT_PORT SQLREC_DEBUG_PORT
  RESOURCE_PVC_NAME RESOURCE_PV_NAME RESOURCE_DIR HADOOP_HOME CONTAINER_JAVA_HOME
  POSTGRESQL_HOST POSTGRESQL_PORT POSTGRESQL_DB META_DB_USER META_DB_PASSWORD META_DB_URL
  AUTH_ENABLED HIVE_METASTORE_URI MODEL_BASE_PATH
)
for name in "${required[@]}"; do
  [ -n "${!name:-}" ] || fail "Export ${name} before running this script."
done
case "${AUTH_ENABLED}" in
  true)
    : "${AUTH_USERNAME:?Set AUTH_USERNAME}"
    : "${AUTH_PASSWORD:?Set AUTH_PASSWORD}"
    ;;
  false) unset AUTH_USERNAME AUTH_PASSWORD ;;
  *) fail "AUTH_ENABLED must be true or false." ;;
esac

if ! [[ "${POSTGRESQL_PORT}" =~ ^[1-9][0-9]{0,4}$ ]] || [ "${POSTGRESQL_PORT}" -gt 65535 ]; then
  fail "POSTGRESQL_PORT must be between 1 and 65535."
fi

# 2. The Pod mounts the PV root at RESOURCE_DIR. Keep both complete, unpacked
# client directories directly under it. Example for Linux amd64:
#   amazon-corretto-8.472.08.1-linux-x64/  -> CONTAINER_JAVA_HOME (bin/java)
#   hadoop-3.4.3/                          -> HADOOP_HOME (bin/hadoop)
#     etc/hadoop/core-site.xml             required
#     etc/hadoop/hdfs-site.xml             required
#     etc/hadoop/hive-site.xml             optional
#     share/hadoop/common/ and hdfs/       keep the bundled Hadoop JARs
#     share/hadoop/common/lib/juicefs-hadoop-*.jar  only for jfs://
# The standard SQLRec image includes PostgreSQL JDBC and the Hive Metastore
# client. For HDFS, no extra JARs are needed at the PV root. The client-only
# upload skips root-level JARs and does not install filesystem plugins.
# Match the node architecture and keep both binaries executable. The upload
# path copies the XML from HADOOP_CONFIG_DIR. --reuse-resources only checks
# that the claim exists, so verify the files on the mounted volume first.
echo "[2/5] Check or populate PVC ${NAMESPACE}/${RESOURCE_PVC_NAME}"
if [ "${reuse_resources}" = true ]; then
  kubectl get pvc "${RESOURCE_PVC_NAME}" -n "${NAMESPACE}"
else
  for tool in curl tar; do
    command -v "${tool}" >/dev/null || fail "Missing command ${tool}"
  done
  : "${BASE_DIR:?Set BASE_DIR}"
  : "${CONTAINER_ARCH:?Set CONTAINER_ARCH to amd64 or arm64}"
  : "${HADOOP_CONFIG_DIR:?Set HADOOP_CONFIG_DIR}"
  [ "${STORAGE_MODE:-}" = shared ] || fail "Export STORAGE_MODE=shared for client uploads."
  [ "${RESOURCE_DIR}" = "${BASE_DIR}/data/resource" ] || fail "RESOURCE_DIR must match BASE_DIR/data/resource."
  for file in core-site.xml hdfs-site.xml; do
    [ -s "${HADOOP_CONFIG_DIR}/${file}" ] || fail "Missing or empty ${HADOOP_CONFIG_DIR}/${file}"
  done

  namespace="$(kubectl get namespace "${NAMESPACE}" --ignore-not-found -o name)"
  if [ -z "${namespace}" ]; then
    kubectl create namespace "${NAMESPACE}"
  fi
  bash "${dir}/../storage/deploy.sh"
  bash "${dir}/../hadoop/init.sh" --container-only

  # Clear stale Hive settings if the optional hive-site.xml was omitted.
  conf="${HADOOP_HOME}/etc/hadoop"
  cp "${HADOOP_CONFIG_DIR}/core-site.xml" "${HADOOP_CONFIG_DIR}/hdfs-site.xml" "${conf}/"
  if [ -s "${HADOOP_CONFIG_DIR}/hive-site.xml" ]; then
    cp "${HADOOP_CONFIG_DIR}/hive-site.xml" "${conf}/"
  else
    echo '<configuration/>' > "${conf}/hive-site.xml"
  fi
  bash "${dir}/../storage/sync.sh" --client-only
fi

# 3. Reuse the specified ServiceAccount. CREATE_SQLREC_SERVICE_ACCOUNT=true
# creates it and grants cluster-wide edit access through the sqlrec-role binding.
echo "[3/5] Check SQLRec permissions"
if [ "${CREATE_SQLREC_SERVICE_ACCOUNT:-}" = true ]; then
  kubectl create serviceaccount "${SQLREC_SERVICE_ACCOUNT}" -n "${NAMESPACE}" \
    --dry-run=client -o yaml | kubectl apply -f -
  kubectl create clusterrolebinding sqlrec-role --clusterrole=edit \
    --serviceaccount="${NAMESPACE}:${SQLREC_SERVICE_ACCOUNT}" \
    --dry-run=client -o yaml | kubectl apply -f -
else
  kubectl get serviceaccount "${SQLREC_SERVICE_ACCOUNT}" -n "${NAMESPACE}"
fi

# 4. PostgreSQL must already be ready. Create missing tables in one transaction.
# A connection or SQL error stops the deployment immediately.
echo "[4/5] Create missing tables"
PGPASSWORD="${META_DB_PASSWORD}" psql -X -w -v ON_ERROR_STOP=1 \
  -h "${POSTGRESQL_HOST}" -p "${POSTGRESQL_PORT}" \
  -U "${META_DB_USER}" -d "${POSTGRESQL_DB}" \
  --single-transaction -f "${dir}/../sql/master.sql"

# 5. Apply the Secret, Deployment and Service, then wait for ready Pods.
# The rendered YAML contains passwords. Pipe it directly to kubectl.
echo "[5/5] Deploy SQLRec and wait for readiness"
envsubst < "${dir}/sqlrec.yaml" | kubectl apply -n "${NAMESPACE}" -f -
kubectl rollout status deployment/sqlrec -n "${NAMESPACE}" --timeout="${DEPLOY_TIMEOUT}s"
