#!/bin/bash
set -exo pipefail
dir="$(CDPATH= cd -- "$(dirname -- "$0")" && pwd -P)"
source "${dir}/env.sh"

require_commands kubectl || exit 1
validate_runtime_resources || exit 1

if [ -z "${NODE_IP}" ]; then
  echo "ERROR: NODE_IP is not set; provide a reachable worker address or check for a Ready worker node." >&2
  exit 1
fi

if [ -z "${K8S_APISERVER_ADDR}" ]; then
  echo "ERROR: K8S_APISERVER_ADDR is not set; provide it or check the current kubectl context." >&2
  exit 1
fi

kubectl create namespace "${NAMESPACE}" --dry-run=client -o yaml | kubectl apply -f -
kubectl create namespace "${NAMESPACE}-milvus" --dry-run=client -o yaml | kubectl apply -f -

mkdir -p "${CONF_DIR}"

# Storage
bash "${dir}/storage/deploy.sh"
bash "${dir}/rustfs/deploy.sh"
bash "${dir}/juicefs/deploy.sh"
# Hadoop and HDFS
bash "${dir}/hadoop/deploy.sh"
bash "${dir}/hdfs/deploy.sh"
# Compute engines, metastore and SQLRec
bash "${dir}/spark/deploy.sh"
bash "${dir}/hms/deploy.sh"
bash "${dir}/flink/deploy.sh"
bash "${dir}/sqlrec/deploy.sh"

# Additional services
bash "${dir}/kafka/deploy.sh"
bash "${dir}/redis/deploy.sh"
bash "${dir}/milvus/deploy.sh"
#bash "${dir}/mongodb/deploy_default.sh"
#bash "${dir}/kyuubi/deploy.sh"
#bash "${dir}/jupyter/deploy.sh"
#bash "${dir}/clickhouse/deploy.sh"
#bash "${dir}/growthbook/deploy.sh"
#bash "${dir}/prometheus/deploy.sh"
#bash "${dir}/jaeger/deploy.sh"

echo "deploy components done"
echo "For Minikube image caching, run: bash ${dir}/cache_images.sh save"
