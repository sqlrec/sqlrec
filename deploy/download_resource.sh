#!/bin/bash
set -exo pipefail
dir="$(CDPATH= cd -- "$(dirname -- "$0")" && pwd -P)"
source "${dir}/env.sh"

prepare_resource_directories

kubectl create namespace "${NAMESPACE}" --dry-run=client -o yaml | kubectl apply -f -

bash "${dir}/postgresql/init.sh"  # CloudNativePG operator
bash "${dir}/rustfs/init.sh"  # Helm repository
# Download and unpack clients
bash "${dir}/juicefs/init.sh"
bash "${dir}/hadoop/init.sh"
bash "${dir}/spark/init.sh"
bash "${dir}/kyuubi/init.sh"
bash "${dir}/kafka/init.sh"  # Strimzi operator
bash "${dir}/hms/init.sh"  # Hive client and JARs
bash "${dir}/redis/init.sh"  # Valkey Helm repository for JuiceFS and Redis
bash "${dir}/flink/init.sh"  # Flink JARs and Kubernetes operator
# Helm repositories
bash "${dir}/milvus/init.sh"
bash "${dir}/jupyter/init.sh"
bash "${dir}/prometheus/init.sh"
bash "${dir}/opensearch/init.sh"

echo 'download resource done'
