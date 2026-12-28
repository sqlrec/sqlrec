#!/bin/bash
set -eo pipefail
dir="$(CDPATH= cd -- "$(dirname -- "$0")" && pwd -P)"
source "${dir}/../env.sh"

export ROCKETMQ_BROKER_VIP_PORT=$((ROCKETMQ_BROKER_PORT - 2))
render_config "${dir}/rocketmq.yaml"
kubectl apply -n "${NAMESPACE}" -f "${dir}/rocketmq.yaml.tmp"
for component in namesrv broker; do
  kubectl rollout status "deployment/rocketmq-${component}" -n "${NAMESPACE}" --timeout="${DEPLOY_TIMEOUT}s"
done
echo "RocketMQ external NameServer: ${ROCKETMQ_EXTERNAL_HOST}:${ROCKETMQ_NAMESRV_PORT}"
