#!/bin/bash
set -eo pipefail
dir="$(CDPATH= cd -- "$(dirname -- "$0")" && pwd -P)"
source "${dir}/../env.sh"

export ROCKETMQ_BROKER_VIP_PORT=$((ROCKETMQ_BROKER_PORT - 2))
render_config "${dir}/rocketmq.yaml"
kubectl delete -n "${NAMESPACE}" -f "${dir}/rocketmq.yaml.tmp" --ignore-not-found
