#!/bin/bash
set -exo pipefail
dir="$(CDPATH= cd -- "$(dirname -- "$0")" && pwd -P)"
source "${dir}/../env.sh"

helm upgrade --install valkey valkey/valkey \
  --version "${VALKEY_CHART_VERSION}" \
  --namespace "${NAMESPACE}" \
  --set image.tag="${VALKEY_VERSION}" \
  --set service.type=NodePort \
  --set service.nodePort="${REDIS_PORT}" \
  --set dataStorage.enabled=true \
  --set dataStorage.requestedSize=128Gi \
  --wait \
  --timeout "${DEPLOY_TIMEOUT}s"
