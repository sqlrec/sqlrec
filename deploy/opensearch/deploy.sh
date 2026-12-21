#!/bin/bash
set -exo pipefail
dir="$(CDPATH= cd -- "$(dirname -- "$0")" && pwd -P)"
source "${dir}/../env.sh"

# refer to https://docs.opensearch.org.cn/docs/latest/install-and-configure/install-opensearch/helm/
# refer to https://docs.opensearch.org.cn/docs/latest/install-and-configure/install-dashboards/helm/

# Deploy OpenSearch
render_config "${dir}/opensearch.yaml"
helm upgrade --install opensearch opensearch/opensearch \
  --version "${OPENSEARCH_CHART_VERSION}" \
  --namespace "${NAMESPACE}" \
  --set image.tag="${OPENSEARCH_VERSION}" \
  --set-string persistence.imageTag="${BUSYBOX_VERSION}" \
  --set-string sysctlInit.imageTag="${BUSYBOX_VERSION}" \
  --set service.nodePort="${OPENSEARCH_HTTP_PORT}" \
  -f "${dir}/opensearch.yaml.tmp" \
  --wait \
  --timeout "${DEPLOY_TIMEOUT}s"

# Deploy OpenSearch Dashboards
render_config "${dir}/opensearch-dashboards.yaml"
helm upgrade --install opensearch-dashboards opensearch/opensearch-dashboards \
  --version "${OPENSEARCH_DASHBOARDS_CHART_VERSION}" \
  --namespace "${NAMESPACE}" \
  -f "${dir}/opensearch-dashboards.yaml.tmp" \
  --wait \
  --timeout "${DEPLOY_TIMEOUT}s"
