#!/bin/bash
set -exo pipefail
dir="$(CDPATH= cd -- "$(dirname -- "$0")" && pwd -P)"
source "${dir}/../env.sh"

helm upgrade --install prometheus prometheus-community/kube-prometheus-stack -n "${NAMESPACE}" \
  --version "${PROMETHEUS_STACK_CHART_VERSION}" \
  --set-string crds.upgradeJob.image.busybox.tag="${BUSYBOX_VERSION}" \
  --set grafana.service.type=NodePort \
  --set grafana.service.nodePort="${GRAFANA_PORT}" \
  --set prometheus.service.type=NodePort \
  --set prometheus.service.nodePort="${PROMETHEUS_PORT}"

render_config "${dir}/sqlrec-servicemonitor.yaml"
kubectl apply -f "${dir}/sqlrec-servicemonitor.yaml.tmp" -n "${NAMESPACE}"

apply_dashboard() {
  local name=$1 dashboard=$2
  kubectl create configmap "${name}" -n "${NAMESPACE}" --dry-run=client -o yaml \
    --from-file="${dashboard}-grafana.json=${dir}/${dashboard}_grafana.json" |
    kubectl label --local -f - grafana_dashboard=1 -o yaml |
    kubectl apply -n "${NAMESPACE}" -f -
}

apply_dashboard sqlrec-jvm-dashboard jvm
apply_dashboard sqlrec-dashboard sqlrec
echo "Get the Grafana admin password with kubectl -n ${NAMESPACE} get secret prometheus-grafana -o jsonpath='{.data.admin-password}' | base64 -d"
