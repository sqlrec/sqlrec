#!/bin/bash
set -exo pipefail
dir="$(CDPATH= cd -- "$(dirname -- "$0")" && pwd -P)"
source "${dir}/../env.sh"

export GROWTHBOOK_NAME=growthbook
export GROWTHBOOK_MONGODB_NAME="${GROWTHBOOK_NAME}-mongodb"

bash "${dir}/../mongodb/uninstall.sh" "${GROWTHBOOK_MONGODB_NAME}"

render_config "${dir}/growthbook.yaml"
kubectl delete -f "${dir}/growthbook.yaml.tmp" -n "${NAMESPACE}" --ignore-not-found
