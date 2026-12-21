#!/bin/bash
set -exo pipefail
dir="$(CDPATH= cd -- "$(dirname -- "$0")" && pwd -P)"
source "${dir}/../env.sh"

if [ -z "${1:-}" ]; then
  echo "Usage: $0 <postgresql_db>" >&2
  exit 1
fi

name="${1}-postgresql"
kubectl delete "secret/${name}" "clusters.postgresql.cnpg.io/${name}" -n "${NAMESPACE}" --ignore-not-found
