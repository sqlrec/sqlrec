#!/bin/bash
set -eo pipefail
dir="$(CDPATH= cd -- "$(dirname -- "$0")" && pwd -P)"
source "${dir}/../env.sh"

if [ "$#" -lt 1 ] || [ "$#" -gt 2 ] || [ -z "$1" ]; then
  echo "Usage: $0 TOPIC [NORMAL|DELAY]" >&2
  exit 2
fi
topic_type="${2:-NORMAL}"
case "$topic_type" in
  NORMAL|DELAY) ;;
  *) echo "Topic type must be NORMAL or DELAY" >&2; exit 2 ;;
esac

kubectl exec -n "${NAMESPACE}" deployment/rocketmq-namesrv -- sh -ec '
  result=$(sh mqadmin updateTopic -n rocketmq-namesrv:9876 -c DefaultCluster -t "$1" -a "+message.type=$2" 2>&1)
  printf "%s\n" "$result"
  printf "%s\n" "$result" | grep -Fq "create topic to "
' sh "$1" "$topic_type"
