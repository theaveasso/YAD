#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
context="kind-yad"
export PATH="$PATH:${LOCALAPPDATA:-}/Microsoft/WinGet/Links"

find_leader() {
  local group="$1"
  for pod in $(kubectl --context "$context" get pods -l "yad/role=data,yad/group=$group" -o jsonpath='{.items[*].metadata.name}'); do
    if kubectl --context "$context" exec "$pod" -- wget -qO- -T 1 localhost:8000/status 2>/dev/null | grep -q '"leader":true'; then
      echo "$pod"
      return
    fi
  done
}

case "${1:-}" in
  start)
    kubectl --context "$context" apply -f "$repo_root/deploy/chaos/"
    ;;
  stop)
    kubectl --context "$context" delete schedule,podchaos,networkchaos -n default -l app.kubernetes.io/part-of=yad-chaos --ignore-not-found
    ;;
  kill-leader)
    groups=($(kubectl --context "$context" get statefulsets -l yad/role=data -o jsonpath="{.items[*].metadata.labels['yad/group']}"))
    group="${2:-${groups[$((RANDOM % ${#groups[@]}))]}}"
    leader="$(find_leader "$group")"
    [ -n "$leader" ] || { echo "group $group has no leader right now" >&2; exit 1; }
    kubectl --context "$context" apply -f - <<MANIFEST
apiVersion: chaos-mesh.org/v1alpha1
kind: PodChaos
metadata:
  name: yad-leader-kill-$(date +%s)
  namespace: default
  labels:
    app.kubernetes.io/part-of: yad-chaos
spec:
  action: pod-kill
  mode: all
  gracePeriod: 0
  selector:
    pods:
      default: [$leader]
MANIFEST
    echo "killed leader $leader"
    ;;
  *)
    echo "usage: $0 start|stop|kill-leader [group]" >&2
    exit 2
    ;;
esac
