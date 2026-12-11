#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
context="kind-yad"
export PATH="$PATH:${LOCALAPPDATA:-}/Microsoft/WinGet/Links"

find_leader() {
  for pod in yad-0 yad-1 yad-2; do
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
    leader="$(find_leader)"
    [ -n "$leader" ] || { echo "no leader right now" >&2; exit 1; }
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
    echo "usage: $0 start|stop|kill-leader" >&2
    exit 2
    ;;
esac
