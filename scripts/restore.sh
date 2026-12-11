#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
source "$repo_root/scripts/floci-env.sh"
export PATH="$PATH:${LOCALAPPDATA:-}/Microsoft/WinGet/Links"

context="kind-yad"
s3_flags=(--s3-endpoint "http://127.0.0.1:4566" --s3-bucket "yad-snapshots" --s3-region "us-east-1")
yad_server() {
  (cd "$repo_root" && go run ./cmd/yad-server "${s3_flags[@]}" "$@")
}

if [ "${1:-}" = "list" ]; then
  yad_server --list-backups
  exit 0
fi

backup_id="${1:-}"
if [ -z "$backup_id" ]; then
  echo "usage: make restore BACKUP=<id>   (make list-backups shows the IDs)" >&2
  exit 2
fi

yad_server --verify-backup "$backup_id"

pods="$(kubectl --context "$context" get pods -l app.kubernetes.io/name=yad -o name)"
disks="$(kubectl --context "$context" get pvc -o name | grep '^persistentvolumeclaim/data-yad-' || true)"
if [ -n "$pods" ] || [ -n "$disks" ]; then
  echo "refusing to restore: YAD pods or disks still exist:" >&2
  echo "$pods" "$disks" | tr ' ' '\n' | sed '/^$/d; s/^/  /' >&2
  echo "a full restore replaces the whole cluster. To throw the current cluster away first:" >&2
  echo "  kubectl --context $context scale statefulset -l app.kubernetes.io/name=yad --replicas=0" >&2
  echo "  kubectl --context $context delete pvc \$(kubectl --context $context get pvc -o name | grep data-yad-)" >&2
  exit 1
fi

yad_server --restore-from-s3 "$backup_id" --force

statefulsets="$(kubectl --context "$context" get statefulsets -l app.kubernetes.io/name=yad -o name)"
for statefulset in $statefulsets; do
  kubectl --context "$context" scale "$statefulset" --replicas=3
done
for statefulset in $statefulsets; do
  kubectl --context "$context" rollout status "$statefulset" --timeout=300s
done
echo "restored from $backup_id"
