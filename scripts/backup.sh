#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
source "$repo_root/scripts/load-env.sh"

label="${LABEL:-backup}"
curl --fail-with-body --silent --show-error --max-time 180 -X POST \
  -H "X-YAD-Internal-Token: $YAD_INTERNAL_TOKEN" \
  "http://127.0.0.1:8080/admin/backup?label=$label"
echo
