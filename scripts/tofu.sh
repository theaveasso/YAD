#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
source "$repo_root/scripts/floci-env.sh"
export PATH="$PATH:${LOCALAPPDATA:-}/Microsoft/WinGet/Links"
if [ -z "${TF_VAR_yad_groups:-}" ]; then
  current_groups="$(tofu -chdir="$repo_root/infra/main" output -raw yad_groups 2>/dev/null || true)"
  if [[ "$current_groups" =~ ^[0-9]+$ ]]; then
    export TF_VAR_yad_groups="$current_groups"
  fi
fi
exec tofu -chdir="$repo_root/infra/main" "$@"
