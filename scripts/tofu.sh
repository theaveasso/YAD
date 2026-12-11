#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
source "$repo_root/scripts/floci-env.sh"
export PATH="$PATH:${LOCALAPPDATA:-}/Microsoft/WinGet/Links"
exec tofu -chdir="$repo_root/infra/main" "$@"
