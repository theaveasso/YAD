#!/usr/bin/env bash
set -uo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
source "$repo_root/scripts/floci-env.sh"
export PATH="$PATH:${LOCALAPPDATA:-}/Microsoft/WinGet/Links"

if [ -n "$(docker ps -q --filter name=^floci$)" ]; then
  tofu -chdir="$repo_root/infra/main" destroy -input=false -auto-approve -var "yad_image_id=down" -var "yad_groups=1" \
    || kind delete cluster --name yad
else
  kind delete cluster --name yad
fi

kind delete cluster --name yad >/dev/null 2>&1 || true
docker rm -f floci >/dev/null 2>&1 || true
docker volume rm yad-floci-data >/dev/null 2>&1 || true
rm -f "$repo_root"/infra/bootstrap/terraform.tfstate "$repo_root"/infra/bootstrap/terraform.tfstate.backup
echo "cluster, Floci and its data removed"
