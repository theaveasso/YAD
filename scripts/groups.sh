#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
source "$repo_root/scripts/floci-env.sh"
export PATH="$PATH:${LOCALAPPDATA:-}/Microsoft/WinGet/Links"
main="$repo_root/infra/main"

if [ ! -f "$main/.terraform/terraform.tfstate" ]; then
  tofu -chdir="$main" init -input=false -reconfigure -backend-config=floci.s3.tfbackend >/dev/null
fi
groups="$(tofu -chdir="$main" output -raw yad_groups)"
image_id="$(tofu -chdir="$main" output -raw yad_image_id)"

case "${1:-}" in
  add)
    next=$((groups + 1))
    echo "adding replica group $next (pods yad-g$next-0..2); its leader joins the controller and shards move to it"
    tofu -chdir="$main" apply -input=false -auto-approve -var "yad_image_id=$image_id" -var "yad_groups=$next"
    ;;
  count)
    echo "$groups"
    ;;
  *)
    echo "usage: $0 add|count" >&2
    exit 2
    ;;
esac
