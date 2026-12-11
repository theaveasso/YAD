#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
source "$repo_root/scripts/floci-env.sh"
build_context="${YAD_BUILD_CONTEXT:-$repo_root}"
floci_image="floci/floci:2.6.0"
export PATH="$PATH:${LOCALAPPDATA:-}/Microsoft/WinGet/Links"

for tool in docker kind tofu kubectl; do
  command -v "$tool" >/dev/null || { echo "missing $tool on PATH" >&2; exit 1; }
done

if [ -z "$(docker ps -q --filter name=^floci$)" ]; then
  docker rm -f floci >/dev/null 2>&1 || true
  MSYS_NO_PATHCONV=1 docker run -d --name floci --restart unless-stopped -p 127.0.0.1:4566:4566 \
    -e FLOCI_STORAGE_MODE=hybrid -e FLOCI_STORAGE_PERSISTENT_PATH=/floci-data \
    -v yad-floci-data:/floci-data "$floci_image" >/dev/null
fi
echo "waiting for Floci on localhost:4566"
for attempt in $(seq 1 60); do
  curl -s -o /dev/null "$floci_url" && break
  sleep 1
done

if kind get clusters 2>/dev/null | grep -qx yad; then
  bash "$repo_root/scripts/connect-floci.sh"
fi

echo "downloading monitoring and chaos images once (cached for every later make up)"
platform="linux/$(docker version --format '{{.Server.Arch}}')"
for image_list in "$repo_root"/infra/main/*-images.txt; do
  while read -r image; do
    image="${image%$'\r'}"
    [ -n "$image" ] || continue
    docker image inspect --platform "$platform" "$image" >/dev/null 2>&1 || docker pull -q --platform "$platform" "$image"
  done < "$image_list"
done

docker build -t yad:dev "$build_context"
image_id="$(docker image inspect yad:dev --format '{{.Id}}')"

tofu -chdir="$repo_root/infra/bootstrap" init -input=false >/dev/null
tofu -chdir="$repo_root/infra/bootstrap" apply -input=false -auto-approve

tofu -chdir="$repo_root/infra/main" init -input=false -reconfigure -backend-config=floci.s3.tfbackend >/dev/null
groups="$(tofu -chdir="$repo_root/infra/main" output -raw yad_groups 2>/dev/null || true)"
[[ "$groups" =~ ^[0-9]+$ ]] || groups=2
tofu -chdir="$repo_root/infra/main" apply -input=false -auto-approve -var "yad_image_id=$image_id" -var "yad_groups=$groups"

cat <<MESSAGE

YAD        http://localhost:8080   (curl localhost:8080/status)
Grafana    http://localhost:3000   user admin, password: GRAFANA_ADMIN_PASSWORD in .env
Prometheus http://localhost:9090
kubectl    kubectl --context kind-yad get pods
MESSAGE
