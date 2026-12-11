#!/usr/bin/env bash
set -uo pipefail

cluster_name="$1"
image_list="$2"
platform="linux/$(docker version --format '{{.Server.Arch}}')"
archive_dir="$(mktemp -d)"
trap 'rm -rf "$archive_dir"' EXIT

while read -r image; do
  image="${image%$'\r'}"
  [ -n "$image" ] || continue
  archive="$archive_dir/image.tar"
  if docker save --platform "$platform" -o "$archive" "$image" 2>/dev/null \
    && kind load image-archive "$archive" --name "$cluster_name" >/dev/null 2>&1; then
    echo "preloaded $image"
  else
    echo "could not preload $image; the cluster will download it"
  fi
  rm -f "$archive"
done < "$image_list"
