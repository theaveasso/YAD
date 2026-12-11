#!/usr/bin/env bash
set -euo pipefail

if ! output="$(docker network connect kind floci 2>&1)"; then
  case "$output" in
    *"already exists"*) ;;
    *) echo "connecting Floci to the kind network failed: $output" >&2; exit 1 ;;
  esac
fi
echo "Floci is on the kind network"
