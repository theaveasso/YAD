#!/usr/bin/env bash
set -euo pipefail

"$(dirname "${BASH_SOURCE[0]}")/tofu.sh" output -raw grafana_password
echo
