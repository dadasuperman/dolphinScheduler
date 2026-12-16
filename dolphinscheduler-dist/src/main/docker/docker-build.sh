#!/bin/bash
set -euo pipefail
ROOT=$(cd "$(dirname "$(readlink -f "$0")")/../../../.." && pwd)
TAG="${2:-}"
if [[ -z "${TAG}" ]]; then
  echo "Usage: $0 <docker_hub_ignored> <tag>" >&2
  exit 1
fi
exec bash "${ROOT}/deploy/docker/build.sh" "${TAG}" --no-push
