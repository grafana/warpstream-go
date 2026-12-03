#!/usr/bin/env bash
# Builds, validates and launches the workload in Antithesis.
#
#   scripts/launch.sh COMPUTE_HOURS [DESCRIPTION]
#
# Check the task's compute budget before choosing COMPUTE_HOURS.
set -euo pipefail

hours="${1:?usage: scripts/launch.sh COMPUTE_HOURS [DESCRIPTION]}"
description="${2:-wgo antithesis workload}"
here="$(cd "$(dirname "$0")/.." && pwd)"
plugin_version="0.2.4"

cd "$here/config"
docker compose build
docker compose down -v --remove-orphans >/dev/null 2>&1 || true
snouty validate . --timeout 3m
snouty launch \
  --launcher basic_test \
  --config . \
  --test-name wgo \
  --description "$description" \
  --max-compute-hours "$hours" \
  --fault-tolerance high_availability \
  --fault-exclusions '^wgo-driver$' \
  --param "attrs.plugin_version=$plugin_version" \
  --param "attrs.workload=wgo" \
  --param "attrs.sut_commit=$(git rev-parse --short HEAD)"
