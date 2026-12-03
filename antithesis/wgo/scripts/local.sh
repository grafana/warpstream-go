#!/usr/bin/env bash
# Runs the local loop: coverage builds, setup, SECONDS of workload, then
# collects logs, SDK output and Go coverage into a fresh directory.
#
#   scripts/local.sh [SECONDS]                  # eventually off
#   DRIVER_EVENTUALLY_AFTER=60 scripts/local.sh # call the eventually after 60s
set -euo pipefail

seconds="${1:-180}"
here="$(cd "$(dirname "$0")/.." && pwd)"
out="${OUT_DIR:-$here/../.local-runs/$(date +%Y%m%d-%H%M%S)}"
mkdir -p "$out"

export COMPOSE_FILE="$here/config/docker-compose.yaml:$here/local/docker-compose.coverage.yaml"
if [[ -n "${DRIVER_EVENTUALLY_AFTER:-}" ]]; then
  export DRIVER_EVENTUALLY_DISABLED=""
fi

docker compose down -v --remove-orphans >/dev/null 2>&1 || true
docker compose build
docker compose up -d
docker compose exec -T driver /opt/antithesis/test/v1/main/first_start_workload
timeout 600 sh -c 'until docker compose exec -T driver grep -qs antithesis_setup /coverage/sdk-driver.jsonl; do sleep 2; done'
echo "setup complete; running workload for ${seconds}s (output in $out)"
sleep "$seconds"

docker compose exec -T driver curl -s localhost:8080/stats > "$out/stats.txt" || true
docker compose stop -t 30
docker compose logs --no-color > "$out/compose.log"
for svc in driver agent1 agent2 agent3 agent4; do
  docker compose cp "driver:/coverage/sdk-$svc.jsonl" "$out/sdk-$svc.jsonl" 2>/dev/null || true
done
docker compose cp driver:/coverage/driver "$out/gocover" >/dev/null 2>&1 || true
docker compose ps -a > "$out/ps.txt"
docker compose down -v --remove-orphans >/dev/null 2>&1 || true
cat "$out/stats.txt" || true

echo "assertions that would fail in a run:"
jq -rs '[.[].antithesis_assert // empty] | group_by(.message)[]
  | select(if .[0].assert_type == "sometimes" then any(.hit and .condition) | not
           else any(.hit and (.condition | not)) or (.[0].must_hit and (any(.hit) | not)) end)
  | "\(.[0].display_type)\t\(.[0].message)"' "$out"/sdk-*.jsonl | sort | tee "$out/unmet.txt"
echo "output: $out"
