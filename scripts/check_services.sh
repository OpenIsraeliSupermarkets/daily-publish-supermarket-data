#!/usr/bin/env bash
# After a deploy, wait SETTLE_SECONDS (default 300) and check that everything
# deployed is still up and working, not only that it started.
#
# deploy.yml runs this as its last job, on the machine it deployed to. It
# fails, and prints each container's state and last log lines, when after the
# wait:
#   1. a container is not running, was restarted or recreated during the
#      wait, or was killed for memory: data-fetcher and alloy everywhere, and
#      raw-data-api and raw-data-mongodb on production;
#   2. data-fetcher or raw-data-api does not report healthy;
#   3. the fetcher's health monitor says it is not making progress;
#   4. Alloy no longer delivers to Grafana Cloud, or no log line has reached
#      it (check_alloy.sh with ALLOY_REQUIRE_LOGS=1).
# ERROR lines in the fetcher's log during the wait are listed as warnings;
# they don't fail the deploy, since a single chain can fail in a healthy run.
set -u

SETTLE="${SETTLE_SECONDS:-300}"
STAGING="${STAGING:-false}"
APP_DATA_PATH="${APP_DATA_PATH:-}"

containers="data-fetcher alloy"
[ "$STAGING" = "true" ] || containers="$containers raw-data-api raw-data-mongodb"
healthchecked="data-fetcher"
[ "$STAGING" = "true" ] || healthchecked="$healthchecked raw-data-api"

state_line() {
  docker inspect -f '{{.State.Status}} health={{if .State.Health}}{{.State.Health.Status}}{{else}}-{{end}} restarts={{.RestartCount}} oom={{.State.OOMKilled}} exit={{.State.ExitCode}} started={{.State.StartedAt}}' "$1" 2>/dev/null || echo "missing"
}

show_all() {
  echo "--- containers"
  docker ps -a --format '{{.Names}}  {{.Image}}  {{.Status}}' || true
  for c in $containers; do
    echo "--- $c: $(state_line "$c")"
    docker logs --tail 40 "$c" 2>&1 || true
  done
}

problems=()

# Where each container stands when the wait starts.
declare -A started restarts
for c in $containers; do
  started[$c]=$(docker inspect -f '{{.State.StartedAt}}' "$c" 2>/dev/null || echo missing)
  restarts[$c]=$(docker inspect -f '{{.RestartCount}}' "$c" 2>/dev/null || echo missing)
  echo "$c: $(state_line "$c")"
done
since=$(date -u +%Y-%m-%dT%H:%M:%SZ)

# The wait, with a line a minute so the log shows how it went.
echo "Waiting ${SETTLE}s for the services to settle"
waited=0
while [ "$waited" -lt "$SETTLE" ]; do
  step=$(( SETTLE - waited < 60 ? SETTLE - waited : 60 ))
  sleep "$step"; waited=$(( waited + step ))
  line="after ${waited}s:"
  for c in $containers; do
    line="$line $c=$(docker inspect -f '{{.State.Status}}{{if .State.Health}}/{{.State.Health.Status}}{{end}}' "$c" 2>/dev/null || echo missing)"
  done
  echo "$line"
done

# 1. Running, not restarted or recreated, not killed for memory.
for c in $containers; do
  s=$(state_line "$c")
  echo "$c: $s"
  if [ "$s" = "missing" ]; then problems+=("$c does not exist"); continue; fi
  [ "$(docker inspect -f '{{.State.Running}}' "$c")" = "true" ] || problems+=("$c is not running")
  [ "$(docker inspect -f '{{.State.OOMKilled}}' "$c")" = "true" ] && problems+=("$c was killed for using too much memory")
  now_started=$(docker inspect -f '{{.State.StartedAt}}' "$c")
  now_restarts=$(docker inspect -f '{{.RestartCount}}' "$c")
  if [ "$now_started" != "${started[$c]}" ] || [ "$now_restarts" != "${restarts[$c]}" ]; then
    problems+=("$c restarted during the wait (restarts ${restarts[$c]} -> $now_restarts)")
  fi
done

# 2. Healthy, by Docker's health check.
for c in $healthchecked; do
  h=$(docker inspect -f '{{if .State.Health}}{{.State.Health.Status}}{{else}}none{{end}}' "$c" 2>/dev/null || echo missing)
  [ "$h" = "healthy" ] || problems+=("$c is $h, not healthy")
done

# 3. The fetcher's own view: its health monitor and the operation it is on.
if [ -n "$APP_DATA_PATH" ] && [ -f "$APP_DATA_PATH/health_status.json" ]; then
  python3 - "$APP_DATA_PATH" <<'PY' || problems+=("the fetcher's health monitor reports it unhealthy")
import json, os, sys
from datetime import datetime
path = sys.argv[1]
status = json.load(open(os.path.join(path, "health_status.json")))
try:
    beat = json.load(open(os.path.join(path, "heartbeat.json")))
except Exception:
    beat = {}
age = (datetime.now().astimezone() - datetime.fromisoformat(status["checked_at"])).total_seconds()
print(f"Fetcher health: healthy={status.get('healthy')} idle={status.get('idle_seconds')}s "
      f"checked {age:.0f}s ago, now on: {beat.get('current_operation')}")
print(f"  {status.get('message', '')}")
for op, info in (beat.get("operations") or {}).items():
    print(f"  {op}: {info.get('status')} (started {info.get('started_at')})")
raise SystemExit(0 if status.get("healthy") and age < 300 else 1)
PY
else
  echo "::warning::No health_status.json under APP_DATA_PATH; skipped the fetcher's own health report."
fi

# Errors in the fetcher's log during the wait: shown, not failed on.
errors=$(docker logs --since "$since" data-fetcher 2>&1 | grep -E ' (ERROR|CRITICAL) |Traceback' || true)
if [ -n "$errors" ]; then
  echo "::warning::data-fetcher logged $(echo "$errors" | wc -l) ERROR/CRITICAL lines during the wait (first 20 below)."
  echo "$errors" | head -20
else
  echo "data-fetcher logged no ERROR lines during the wait."
fi

# 4. Alloy still delivers, and the fetcher's log reaches Grafana Cloud.
if ! ALLOY_REQUIRE_LOGS=1 ALLOY_CHECK_SECONDS=60 "$(dirname "$0")/check_alloy.sh"; then
  problems+=("Alloy does not deliver to Grafana Cloud (see above)")
fi

if [ ${#problems[@]} -gt 0 ]; then
  for p in "${problems[@]}"; do echo "::error::$p"; done
  show_all
  exit 1
fi
echo "After ${SETTLE}s everything is up: $containers."
