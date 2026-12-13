#!/usr/bin/env bash
# Check that Alloy (#235) runs and delivers to Grafana Cloud (#213).
#
# deploy.yml runs this right after starting Alloy. It fails, and prints
# Alloy's state and last log lines, when:
#   1. the alloy container is not running (for example it exited or keeps
#      restarting);
#   2. Alloy's web endpoint does not answer within ALLOY_READY_SECONDS
#      (default 300), or a component is not healthy;
#   3. Grafana Cloud refuses what Alloy sends (wrong URL, user or token), or
#      no metrics have gone out after ALLOY_CHECK_SECONDS (default 180).
#   4. (2b below) the fetcher has written fetcher_health.prom into
#      APP_DATA_PATH, but Alloy does not read it.
# Without the Grafana Cloud secrets it only does checks 1, 2 and 4.
# With ALLOY_REQUIRE_LOGS=1 (check_services.sh, after the fetcher has run a
# while) it also fails when no log line has reached Grafana Cloud.
#
# The counters come from Alloy's own /metrics page on 127.0.0.1:12345.
set -u

ADDR="http://127.0.0.1:12345"
WAIT="${ALLOY_CHECK_SECONDS:-180}"
# On a busy home-server Docker has taken about five minutes to start Alloy's
# process after recreating the container, so give it that long to answer.
READY_WAIT="${ALLOY_READY_SECONDS:-300}"

show_state() {
  echo "--- alloy container"
  docker ps -a --filter name='^alloy$' --format '{{.Names}}  {{.Status}}' || true
  docker inspect -f 'state={{.State.Status}} exit={{.State.ExitCode}} restarts={{.RestartCount}} error={{.State.Error}}' alloy 2>/dev/null || true
  echo "--- last Alloy log lines"
  docker logs --tail 60 alloy 2>&1 || true
}

fail() {
  echo "::error::Alloy: $1"
  show_state
  exit 1
}

# 1. The container runs, and keeps running.
for i in $(seq 1 15); do
  running=$(docker inspect -f '{{.State.Running}}' alloy 2>/dev/null || echo missing)
  [ "$running" = "true" ] && break
  sleep 2
done
[ "$running" = "true" ] || fail "the alloy container is not running (state: $running)"

# 2. The web endpoint answers and every component is healthy.
ready=no
ready_start=$(date +%s)
next_note=30
while :; do
  if curl -sf "$ADDR/-/ready" >/dev/null; then ready=yes; break; fi
  waited=$(( $(date +%s) - ready_start ))
  [ "$waited" -ge "$READY_WAIT" ] && break
  if [ "$waited" -ge "$next_note" ]; then
    echo "Alloy: waiting for $ADDR/-/ready (${waited}s of ${READY_WAIT}s)"
    next_note=$(( next_note + 30 ))
  fi
  sleep 2
done
[ "$ready" = "yes" ] || fail "its web endpoint $ADDR did not become ready within ${READY_WAIT}s"
echo "Alloy: ready after $(( $(date +%s) - ready_start ))s"

curl -sf "$ADDR/api/v0/web/components" > /tmp/alloy_components.json \
  || fail "could not read its component list"
python3 - <<'PY' || fail "a component is not healthy"
import json
components = json.load(open("/tmp/alloy_components.json"))
bad = [f'{c.get("localID")}: {c.get("health", {}).get("message", "")}'
       for c in components if c.get("health", {}).get("state") != "healthy"]
print(f"Alloy: {len(components)} components, unhealthy: {bad or 'none'}")
raise SystemExit(1 if bad else 0)
PY

# 2b. Alloy reads the data-fetcher's health metrics (fetcher_health.prom),
# once the fetcher has written them into APP_DATA_PATH.
if [ -n "${APP_DATA_PATH:-}" ] && [ -f "$APP_DATA_PATH/fetcher_health.prom" ]; then
  curl -sf "$ADDR/api/v0/component/prometheus.exporter.unix.host/metrics" > /tmp/alloy_host.txt \
    || fail "could not read its host exporter page"
  grep -q '^fetcher_healthy ' /tmp/alloy_host.txt \
    || fail "it does not read the data-fetcher's health from $APP_DATA_PATH/fetcher_health.prom. Check the /fetcher_app_data mount in docker-compose.yml."
  echo "Alloy reads the data-fetcher's health: $(grep '^fetcher_healthy ' /tmp/alloy_host.txt)"
fi

if [ -z "${GRAFANA_CLOUD_PROMETHEUS_URL:-}" ] || [ -z "${GRAFANA_CLOUD_LOKI_URL:-}" ] || [ -z "${GRAFANA_CLOUD_API_TOKEN:-}" ]; then
  echo "::warning::Alloy runs, but the Grafana Cloud secrets are not set, so nothing is sent (#213)."
  exit 0
fi

# 3. Grafana Cloud accepts what Alloy sends. Metrics go out after the first
# scrape (every 60 s); logs only when the fetcher writes a line.
start=$(date +%s)
while :; do
  sleep 15
  curl -sf "$ADDR/metrics" > /tmp/alloy_metrics.txt || fail "could not read its /metrics page"
  verdict=$(python3 - <<'PY'
import re
sent = failed = retried = 0.0
loki_ok = loki_bad = 0.0
loki_bad_codes = set()
for line in open("/tmp/alloy_metrics.txt"):
    if line.startswith("#"):
        continue
    m = re.match(r'(\w+)\{([^}]*)\}\s+(\S+)', line)
    if not m:
        continue
    name, labels, value = m.group(1), m.group(2), float(m.group(3))
    if "grafana_cloud" not in labels:
        continue
    if name == "prometheus_remote_storage_samples_total":
        sent += value
    elif name == "prometheus_remote_storage_samples_failed_total":
        failed += value
    elif name == "prometheus_remote_storage_samples_retried_total":
        retried += value
    elif name == "loki_write_sent_entries_total":
        loki_ok += value
    elif name == "loki_write_request_duration_seconds_count":
        # Only a 4xx or 5xx answer is a refusal. A request with no status
        # label tells us nothing (the first deploy to home-server failed
        # on one while its logs were reaching Grafana).
        code = re.search(r'status(?:_code)?="(\d+)"', labels)
        code = code.group(1) if code else ""
        if code.startswith("2"):
            loki_ok += value
        elif code[:1] in ("4", "5") and value > 0:
            loki_bad += value
            loki_bad_codes.add(code)
metrics = "bad" if failed > 0 else ("ok" if sent > retried and sent > 0 else "wait")
logs = "bad" if loki_bad > 0 and loki_ok == 0 else ("ok" if loki_ok > 0 else "none")
print(f"{metrics} {logs} sent={int(sent)} failed={int(failed)} retried={int(retried)} "
      f"log_requests_ok={int(loki_ok)} log_requests_refused={int(loki_bad)} "
      f"log_status={','.join(sorted(loki_bad_codes)) or '-'}")
PY
)
  echo "Alloy delivery: $verdict"
  metrics=${verdict%% *}; rest=${verdict#* }; logs=${rest%% *}
  [ "$metrics" = "bad" ] && fail "Grafana Cloud refused the metrics. Check GRAFANA_CLOUD_PROMETHEUS_URL (it ends in /api/prom/push), GRAFANA_CLOUD_PROMETHEUS_USER and GRAFANA_CLOUD_API_TOKEN."
  [ "$logs" = "bad" ] && fail "Grafana Cloud refused the logs. Check GRAFANA_CLOUD_LOKI_URL (it ends in /loki/api/v1/push), GRAFANA_CLOUD_LOKI_USER and GRAFANA_CLOUD_API_TOKEN."
  if [ "$metrics" = "ok" ]; then
    if [ "$logs" = "none" ] && [ "${ALLOY_REQUIRE_LOGS:-0}" = "1" ]; then
      fail "no log line has reached Grafana Cloud, though the fetcher has been running. Check that Alloy can read the data-fetcher's log through /var/run/docker.sock."
    fi
    [ "$logs" = "none" ] && echo "::notice::Alloy: metrics reach Grafana Cloud; no log line has been sent yet (the fetcher may not have logged since Alloy started)."
    echo "Alloy is running and sending to Grafana Cloud."
    exit 0
  fi
  [ $(( $(date +%s) - start )) -ge "$WAIT" ] && fail "no metrics reached Grafana Cloud in ${WAIT}s"
done
