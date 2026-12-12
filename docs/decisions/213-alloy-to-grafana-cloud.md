# 213: Alloy sends to Grafana Cloud, labelled apart from other pipelines

**Decision (Sefi, 2026-12-12):** connect Alloy (#235) to Grafana Cloud on develop first, so the staging machine's fetcher log and machine status can be seen there, and production gets the same once develop is merged to main.

- **What is sent:** the same as #235 collects: about 70 to 150 metric series (host memory, swap, OOM kills, disk, load; per-container memory, CPU and start time) and the data-fetcher's log without DEBUG lines.
- **Kept apart:** Grafana Cloud already receives another production pipeline. Every series and log line from this one carries `pipeline="daily-publish"`, `env` (`staging` on a push to develop, `production` on a release) and `host` (the runner's name). Filter on `pipeline` and `env` in queries and alerts.
- **Settings:** five repository secrets, read by `deploy.yml` and passed to Alloy through the environment: `GRAFANA_CLOUD_PROMETHEUS_URL`, `GRAFANA_CLOUD_PROMETHEUS_USER`, `GRAFANA_CLOUD_LOKI_URL`, `GRAFANA_CLOUD_LOKI_USER`, and `GRAFANA_CLOUD_API_TOKEN` (one access-policy token with `metrics:write` and `logs:write`). Without them the deploy prints a warning and Alloy still collects on the machine.
- **Free tier (checked on grafana.com/pricing, 2026-12-12):** 10k active series and 50 GB of logs a month, 14 days' retention. This pipeline adds about 1% of the series. The fetcher logs INFO lines whatever `LOG_LEVEL` says (that variable only names the logger), and one scrape iteration logged about 5 MB, so about 1 to 2 GB of logs a month.
- **Checked by:** the system test points both writers at a closed local port and checks every Alloy component is healthy.

- **Dashboard:** `observability/grafana/daily-publish-dashboard.json`. In Grafana: Dashboards, New, Import, upload the file, and pick the stack's Prometheus and Loki data sources. It opens on `env=staging`; switch the Env box to `production` after the cut-over. It shows whether the machine is reporting, publish and scrape results and errors from the log, the fetcher's log with a search box, and memory, disk, load, CPU and restarts.

**Not in this change:** the alerts (#222: machine silent, no scrape for 6 h, no publish for 26 h) and confirming each Kaggle publish (#220).
