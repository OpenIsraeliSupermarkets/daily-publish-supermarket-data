# 235: Alloy runs next to the fetcher, not connected to Grafana yet

**Decision (Sefi, 2026-12-06):** add Alloy to the stack now; connect it to Grafana after the persist-mode migration (#213 part 2, alerts in #222).

- **What it collects:** host memory, swap, OOM kills, disk and load; per-container memory, memory limit, CPU and start time (restarts); the data-fetcher's log lines without DEBUG.
- **What it sends:** nothing. Every `forward_to` list is empty, and there is no Grafana URL or token in the repo.
- **How to look at it:** on the machine, http://127.0.0.1:12345 (bound to localhost only). The "live debugging" view shows the data passing each step.
- **Where it runs:** `docker-compose.yml` service `alloy`, profile `monitoring`, so a plain `docker compose up` does not start it. `deploy.yml` starts it after the API, on production and staging. On the staging Mac the host mounts may not work, so there a failure does not fail the deploy.
- **Cost:** capped at 512M (`GOMEMLIMIT=400MiB`); 192M made it start very slowly on home-server (2026-12-13).
- **Checked by:** the system test (config parses, Alloy starts, every component healthy).

**To connect later:** add a `prometheus.remote_write` and a `loki.write` with the Grafana Cloud settings from the environment, and point the two `forward_to` lists at them.

**Update (2026-12-12):** connected in #213; see `213-alloy-to-grafana-cloud.md`.
