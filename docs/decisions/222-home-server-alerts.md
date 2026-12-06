# 222: alert when home-server's fetcher stops scraping or publishing

**Decision (Sefi, 2026-12-04):** the daily job on home-server is a separate production that only publishes to Kaggle while supermarket-pipeline is being built, so its alerts and dashboard live in this repo, not in supermarket-pipeline (which had them as #154 / PR #155, now closed).

- **As code:** `observability/grafana/monitoring.py` holds six critical rules and a dashboard; `scripts/apply_grafana.py` (stdlib only) pushes them. Each rule names its source: the stack's Prometheus or its Loki data source.
  - **home-server silent:** no `up{host="home-server"}` for 10 min.
  - **No successful scrape** for 6 h; **no successful publish** for 26 h. Both are log (LogQL) queries that count the fetcher's own `Done the operation=scraping` / `=publishing` lines in Loki (#213). No line in the window is no data, and that fires. Sefi (2026-12-06): no fetcher code for monitoring, so the fetcher writes no metrics or health files; `scripts/tests/test_apply_grafana.py` fails if those log lines change in `publishers/dag_publisher.py`.
  - **data-fetcher not running** for 5 min: cAdvisor stops reporting the container (added 2026-12-06, Sefi).
  - **data-fetcher keeps restarting**: more than 2 restarts in an hour (`changes(container_start_time_seconds[1h])`). Docker restarts the fetcher when it exits, including the #192 stall exit, so a stuck or crashing fetcher shows up here. This replaced an "unhealthy" rule that read a health file.
  - **data-fetcher near memory limit**: over 85% of the container limit for 15 min. Sefi (2026-12-06): watch memory first, and add a fresh process per iteration (#212, closed) only if this fires.
  - Dashboard: operations done and failed per hour (from the log), memory and CPU by container, fetcher memory as % of its limit, fetcher restarts, and disk.
- **Our own Grafana folder, rule group and dashboard** ("home-server data-fetcher"), so this apply and supermarket-pipeline's never overwrite each other.
- **The contact point and the notification policy are not ours.** They are shared by the whole stack and owned by supermarket-pipeline, whose root policy sends every alert to the Discord alerts channel. This repo never writes them.
- **Workflow** `grafana_apply.yml`: a dry run on each PR that changes it; the real apply on push to `main` or by hand. Needs the repository secrets `GRAFANA_URL` and `GRAFANA_API_TOKEN`.
- **Deploy order:** Alloy on home-server first (#213), then this. Before Alloy runs, the rules see no data and the silent, not-running, no-scrape and no-publish rules fire.

**Not included:** an outside check on `/service_health` — home-server's API isn't public.

**Until:** permanent.
