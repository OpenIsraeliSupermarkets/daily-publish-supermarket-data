# 222: alert when home-server's fetcher stops scraping or publishing

**Decision (Sefi, 2026-12-04):** the daily job on home-server is a separate production that only publishes to Kaggle while supermarket-pipeline is being built, so its alerts and dashboard live in this repo, not in supermarket-pipeline (which had them as #154 / PR #155, now closed).

- **As code:** `observability/grafana/monitoring.py` holds six critical rules and a dashboard; `scripts/apply_grafana.py` (stdlib only) pushes them.
  - **home-server silent:** no `up{host="home-server"}` for 10 min.
  - **No successful scrape** for 6 h; **no successful publish** for 26 h. Both read `fetcher_operation_last_success_timestamp_seconds` (#213), and a metric never written counts as "never", so they fire.
  - **data-fetcher not running** for 5 min: cAdvisor stops reporting the container (added 2026-12-06, Sefi).
  - **data-fetcher unhealthy** for 15 min: `fetcher_healthy` (the #192 health check, written each minute, #213) is 0, or not written for 10 min. It also fails after a failed operation, like the Docker healthcheck.
  - **data-fetcher near memory limit**: over 85% of the container limit for 15 min. Sefi (2026-12-06): watch memory first, and add a fresh process per iteration (#212, closed) only if this fires.
  - Dashboard: CPU by container, fetcher memory as % of its limit, and fetcher health, next to the earlier panels.
- **Our own Grafana folder, rule group and dashboard** ("home-server data-fetcher"), so this apply and supermarket-pipeline's never overwrite each other.
- **The contact point and the notification policy are not ours.** They are shared by the whole stack and owned by supermarket-pipeline, whose root policy sends every alert to the Discord alerts channel. This repo never writes them.
- **Workflow** `grafana_apply.yml`: a dry run on each PR that changes it; the real apply on push to `main` or by hand. Needs the repository secrets `GRAFANA_URL` and `GRAFANA_API_TOKEN`.
- **Deploy order:** Alloy on home-server first (#213), then this. Before Alloy runs, the rules see no metric and all but the memory rule fire.

**Not included:** an outside check on `/service_health` — home-server's API isn't public.

**Until:** permanent.
