# 213: home-server sends its metrics and the data-fetcher's log to Grafana Cloud

**Decision (Sefi, 2026-12-03):** with the fetcher in persist mode (#214) there is no GitHub Actions page per run. Sefi chose to keep the run logs in Grafana Cloud for 14 days (free tier: 50 GB a month) rather than as files on the machine.

- **One Alloy container on home-server** (`alloy` in docker-compose.yml, compose profile `monitoring`, `observability/config.alloy`), the same version and memory cap as supermarket-pipeline's (#107). It sends:
  - the same host and container metrics as supermarket-pipeline, labelled `host="home-server"`;
  - the `data-fetcher` container's log, without DEBUG lines.
- **No fetcher code for monitoring (Sefi, 2026-12-06).** The fetcher writes no metrics files, health files or run tags. Grafana learns what it did from the lines it already logs, for example `Done the operation=publishing` and `Operation scraping failed: ...` (`publishers/dag_publisher.py`). The alerts (#222) are log queries on those lines plus container metrics.
- **Deployed with the app:** the prod deploy (`_prod_deploy_api.yml`, run by each release) starts or updates the `alloy` service after the API (Sefi, 2026-12-06: no separate workflow). It needs six repository secrets: the Prometheus URL, user and write token, and the Loki URL, user and a token with `logs:write`; a missing one fails the job after the API is up.
- **CI check:** the system test (`system_test_pr.yml`) parses the config and runs it for 20 s with dummy endpoints on every PR.

**Not sent:** the API and Mongo logs, and traces.

**Until:** permanent.
