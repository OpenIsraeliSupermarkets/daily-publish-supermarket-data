# 213: home-server sends its metrics and the data-fetcher's log to Grafana Cloud

**Decision (Sefi, 2026-12-03):** with the fetcher in persist mode (#214) there is no GitHub Actions page per run. Sefi chose to keep the run logs in Grafana Cloud for 14 days (free tier: 50 GB a month) rather than as files on the machine.

- **One Alloy container on home-server** (`alloy` in docker-compose.yml, compose profile `monitoring`, `observability/config.alloy`), the same version and memory cap as supermarket-pipeline's (#107). It sends:
  - the same host and container metrics as supermarket-pipeline, labelled `host="home-server"`;
  - `fetcher_operation_last_success_timestamp_seconds` and `..._failure_...` per operation. The fetcher writes these to `app_data/metrics/fetcher.prom` after every operation (`utils/run_metrics.py`), and Alloy reads them with its textfile collector. The missed-run alerts (supermarket-pipeline #154) use them;
  - the `data-fetcher` container's log, without DEBUG lines.
- **Each run's lines are tagged.** Every DAG run is tagged with its start time (e.g. `20261203T231700`), and each log line of the fetcher's main process starts with `[run=<id> ops=<operations>]`. In Grafana, `ops` is a label with two values (the scrape run and the publish run). `run` is structured metadata, so it doesn't add a stream per run. Example query for one run: `{host="home-server", container="data-fetcher"} | run="20261203T231700"`.
- **Deployed with the app:** the prod deploy (`_prod_deploy_api.yml`, run by each release) starts or updates the `alloy` service after the API (Sefi, 2026-12-06: no separate workflow). It needs six repository secrets: the Prometheus URL, user and write token, and the Loki URL, user and a token with `logs:write`; a missing one fails the job after the API is up.
- **CI check:** the system test (`system_test_pr.yml`) parses the config and runs it for 20 s with dummy endpoints on every PR.

**Not sent:** the API and Mongo logs, and traces.

**Until:** permanent.
