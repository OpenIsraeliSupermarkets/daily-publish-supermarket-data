# CLAUDE.md

This repository scrapes Israeli supermarket data, processes it, and publishes it to the Kaggle dataset (and, when `OUTPUT_DESTINATION` says so, to a short-term store).

## Shared process

Shared process, engineering standards and skills live in OpenIsraeliSupermarkets/root: see its CLAUDE.md, `process/factory.md` and `standards/engineering.md`.

## CI checks

Draft-first rule: open every PR as a draft. A draft is where the planned change is discussed with Sefi, and no CI runs on it. Mark the PR ready for review only after Sefi approves the plan; that starts the checks below. Run the local commands first, so CI only confirms what you already checked. Read CI results with `gh api` (check runs and job logs) and never re-run or restart a workflow without asking Sefi.

Local setup for the system test: put these in `.env.test` (gitignored; `test_env.sh` loads it): `KAGGLE_API_TOKEN`, `MONGO_URL`, `MONGO_PORT`, `MONGO_USERNAME`, `MONGO_PASSWORD`, `MONGODB_URI`, `ENABLED_FILE_TYPES`, `APP_DATA_PATH` (a throwaway folder; `local_test.sh` empties it), `KAGGLE_DATASET_REMOTE_NAME=erlichsefi/test-super-dataset-2`, `TZ=Asia/Jerusalem`. Never set `DISCORD_WEBHOOK_URL`. `test_env.sh` itself sets `COMPOSE_PROJECT_NAME=publisher`, `COMPOSE_FILE=docker-compose.yml:docker-compose.ci.yml`, `ENABLED_SCRAPERS=BAREKET,WOLT`, `LIMIT=10` and `OUTPUT_DESTINATION=mongo`. Needs Docker.

- **System test, incremental mode** (`system_test_pr.yml` / `system-test`, self-hosted `[self-hosted, ci]` in Israel, PRs to `main` or `develop`): builds the images, scrapes then publishes as two runs, records the fetcher's memory and CPU, then validates MongoDB and the test Kaggle dataset. Needs: the env above and an Israeli network (it scrapes live chain sites). It publishes to the shared test Kaggle dataset.
  ```bash
  ./perf_run.sh . /tmp/perf/pr && ./system_tests.sh
  ```
- **System test, persistent mode** (same job): runs the fetcher in loop mode, then the same validation. Needs: same as above.
  ```bash
  ./local_test.sh --persist && ./system_tests.sh
  ```
- **Main vs PR usage** (same job): runs `main` on exactly the files the PR run scraped, and fails when the PR's peak memory is up >15% and >50 MB, or its CPU >20% and >10 s. Run it after the incremental step above. Needs: same as above.
  ```bash
  git worktree add /tmp/perf-base origin/main
  ./perf_run.sh /tmp/perf-base /tmp/perf/main /tmp/perf/pr/files.txt
  ./perf_compare.sh /tmp/perf/main /tmp/perf/pr
  git worktree remove /tmp/perf-base
  ```
- **Alloy health** (same job): the Alloy config parses, the collector starts, and every component is healthy. The Grafana Cloud writers point at a closed local port, so nothing is sent. Run it after the system test, so `check_alloy.sh` also checks that Alloy reads the fetcher's health file in `APP_DATA_PATH`.
  ```bash
  source ./test_env.sh   # loads .env.test, sets COMPOSE_FILE and COMPOSE_PROJECT_NAME
  docker run --rm -v "$PWD/observability:/etc/alloy:ro" grafana/alloy:v1.21.3 fmt /etc/alloy/config.alloy
  GRAFANA_CLOUD_PROMETHEUS_URL=http://127.0.0.1:9/api/prom/push GRAFANA_CLOUD_PROMETHEUS_USER=0 \
  GRAFANA_CLOUD_LOKI_URL=http://127.0.0.1:9/loki/api/v1/push GRAFANA_CLOUD_LOKI_USER=0 \
  GRAFANA_CLOUD_API_TOKEN=system-test ALLOY_ENV=system-test ALLOY_HOST=ci \
    docker compose --profile monitoring up -d --no-deps alloy
  sleep 20 && docker logs alloy && ./scripts/check_alloy.sh
  docker compose --profile monitoring down -v --remove-orphans
  ```
- **Grafana alerts dry run** (`grafana_apply.yml` / `apply`, GitHub-hosted `ubuntu-24.04`, PRs to `main` only when `observability/grafana/**`, `scripts/apply_grafana.py` or the workflow file changes): prints the alert rules and dashboard it would push to Grafana Cloud; sends nothing. Needs: nothing (Python 3 standard library only).
  ```bash
  DRY_RUN=1 python3 scripts/apply_grafana.py
  ```

`cancel-closed-pr-runs.yml` cancels a PR's running checks when the PR is closed or turned back into a draft.
