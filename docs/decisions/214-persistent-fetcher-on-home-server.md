# 214: the data-fetcher runs in persist mode on home-server, not from GitHub's schedule

**Decision (Sefi, 2026-12-03):** GitHub's scheduler kept failing us: the 3-hourly scrape got about 80 of 240 runs, and the 21:17 publish started up to 19.5 h late. Sefi chose to run the fetcher on home-server in its existing persist mode instead of a scheduler, with a safe stop on every release.

- **How it runs** (`Production | Deploy persistent fetcher`, `.github/workflows/_prod_deploy_fetcher.yml`):
  - `OPERATION` empty, `STOP_DAG_CONDITION=NEVER`: loop forever. Each iteration scrapes, converts, updates the API and cleans dump files, then waits 30 minutes.
  - `EXEC_FINAL_OPERATIONS_CONDITION=EOD`: the first iteration after midnight (Israel time) publishes to Kaggle and cleans the source data. The day is kept on disk, so a restart still publishes that day once (#211).
  - One long-running process. A fresh process per iteration (#212) was dropped (Sefi, 2026-12-06): the memory alert in Grafana (#222) shows first whether it is needed.
  - Logs go to Docker's json-file driver (5 x 50 MB) and to Grafana Cloud (#213); `LOG_FILE=` turns off the in-container `logging.log`.
  - `restart: unless-stopped` brings it back after a crash or a reboot. `stop_grace_period: 120s`: SIGTERM exits at once, and every step resumes from its own progress on the next start (#211).
- **Release:** `release.yml` calls the deploy workflow with the new tag. It pulls the image first, stops the running fetcher (`docker stop --time 120`), starts the new release and waits up to 10 minutes for it to report healthy. If it doesn't, the previous release is started again and the job fails.
- **Manual one-shot runs** (Force Refresh API, Manual Clean, and the old Scrape and Publishing workflows; Publishing Retry and Emergency Upload were removed in #215) still work, but `template.yml` refuses to start while the persistent fetcher runs. Run the deploy workflow with `action=stop` first and with `action=deploy` afterwards.
- **The API deploy** no longer runs `docker compose down --remove-orphans`, which would have stopped the fetcher and Mongo. It stops and recreates only `api`.
- **Schedules removed** from `_prod_scrape.yml` and `_prod_publishing.yml`; both keep `workflow_dispatch`.
- **Alerts** are in Grafana (#222): home-server silent, no successful scrape for 6 h, no successful publish for 26 h, the fetcher container not running, unhealthy, or near its memory limit.

**Before cut-over:** fix the Kaggle index timestamp (#216), which is set once at process start and would stay fixed in a long-running process.

**Until:** permanent.
