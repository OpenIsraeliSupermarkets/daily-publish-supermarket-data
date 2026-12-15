# 214: the data-fetcher runs in persist mode on home-server, not from GitHub's schedule

**Decision (Sefi, 2026-12-03):** GitHub's scheduler kept failing us: the 3-hourly scrape got about 80 of 240 runs, and the 21:17 publish started up to 19.5 h late. Sefi chose to run the fetcher on home-server in its existing persist mode instead of a scheduler, with a safe stop on every release.

- **How it runs** (the `fetcher` job of `Production | Deploy`, `.github/workflows/deploy.yml`):
  - `OPERATION` empty, `STOP_DAG_CONDITION=NEVER`: loop forever. Each iteration scrapes, converts, updates the API and cleans dump files, then waits 10 minutes (30 until Sefi cut it on 2026-12-15, so Shufersal promo files, which Shufersal replaces every hour, are caught in time).
  - `EXEC_FINAL_OPERATIONS_CONDITION=EOD`: the first iteration after midnight (Israel time) publishes to Kaggle and cleans the source data. The day is kept on disk, so a restart still publishes that day once (#211).
  - One long-running process. A fresh process per iteration (#212) was dropped (Sefi, 2026-12-06): monitoring memory shows first whether it is needed.
  - Logs go to Docker's json-file driver (5 x 50 MB); `LOG_FILE=` turns off the in-container `logging.log`.
  - `restart: unless-stopped` brings it back after a crash or a reboot. `stop_grace_period: 120s`: SIGTERM exits at once, and every step resumes from its own progress on the next start (#211).
- **One deploy workflow** (Sefi, 2026-12-06): `deploy.yml` replaces `_prod_deploy_api.yml` and `_prod_deploy_fetcher.yml`. Its `api` job restarts the API and its `fetcher` job the fetcher; `action=stop` and `action=clean` touch only the fetcher.
- **Release:** `release.yml` calls `deploy.yml` with the new tag. The fetcher job pulls the image first, stops the running fetcher (`docker stop --time 120`), starts the new release and waits up to 10 minutes for it to report healthy. If it doesn't, the previous release is started again and the job fails.
- **The one-shot prod workflows are removed** (Sefi, 2026-12-06): `_prod_scrape.yml`, `_prod_publishing.yml`, `force_refresh_api.yml`, `restart_mongo.yml`, their shared `template.yml`, and the unused `_stage_deploy.yml`. Publishing Retry and Emergency Upload went in #215. The persistent fetcher is the only prod run; `action=stop` on the deploy workflow stops it for maintenance. Their past runs stay in the Actions history.
- **Manual clean stays** (Sefi, 2026-12-06): `manual_clean.yml` (Production | Clean ALL) calls the deploy workflow with `action=clean`, which stops the fetcher, runs `clean_dump_files,clean_all_source_data` once in its place, and starts it again on the same release. Run directly, the old one-shot clean would have replaced the running fetcher.
- **The API job** no longer runs `docker compose down --remove-orphans`, which would have stopped the fetcher and Mongo. It stops and recreates only `api`.
- **Alerts:** a failed operation logs an ERROR, which goes to Discord as today (`DISCORD_WEBHOOK_URL`). Grafana monitoring (#213, #222) comes after the cut-over (Sefi, 2026-12-06): until then nothing alerts on a fetcher that stopped or never scrapes, so check the deploy's health step and `docker ps` on home-server.

**Before cut-over:** the Kaggle index timestamp fix (#216, PR #226), so each version gets its own upload time in a long-running process.

**Until:** permanent.
