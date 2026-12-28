# Configuration

Every setting the code reads. "Compose" is `docker-compose.yml`; "deploy" is
`.github/workflows/deploy.yml` (production); "CI" is
`.github/workflows/system_test_pr.yml` with `docker-compose.ci.yml`. A setting
compose passes as `${NAME}` with no default is empty unless the caller sets it.
Secrets are named here, never their values.

## The fetcher (`main.py`)

### What to scrape

| Setting | Code default | Set in | What it changes |
|---|---|---|---|
| `ENABLED_SCRAPERS` | empty = every scraper in `ScraperFactory` | compose `${ENABLED_SCRAPERS}`; deploy and CI from the secret of the same name | Comma-separated scraper names to run. The parser runs for the same chains. |
| `ENABLED_FILE_TYPES` | empty = every type in `FileTypesFilters` | compose; deploy and CI from the secret of the same name | Comma-separated file types: `STORE_FILE`, `PRICE_FILE`, `PROMO_FILE`, `PRICE_FULL_FILE`, `PROMO_FULL_FILE`. |
| `LIMIT` | none | compose; deploy and CI from the secret of the same name | Limit on the files the scraper downloads, passed to the scraper as is. A value that is not a number means no limit. |
| `SCRAPE_FILE_NAME_REGEX` | none | compose (empty); the CI perf comparison sets it | Scrape only files whose file name matches this regex (#186). |
| `RE_DOWNLOAD_UNPARSED` | `false` | compose (`false`); deploy from the repository variable of the same name | Before scraping, ask the scraper to download again every file it downloaded that the parser never parsed. A file that keeps failing to parse is downloaded again on every cycle. |
| `WHEN` | none (the clock) | compose (empty) | The day a one-shot run scrapes and publishes, ISO format; a time with no zone is Israel time. Refused in persist mode. |

### How it loops

| Setting | Code default | Set in | What it changes |
|---|---|---|---|
| `OPERATION` | empty = persist mode | compose; deploy sets it empty, and `clean_dump_files,clean_all_source_data` for `action=clean` | Comma-separated operations to run once, then exit (1 if any failed). Operations: `scraping`, `converting`, `api_update`, `reload_complete_api`, `publishing`, `clean_dump_files`, `clean_all_source_data`, `download_from_long_term`. |
| `STOP_DAG_CONDITION` | `NEVER` | compose; deploy `NEVER` | `NEVER` loops forever; `ONCE` stops after one cycle and its publish. |
| `EXEC_FINAL_OPERATIONS_CONDITION` | `EOD` | compose; deploy `EOD`; `local_test.sh --persist` sets `ONCE` | When the publish runs: `EOD` once a day after midnight; `ONCE` after the first cycle. |
| `SECOND_TO_WAIT_BETWEEN_OPERATIONS` | `1800` (`60` if not a number) | compose; deploy `600` | Seconds between cycles. |
| `SECOND_TO_WAIT_AFTER_FINAL_OPERATIONS` | `0` | compose; deploy `0` | Seconds to wait after the publish. |
| `NUM_OF_PROCESSES` | `5` (CPU count if not a number) | compose `5`; deploy from the repository variable, else `5` | Scraper pool size. |
| `NUM_OF_PARSING_PROCESSES` | `NUM_OF_PROCESSES` | compose (empty); deploy from the repository variable | Parser pool size. Each process holds the file it is parsing. |

### Where it writes

| Setting | Code default | Set in | What it changes |
|---|---|---|---|
| `APP_DATA_PATH` | required (`app_data` in `healthcheck.py`) | compose `app_data` inside the container, bound to the host's `APP_DATA_PATH`; deploy `<runner workspace>/app_data`; CI `<runner workspace>/system_test_app_data` | Folder for files, CSVs, status files, state files and health files. |
| `KAGGLE_DATASET_REMOTE_NAME` | required | deploy `erlichsefi/israeli-supermarkets-2024`; CI `erlichsefi/test-super-dataset-2` | The Kaggle dataset the publish writes a new version to. |
| `KAGGLE_API_TOKEN` | required by the Kaggle client | compose; deploy and CI from the secret of the same name | Kaggle credentials. |
| `OUTPUT_DESTINATION` | `mongo` | compose `none`; deploy `none`; CI `mongo` | Short-term database: `mongo`, `kafka`, `file` (`./document_db`) or `none`. `none` drops `api_update` from the cycle and refuses an `OPERATION` with `api_update` or `reload_complete_api`. Any other value stops the start. |
| `MONGODB_URI` | `mongodb://host.docker.internal:27017` | compose builds it from `MONGO_USERNAME`, `MONGO_PASSWORD`, `MONGO_URL`, `MONGO_PORT`; CI from secrets | Mongo connection, only with `OUTPUT_DESTINATION=mongo`. Writes to the `supermarket_data` database. |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | not set in this repo | Kafka brokers, only with `OUTPUT_DESTINATION=kafka`. |
| `KAFKA_MAX_REQUEST_SIZE` | `2097152` | not set in this repo | Largest producer request, in bytes; also caps `KAFKA_MAX_BATCH_SIZE`. |
| `KAFKA_MAX_BATCH_SIZE` | `1048576` | not set in this repo | Producer batch per partition, in bytes. |
| `KAFKA_LINGER_MS` | `0` | not set in this repo | Producer linger. |
| `KAFKA_COMPRESSION_TYPE` | `none` | not set in this repo | `none` or `gzip`; lz4 and zstd also need the library on the consumer side. |
| `KAFKA_ENABLE_IDEMPOTENCE` | `true` | not set in this repo | Idempotent producer, so a retry adds no duplicate. |
| `KAFKA_MAX_CONSECUTIVE_FAILURES` | `3` | not set in this repo | Pushes in a row that may fail, also with a new producer, before the process exits. |
| `KAFKA_MAX_PENDING_ROWS` | `100000` | not set in this repo | Rows waiting for an ack in the streaming push. The current cycle does not use the streaming push. |
| `KAFKA_FETCH_MAX_BYTES` | `KAFKA_MAX_REQUEST_SIZE` | not set in this repo | Consumer fetch size, used only when this code reads a topic back (tests). |
| `KAFKA_MAX_PARTITION_FETCH_BYTES` | smaller of the two above | not set in this repo | Consumer per-partition fetch size, used only when this code reads a topic back. |

### Health and logs

| Setting | Code default | Set in | What it changes |
|---|---|---|---|
| `HEALTHCHECK_MAX_AGE_SECONDS` | `3600` | compose `3600` | The health monitor reports unhealthy when no progress file was written for this long. |
| `FETCHER_STALL_EXIT_MINUTES` | `120` | compose `120` | Minutes without progress before the process exits, so Docker restarts it. `0` never exits. See `docs/decisions/192-stall-watchdog.md`. |
| `FETCHER_VERSION` | `unknown` (`dev` in a local image build) | the `data_processing` image, from the build argument of the same name | The version written to the heartbeat and logs, so the dashboard shows each deploy. |
| `LOG_FILE` | `logging.log` | compose `logging.log`; deploy empty | File the log is also written to; empty turns it off. |
| `DISCORD_WEBHOOK_URL` | none | compose; deploy from the secret of the same name; CI never sets it | Sends ERROR and CRITICAL log lines to Discord. |
| `QUALITY_SCRAPER_MIN_DOWNLOAD_SUCCESS_RATE`, `QUALITY_SCRAPER_MAX_NO_DATA_SCRAPERS`, `QUALITY_PARSER_MIN_PARSE_SUCCESS_RATE`, `QUALITY_MAX_UNPARSED_DOWNLOADS`, `QUALITY_MIN_END_TO_END_COVERAGE`, `QUALITY_MAX_NOT_IN_CSV` | none (an unset limit fails the indicator) | `scripts/quality_thresholds.env`, read by compose (`env_file`) and `scripts/quality_gate.sh` | The limits each quality indicator in `pipeline_health.json` is judged against. |
| `QUALITY_SCRAPER_MAX_REPEATED_DOWNLOAD_SHARE` | `0.2` | not set | Share of downloads of bytes already stored above which a chain is listed under `repeated_downloads_warnings` (reported only). |
| `TZ` | `Asia/Jerusalem` in the image | Dockerfile; CI | Every cycle checks that the clock is Israel time and fails otherwise. |

`LOG_LEVEL` is set by compose and deploy, but the code does not read it: the
logger always logs from DEBUG up.

## Compose only

| Setting | Default | Set in | What it changes |
|---|---|---|---|
| `IMAGE_TAG` | `latest` | deploy (the release tag) | Which `erlichsefi/data-fetcher` image runs. |
| `DATA_FETCHER_RESTART` | `no` | deploy `unless-stopped` | Docker restart policy of the data-fetcher container. |
| `DATA_FETCHER_STOP_GRACE` | `60s` | deploy `120s` | Time Docker waits after SIGTERM. |
| `DATA_FETCHER_MEMORY_LIMIT` | `4G` | deploy from the repository variable, else `4G` | Memory limit of the data-fetcher container. |
| `GRAFANA_CLOUD_PROMETHEUS_URL`, `GRAFANA_CLOUD_PROMETHEUS_USER`, `GRAFANA_CLOUD_LOKI_URL`, `GRAFANA_CLOUD_LOKI_USER`, `GRAFANA_CLOUD_API_TOKEN` | empty | deploy from secrets | Where Alloy sends metrics and logs. Without them Alloy collects and sends nothing. |
| `ALLOY_ENV`, `ALLOY_HOST` | empty | deploy `production` and the runner name | Labels on everything Alloy sends. |

## Deploy workflow only

| Setting | Default | What it changes |
|---|---|---|
| `DEPLOY_CYCLE_WAIT_MINUTES` (repository variable) | `240` | Longest wait for the fetcher to be between cycles before a deploy stops it anyway. |
| `DEPLOY_SETTLE_SECONDS` (repository variable) | `300` | How long the settle job waits before it checks every container again. |
| `wait_for_cycle` (workflow input) | `true` | `false` stops the fetcher without waiting for the wait between cycles. |
| `action` (workflow input) | `deploy` | `deploy`, `stop` or `clean`. |
| `tag` (workflow input) | `VERSION` on main | Release tag to deploy. |

## Scripts

| Setting | Read by | What it changes |
|---|---|---|
| `GRAFANA_URL`, `GRAFANA_API_TOKEN` | `scripts/apply_grafana.py`, `scripts/render_dashboard_images.py` | The Grafana stack and its token. |
| `DRY_RUN=1` | `scripts/apply_grafana.py` | Print what would be sent, send nothing. |
| `KAGGLE_DATASET_REMOTE_NAME` | `scripts/kaggle_quality_issues.py` | Default dataset to read. |
| `QUALITY_PARSE_MIN_FILES` | `scripts/kaggle_quality_issues.py` | Default `50` for its minimum-files option. |
| `QUALITY_ISSUES_SCRAPERS_REPO`, `QUALITY_ISSUES_PARSERS_REPO` | `scripts/kaggle_quality_issues.py` | The GitHub repositories scraping and parsing quality issues are filed in. |
| `GH_TOKEN` | `scripts/newer_run_pending.py` | GitHub token for checking whether a newer deploy waits. |
| `ACTIONS_LOG_REPO` | `scripts/actions_log_search.py` | Default repository to search the workflow logs of. |
| `GITHUB_STEP_SUMMARY` | `scripts/kaggle_quality_gate.py` | Where the gate writes its summary in a workflow. |
