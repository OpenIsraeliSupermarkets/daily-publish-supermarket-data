Supermarket publisher
========================

[![Deploy Status](https://github.com/OpenIsraeliSupermarkets/daily-publish-supermarket-data/actions/workflows/deploy.yml/badge.svg)](https://github.com/OpenIsraeliSupermarkets/daily-publish-supermarket-data/actions/workflows/deploy.yml)

[Link to Kaggle Dataset](https://www.kaggle.com/datasets/erlichsefi/israeli-supermarkets-2024)

## What it does

The data fetcher scrapes the files of every enabled chain, parses them into CSV files and
publishes one new Kaggle dataset version a day. The exception: when
`OUTPUT_DESTINATION` names a short-term database (`mongo`, `kafka` or `file`),
each cycle also pushes the parsed rows and status rows there. Production runs
with `OUTPUT_DESTINATION=none`: Kaggle only, no API and no MongoDB
(`docs/decisions/publish-only.md`).

## Inputs

- **The chains' files:** store files, price files and promo files, downloaded
  by the scrapers of `il_supermarket_scarper` and parsed by
  `il_supermarket_parsers` (both pinned in `requirements.txt`).
- **The Kaggle dataset:** `index.json`, to find the next version number;
  `download_from_long_term` downloads the whole dataset.
- **The settings:** environment variables, see [Configuration](#configuration).

## Outputs

- **Kaggle dataset** (`KAGGLE_DATASET_REMOTE_NAME`), one new version a day.
  The dataset root holds `index.json` (version number to publish time),
  `scraper_quality.json`, `parser_quality.json` and `pipeline_health.json`.
  Every other file is packed into one zip per chain (`misc.zip` for a file
  that matches no chain): the chain's CSV files and its scraper and parser
  status files. In a CSV file, an empty cell means "same as the row above".
- **Short-term database** (only when `OUTPUT_DESTINATION` is not `none`):
  - one destination (Kafka topic, Mongo collection or file) per CSV file,
    named after the CSV file. Each row holds `row_index`, `found_folder`,
    `file_name`, `content` (the parsed columns) and the values read from the
    file name: `extracted_chain_id`, `extracted_store_number`,
    `extracted_date`, `detected_filetype`. A file name that can't be read adds
    none of them and logs `Unreadable source file name:`.
  - after each file's rows, one row `file_complete=true` with the file's
    `total_expected_records`.
  - status rows in `status_<stage>_<section>` (stage = scraper or parser).
  - Kafka key: the file name for a file's rows, the chain for a status row.
- **Files in `APP_DATA_PATH`:** `heartbeat.json`, `health_status.json`,
  `fetcher_health.prom` (read by Alloy), `dag_state.json`,
  `publish_state.json`, `.push_cache`, and the working folders `dumps/`,
  `outputs/`, `scraping_status/`, `converting_status/`, `quality/`.
- **Logs:** stdout, `LOG_FILE`, and ERROR lines to Discord when
  `DISCORD_WEBHOOK_URL` is set.

---

## Live status

These charts come from the Grafana dashboard and are refreshed every hour by the [README pictures workflow](.github/workflows/dashboard_images.yml). They show the last 24 hours, in Israel time. Click a chart to open the dashboard (needs a Grafana sign-in).

**Current job**: each bar is one finished task, placed at its start time, with its height in seconds.

[![Current job](https://raw.githubusercontent.com/OpenIsraeliSupermarkets/daily-publish-supermarket-data/dashboard-images/current-job.png)](https://osi.grafana.net/d/daily-publish-fetcher)

[![Healthy](https://raw.githubusercontent.com/OpenIsraeliSupermarkets/daily-publish-supermarket-data/dashboard-images/healthy.png)](https://osi.grafana.net/d/daily-publish-fetcher) [![Hours since each operation last ended well](https://raw.githubusercontent.com/OpenIsraeliSupermarkets/daily-publish-supermarket-data/dashboard-images/last-success.png)](https://osi.grafana.net/d/daily-publish-fetcher)

[![Failed operations](https://raw.githubusercontent.com/OpenIsraeliSupermarkets/daily-publish-supermarket-data/dashboard-images/failed.png)](https://osi.grafana.net/d/daily-publish-fetcher)

---

## Configuration

Every setting, with its default and where each environment sets it, is in
[docs/configuration.md](docs/configuration.md). The main ones:

- `OUTPUT_DESTINATION` - `mongo` (code default), `kafka`, `file` or `none`
  (compose and production).
- `KAGGLE_DATASET_REMOTE_NAME`, `KAGGLE_API_TOKEN`, `APP_DATA_PATH` - required.
- `ENABLED_SCRAPERS`, `ENABLED_FILE_TYPES`, `LIMIT` - what to scrape (empty =
  everything).
- `OPERATION` - run these operations once and exit; empty = persist mode.
- `SECOND_TO_WAIT_BETWEEN_OPERATIONS` - seconds between cycles (code 1800,
  production 600).
- `EXEC_FINAL_OPERATIONS_CONDITION` (`EOD` or `ONCE`) and
  `STOP_DAG_CONDITION` (`NEVER` or `ONCE`) - when to publish and when to stop.
- `NUM_OF_PROCESSES`, `NUM_OF_PARSING_PROCESSES`, `DATA_FETCHER_MEMORY_LIMIT`
  - see [memory controls](#memory-controls).
- `HEALTHCHECK_MAX_AGE_SECONDS`, `FETCHER_STALL_EXIT_MINUTES` - see
  [health check](#health-check-system).

### Memory controls
`scraping` writes the downloaded files to `dumps/`, `converting` parses them
into CSV files in `outputs/`, and `api_update` pushes the CSV files to the
short-term database. Files move between the stages on disk, so memory is
roughly the number of processes times the file each one is handling.
Production values are set in `.github/workflows/deploy.yml` and can be
overridden with repository variables of the same name.

- `NUM_OF_PROCESSES` - Scraper pool size (default: 5).
- `NUM_OF_PARSING_PROCESSES` - Parser pool size (default: `NUM_OF_PROCESSES`). Each process holds the file it is parsing.
- `DATA_FETCHER_MEMORY_LIMIT` - `docker-compose.yml` memory limit of the data-fetcher container (default: 4G).

---

## Behavior

- **Persist mode:** with no `OPERATION` and `STOP_DAG_CONDITION=NEVER`, the
  fetcher loops forever: each cycle runs `scraping`, `converting`,
  `api_update` (dropped when `OUTPUT_DESTINATION=none`) and
  `clean_dump_files`, then waits `SECOND_TO_WAIT_BETWEEN_OPERATIONS`. The
  exception is a one-shot run (`OPERATION` set, or
  `STOP_DAG_CONDITION=ONCE`), which runs once and exits.
- **Daily publish:** with `EXEC_FINAL_OPERATIONS_CONDITION=EOD`, the first
  cycle that starts on a later day than the last published day is followed by
  `publishing` and `clean_all_source_data`. The exception is a failed
  publish: the day stays unpublished, the source data is kept, and the next
  cycle tries again without blocking scraping.
- **First start:** a fresh install records the day of its first cycle as
  published, so a deploy at noon waits for midnight instead of publishing half
  a day.
- **Scrape day:** each scrape asks the chains for the day one hour ago, so
  files posted just before midnight are still picked up. The exceptions: the
  first cycle after midnight scrapes the unpublished day once (catch-up)
  before its publish, and a day already published is never asked for again.
- **Failed operation:** a failed operation does not stop the cycle; the
  remaining operations still run and the failure shows as unhealthy. The
  exception is a one-shot run, which then exits with code 1.
- **Restart:** a stop or crash resumes at the operation that was cut, and
  that operation resumes from its own progress; a publish cut after its upload
  only cleans.
- **Short-term push:** delivery is at-least-once. Push progress
  (`app_data/.push_cache`) is saved after each file whose rows are all
  pushed, so a restart, even after a hard kill, sends again only the rows of
  the file that was open (up to a whole 10,000-row batch or more). Consumers must upsert by key and tolerate re-sent rows.
- **Kafka failures:** after `KAFKA_MAX_CONSECUTIVE_FAILURES` (3) failed pushes
  in a row, also with a new producer, the process exits so Docker restarts it.
- **Kaggle rate limit:** a Kaggle call answered 429 is retried up to 6 times,
  waiting 30 s and up to 300 s.
- **Re-download:** with `RE_DOWNLOAD_UNPARSED=true`, files the parser never
  parsed are downloaded again before each scrape.
- **Refused settings:** the start fails when `WHEN` is set in persist mode, or
  when `OPERATION` has `api_update` or `reload_complete_api` with
  `OUTPUT_DESTINATION=none`.
- **Time zone:** every cycle checks that the clock is Israel time
  (`Asia/Jerusalem`) and fails otherwise.

---

## Health Check System

### `healthcheck.py`

The health check script validates that the data processing service is running correctly. It's used by Docker's `HEALTHCHECK` directive to monitor container health.

The checks run inside the fetcher: its health monitor thread (`HealthMonitor` in `utils/heartbeat.py`) checks every minute and writes the result to `$APP_DATA_PATH/health_status.json`. `healthcheck.py` only reads that file, and is unhealthy when the file is missing or older than 5 minutes. When nothing has made progress for `FETCHER_STALL_EXIT_MINUTES`, the monitor exits the process so Docker restarts the container (#192).

**What the monitor checks:**
1. **Heartbeat file exists and is recent** - Ensures the process is actively running
2. **No operations have failed** - Validates that scraping/processing operations are successful (a failure is reported as unhealthy, but never restarts the process)
3. **Progress is recent** - The heartbeat, or a scraping / converting status file or the push cache, was written within `HEALTHCHECK_MAX_AGE_SECONDS`

**Exit codes:**
- `0` - Service is healthy
- `1` - Service is unhealthy (Docker does not restart an unhealthy container; the monitor's stall exit does)

**Configuration:**
- `APP_DATA_PATH` - Directory containing the heartbeat and health status files (default: `app_data`)
- `HEALTHCHECK_MAX_AGE_SECONDS` - Longest time without progress before the monitor reports unhealthy (default: `3600` seconds)

---

## How it runs and ships

### Docker build targets

- **`dev`:** all dependencies, including dev tools.
  `docker build --target dev -t supermarket-dev .`
- **`testing`:** runs `python system_tests/main.py`, then `python -m pytest .`.
  `docker build --target testing -t supermarket-testing . && docker run supermarket-testing`
- **`data_processing`:** the fetcher (`python main.py`), published as
  `erlichsefi/data-fetcher:<tag>`. The build argument `FETCHER_VERSION` sets
  the version it reports.

### Run locally

```bash
docker run -d \
  --name supermarket-data-processor \
  -e KAGGLE_API_TOKEN \
  -e KAGGLE_DATASET_REMOTE_NAME="username/dataset-name" \
  -e APP_DATA_PATH="/app/app_data" \
  -e OUTPUT_DESTINATION="none" \
  -e ENABLED_SCRAPERS="VICTORY,COFIX" \
  -e LIMIT="100" \
  -e SECOND_TO_WAIT_BETWEEN_OPERATIONS="1800" \
  -e EXEC_FINAL_OPERATIONS_CONDITION="EOD" \
  -e STOP_DAG_CONDITION="NEVER" \
  -v /path/to/app_data:/app/app_data \
  erlichsefi/data-fetcher:latest
```

Run once and exit: `-e STOP_DAG_CONDITION=ONCE -e EXEC_FINAL_OPERATIONS_CONDITION=ONCE`.
Run one operation only: `-e OPERATION=scraping` (downloads the files and exits).

The commented-out env file templates in `setup_local_env.sh` still use old
names (`STOP`, `REPEAT`, `WAIT_TIME_SECONDS`, `LOG_LEVEL`), which the code
does not read.

### Tests

- Unit tests: `python -m pytest .`
- System test, as CI runs it: `./local_test.sh --incremental && ./system_tests.sh`
  (or `--persist` for persist mode). It uses `docker-compose.ci.yml`, which
  adds a MongoDB and publishes with `OUTPUT_DESTINATION=mongo` to the test
  dataset `erlichsefi/test-super-dataset-2`.
- On every PR, `system_test_pr.yml` runs both modes on the self-hosted `ci`
  runner and compares memory and CPU with main (#184).

### How a change reaches production

1. Merge to main. `release.yml` bumps the patch version, publishes the image
   `erlichsefi/data-fetcher:v<version>`, then writes `VERSION`, tags and
   creates the GitHub release.
2. `release.yml` calls `deploy.yml`, which runs on the self-hosted
   `production` runner: it waits until the fetcher is between cycles, stops
   it, starts the new release in persist mode, rolls back if it is not healthy
   within 10 minutes, starts Alloy, and after 5 minutes checks every
   container again.
3. `grafana_apply.yml` applies the dashboard and alert rules after the
   release.

Other workflows: `manual_clean.yml` (delete the dumps and all source data
through `deploy.yml action=clean`), `clean.yml` (weekly Docker prune on the
production machine), `daily_quality_gate.yml` (fails when a published quality
indicator is under its limit), `dashboard_images.yml` (the charts above,
hourly).

---

## License

See [LICENSE.txt](LICENSE.txt) for details.
