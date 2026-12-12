
Supermarket publisher
========================

This repository defines cron jobs that run every day to scrape Israeli supermarket data, process it, and publish it to long term and short term data storage

The code is used from:
- Fetch the data from all supermarkets (every X hours)
- Convert to data dataframe.
- Compose Kaggle dataset with a binding between the version number and the scrape date (at midnight)
- Create new version in Kaggle (at midnight)

[Link to Kaggle Dataset](https://www.kaggle.com/datasets/erlichsefi/israeli-supermarkets-2024)

[![Deploy Status](https://github.com/OpenIsraeliSupermarkets/daily-publish-supermarket-data/actions/workflows/deploy.yml/badge.svg)](https://github.com/OpenIsraeliSupermarkets/daily-publish-supermarket-data/actions/workflows/deploy.yml)

---

## Docker Build Targets

The Dockerfile provides four different build targets for different use cases:

### 1. **dev** (Development)
Development environment with all dependencies including dev tools.

```bash
docker build --target dev -t supermarket-dev .
```

### 2. **testing** (Unit Tests & System Tests)
Runs system tests and pytest suite for continuous integration.

```bash
docker build --target testing -t supermarket-testing .
docker run supermarket-testing
```

This target executes:
- System validation tests (`python system_tests/main.py`)
- All unit tests (`python -m pytest .`)

### 3. **data_processing** (Data Scraping & Processing)
The main workhorse that scrapes supermarket data, processes it, and publishes to databases.

**What it does:**
- Scrapes data from Israeli supermarket chains
- Converts raw XML/HTML to structured format
- Stores data in short-term database (MongoDB/Kafka)
- Publishes to long-term storage (Kaggle)
- Monitors health via heartbeat mechanism

See the [Data Processing Docker Example](#data-processing-example) below for usage.

**Delivery to the short-term database is at-least-once.** Push progress
(`app_data/.push_cache`) is kept in memory and written when the push exits,
including on SIGTERM (`docker stop`, redeploys). It is recorded at the end of
the last fully pushed source file, so after a restart the rows of the source
file that was open are sent again. That can be up to a whole batch
(`chunk_size`, 10,000 rows) or more. A hard kill (OOM, `kill -9`, host crash)
skips the write, and the next run starts that CSV from row 0. Consumers
(e.g. the data-playground pipeline) must therefore tolerate re-sent records of
any size: upsert by key, don't append, and don't assume each record arrives
once.

### 4. **serving** (API Server)
FastAPI server that provides REST API access to the scraped raw data.

**Endpoints:**
- `GET /list_chains` - List all available supermarket chains
- `GET /list_file_types` - List all available file types (Prices, Promos, Stores)
- `GET /list_scraped_files` - List scraped files with filters
- `GET /raw/file_content` - Get raw file content with pagination
- `GET /service_health` - API service health check
- `GET /short_term_health` - MongoDB health status
- `GET /long_term_health` - Kaggle dataset health status

See the [API Docker Example](#api-example) below for usage.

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
- `HEALTHCHECK_MAX_AGE_SECONDS` - Maximum age for heartbeat before considering unhealthy (default: `300` seconds = 5 minutes)

The health check integrates with the `HeartbeatManager` utility which the data processor updates during operations.

---

## Docker Run Examples

### <a name="data-processing-example"></a>Data Processing Example

```bash
docker run -d \
  --name supermarket-data-processor \
  -e MONGODB_URI="mongodb://user:password@mongodb:27017/" \  # MongoDB connection string for short-term storage
  -e KAGGLE_API_TOKEN="your_kaggle_api_token" \  # Kaggle API token from https://www.kaggle.com/settings (API section)
  -e KAGGLE_DATASET_REMOTE_NAME="username/dataset-name" \  # Target Kaggle dataset (format: username/dataset-name)
  -e APP_DATA_PATH="/app/app_data" \  # Directory for application data, logs, and heartbeat files
  -e OUTPUT_DESTINATION="mongo" \  # Short-term storage destination (options: mongo, kafka, file, none)
  -e NUM_OF_PROCESSES="5" \  # Number of parallel scraping/processing processes
  -e ENABLED_SCRAPERS="VICTORY,COFIX" \  # Comma-separated list of scrapers to enable from il_supermarket_scarper.ScraperFactory (empty = all)
  -e ENABLED_FILE_TYPES="PROMO_FILE,STORE_FILE,PRICE_FILE,PROMO_FULL_FILE,PRICE_FULL_FILE" \  # sublist of il_supermarket_scarper.FileTypesFilters
  -e LIMIT="100" \  # Optional: Limit number of files to process (useful for testing)
  -e WAIT_TIME_SECONDS="1800" \  # Seconds to wait between operation cycles (default: 1800 = 30 minutes)
  -e STOP="EOD" \  # When to execute final operations (options: EOD = End of Day, NEVER)
  -e REPEAT="FOREVER" \  # Whether to repeat the DAG (options: FOREVER, ONCE)
  -e OPERATION="" \  # Optional: Execute specific operations only (comma-separated: scraping,api_update,publishing,clean_dump_files,clean_all_source_data, if not spesificed execute scraping,api_update,clean_dump_files at Stop on publishing,clean_all_source_data. `scraping` scrapes, parses and pushes each row to the short-term database as soon as it is parsed; `api_update` pushes the status files and any file the scraping push did not finish
  -e WHEN="" \  # Optional, one-shot runs only (OPERATION or STOP_DAG_CONDITION=ONCE): the day to process (ISO format: 2024-01-01T00:00:00)
  -e LOG_LEVEL="INFO" \  # Logging level (options: DEBUG, INFO, WARNING, ERROR)
  -e HEALTHCHECK_MAX_AGE_SECONDS="300" \  # Maximum seconds before healthcheck fails (default: 300)
  -v /path/to/app_data:/app/app_data \  # Mount volume for persistent data
  supermarket-data-processor
```

**Common use cases:**

**Run once and exit (for testing):**
```bash
docker run --rm \
  -e REPEAT="ONCE" \
  -e LIMIT="10" \
  -e ENABLED_SCRAPERS="shufersal" \
  # ... other env vars ...
  supermarket-data-processor
```

**Execute specific operation only:**
```bash
docker run --rm \
  -e OPERATION="scraping" \  # Only scrape, parse and push
  # ... other env vars ...
  supermarket-data-processor
```

---

### <a name="api-example"></a>API Server Example

```bash
docker run -d \
  --name supermarket-api \
  -p 8000:8000 \  # Expose API on port 8000
  -e MONGODB_URI="mongodb://user:password@mongodb:27017/" \  # MongoDB connection string where scraped data is stored
  -e KAGGLE_API_TOKEN="your_kaggle_api_token" \  # Kaggle API token from https://www.kaggle.com/settings (API section)
  -e KAGGLE_DATASET_REMOTE_NAME="username/dataset-name" \  # Kaggle dataset to serve (format: username/dataset-name)
  -e SUPABASE_URL="https://your-project.supabase.co" \  # Supabase URL for authentication
  -e SUPABASE_KEY="your_supabase_key" \  # Supabase anonymous key for token validation
  -e LOG_LEVEL="WARNING" \  # Logging level (options: DEBUG, INFO, WARNING, ERROR)
  supermarket-api
```

**Access the API:**

After starting the container, the API will be available at:
- **API Base:** `http://localhost:8000`
- **Interactive Docs:** `http://localhost:8000/docs` (Swagger UI)
- **OpenAPI Schema:** `http://localhost:8000/openapi.json`

**Example API calls:**

```bash
# Get authentication token (from Supabase)
TOKEN="your_jwt_token"

# List all available chains
curl -H "Authorization: Bearer $TOKEN" http://localhost:8000/list_chains

# List scraped files for a specific chain
curl -H "Authorization: Bearer $TOKEN" \
  "http://localhost:8000/list_scraped_files?chain=shufersal&only_latest=true"

# Get file content
curl -H "Authorization: Bearer $TOKEN" \
  "http://localhost:8000/raw/file_content?chain=shufersal&file=PriceFull7290027600007-001-202410010000.xml"

# Check service health
curl -H "Authorization: Bearer $TOKEN" http://localhost:8000/service_health
```

---

## Development Setup

Testing:
```bash
./run_test.sh
```

---

## Environment Variables Reference

### Required for Data Processing
- `MONGODB_URI` - MongoDB connection string
- `KAGGLE_API_TOKEN` - Kaggle API token (from https://www.kaggle.com/settings, API section)
- `KAGGLE_DATASET_REMOTE_NAME` - Target Kaggle dataset (format: `username/dataset-name`)
- `APP_DATA_PATH` - Application data directory

### Required for API
- `MONGODB_URI` - MongoDB connection string
- `KAGGLE_API_TOKEN` - Kaggle API token (from https://www.kaggle.com/settings, API section)
- `KAGGLE_DATASET_REMOTE_NAME` - Kaggle dataset to serve (format: `username/dataset-name`)
- `SUPABASE_URL` - Supabase project URL
- `SUPABASE_KEY` - Supabase anonymous key

### Optional Configuration
- `NUM_OF_PROCESSES` - Parallel processes (default: 5); see [memory controls](#memory-controls)
- `ENABLED_SCRAPERS` - Filter specific scrapers (comma-separated)
- `ENABLED_FILE_TYPES` - Filter file types (comma-separated)
- `OUTPUT_DESTINATION` - Storage target: mongo/kafka/file (default: mongo). `none` = no short-term database: the persist cycle skips `api_update` and needs no Mongo (staging, #261); an `OPERATION` with `api_update`/`reload_complete_api` is refused
- `LOG_LEVEL` - Logging level (default: WARNING)
- `LIMIT` - Limit number of files to process
- `RE_DOWNLOAD_UNPARSED` - Before scraping, ask the scraper to re-download files it downloaded that the parser never parsed (default: false). A file that keeps failing to parse is re-downloaded on every run. Set in production with the repository variable of the same name.
- `WAIT_TIME_SECONDS` - Seconds between cycles (default: 1800)
- `HEALTHCHECK_MAX_AGE_SECONDS` - Health check timeout (default: 300)
- `FETCHER_STALL_EXIT_MINUTES` - Exit the process (so Docker restarts it) after this many minutes without progress, as the health monitor measures it (default: 120; `0` keeps the health status but never exits). See `docs/decisions/192-stall-watchdog.md`
- `KAFKA_MAX_BATCH_SIZE` - Producer batch per partition in bytes (default: 1048576, capped at `KAFKA_MAX_REQUEST_SIZE`)
- `KAFKA_LINGER_MS` - Producer linger (default: 0)
- `KAFKA_COMPRESSION_TYPE` - `none` (default) or `gzip`; lz4/zstd also need the library on the consumer side
- `KAFKA_ENABLE_IDEMPOTENCE` - Idempotent producer, so retries add no duplicates (default: true)
- `KAFKA_MAX_PENDING_ROWS` - Streamed rows waiting for an ack before the push waits (default: 100000)

### Memory controls
`scraping` writes the downloaded files to `dumps/`, `converting` parses them into CSV files in `outputs/`, and `api_update` pushes the CSV files to the short-term database. Files move between the stages on disk, so memory is roughly the number of processes times the file each one is handling. Production values are set in `.github/workflows/deploy.yml` and can be overridden with repository variables of the same name.

- `NUM_OF_PROCESSES` - Scraper pool size (default: 5).
- `NUM_OF_PARSING_PROCESSES` - Parser pool size (default: `NUM_OF_PROCESSES`). Each process holds the file it is parsing.
- `DATA_FETCHER_MEMORY_LIMIT` - `docker-compose.yml` memory limit of the data-fetcher container (default: 4G).


---

## License

See [LICENSE.txt](LICENSE.txt) for details.
