from remotes import (
    KaggleUploader,
    KafkaDbUploader,
    MongoDbUploader,
    DummyDocumentDbUploader,
)
from publishers import SupermarketDataPublisherInterface, SupermarketDataPublisher
import os
import sys
import datetime
from utils import Logger, exit_cleanly_on_sigterm, use_forkserver
import datetime
import pytz


def output_short_term_destination_from_env(output_destination):

    Logger.info(f"Output destination: {output_destination}")
    if output_destination == "kafka":
        compression = os.environ.get("KAFKA_COMPRESSION_TYPE", "none").strip().lower()
        idempotence = os.environ.get("KAFKA_ENABLE_IDEMPOTENCE", "true").strip().lower()
        return KafkaDbUploader(
            max_batch_size=int(os.environ.get("KAFKA_MAX_BATCH_SIZE", 1024 * 1024)),
            linger_ms=int(os.environ.get("KAFKA_LINGER_MS", 0)),
            compression_type=None if compression in ("", "none") else compression,
            enable_idempotence=idempotence in ("1", "true", "yes"),
            max_pending_rows=int(os.environ.get("KAFKA_MAX_PENDING_ROWS", 100000)),
        )
    elif output_destination == "mongo":
        return MongoDbUploader()
    elif output_destination == "file":
        return DummyDocumentDbUploader("./document_db")
    elif output_destination == "none":
        # No short-term database (staging, #261): nothing to connect to
        return None
    else:
        raise ValueError(f"Invalid output destination: {output_destination}")


def _process_count_from_env(name, default):
    raw = os.environ.get(name, "")
    if raw.strip() == "":
        return default
    try:
        value = int(raw)
    except ValueError as exc:
        raise ValueError(f"{name} must be an integer, but got {raw!r}") from exc
    if value < 1:
        raise ValueError(f"{name} must be >= 1, but got {value}")
    return value


def processing_settings_from_env():
    """Scraper and parser pool sizes (#141). Unset NUM_OF_PARSING_PROCESSES
    uses as many processes as scraping, as before."""
    num_of_processes = os.environ.get("NUM_OF_PROCESSES", 5)
    try:
        num_of_processes = int(num_of_processes)
    except ValueError:
        num_of_processes = os.cpu_count()

    return {
        "number_of_scraping_processes": num_of_processes,
        "number_of_parseing_processs": _process_count_from_env(
            "NUM_OF_PARSING_PROCESSES", num_of_processes
        ),
    }


# The steps that write to the short-term database (Mongo or Kafka)
API_OPERATIONS = ("api_update", "reload_complete_api")


def loop_operations_from_env():
    """The steps of each persist-mode cycle.

    With OUTPUT_DESTINATION=none there is no short-term database (production,
    #261), so the cycle skips api_update and only feeds the Kaggle publish.
    """
    if os.environ.get("OUTPUT_DESTINATION", "mongo") == "none":
        return "scraping,converting,clean_dump_files"
    return "scraping,converting,api_update,clean_dump_files"


def check_operations_match_destination():
    """Refuse a one-shot OPERATION that writes to a database that is not there.

    OUTPUT_DESTINATION=none and an api step contradict each other; fail at
    start instead of half-way through the run.
    """
    if os.environ.get("OUTPUT_DESTINATION", "mongo") != "none":
        return
    asked = [op.strip() for op in os.environ.get("OPERATION", "").split(",")]
    refused = [op for op in asked if op in API_OPERATIONS]
    if refused:
        raise ValueError(
            f"OPERATION {','.join(refused)} needs a short-term database, "
            "but OUTPUT_DESTINATION=none"
        )


def is_persist_mode():
    """True when the container runs forever (persist mode, #214).

    A run is one-shot when it names its operations (OPERATION) or stops
    after one pass (STOP_DAG_CONDITION=ONCE); anything else loops forever.
    """
    if os.environ.get("OPERATION", "") != "":
        return False
    return os.environ.get("STOP_DAG_CONDITION", "NEVER") in ("", "NEVER")


def when_from_env():
    """The fixed day a one-shot run scrapes and publishes (WHEN), or None.

    WHEN and the stop rule go together: a fixed day only makes sense for a
    run that stops. In persist mode the day comes from the clock on every
    cycle, so a WHEN there would scrape the same day forever.
    """
    # Step 1: no WHEN, nothing to check: the day comes from the clock.
    when_str = os.environ.get("WHEN", "")
    if when_str == "":
        return None

    # Step 2: refuse WHEN in persist mode, before anything runs.
    if is_persist_mode():
        raise ValueError(
            "WHEN is only allowed in a one-shot run (OPERATION set or "
            "STOP_DAG_CONDITION=ONCE); persist mode takes the day from the clock"
        )

    # Step 3: parse it; a time with no zone is Israel time.
    when = datetime.datetime.fromisoformat(when_str.replace("Z", "+00:00"))
    if when.tzinfo is None:
        when = pytz.timezone("Asia/Jerusalem").localize(when)
    return when


if __name__ == "__main__":
    exit_cleanly_on_sigterm()
    use_forkserver()

    # The day to scrape: WHEN in a one-shot run, the clock in persist mode
    when = when_from_env()

    # No api step when there is no short-term database (#261)
    check_operations_match_destination()

    processing_settings = processing_settings_from_env()

    limit = os.environ.get("LIMIT", None)
    if limit is not None:
        try:
            limit = int(limit)
        except ValueError:
            limit = None

    enabled_scrapers = os.environ.get("ENABLED_SCRAPERS", "")
    if enabled_scrapers == "":
        enabled_scrapers = None
    else:
        enabled_scrapers = enabled_scrapers.split(",")

    enabled_file_types = os.environ.get("ENABLED_FILE_TYPES", "")
    if enabled_file_types == "":
        enabled_file_types = None
    else:
        enabled_file_types = enabled_file_types.split(",")

    Logger.info(f"Processing settings: {processing_settings}")
    Logger.info(f"Enabled scrapers: {enabled_scrapers}")
    Logger.info(f"Enabled file types: {enabled_file_types}")
    re_download_unparsed = os.environ.get(
        "RE_DOWNLOAD_UNPARSED", "false"
    ).strip().lower() in ("1", "true", "yes")

    Logger.info(f"Limit: {limit}")
    Logger.info(f"When: {when}")
    Logger.info(f"Re-download unparsed: {re_download_unparsed}")
    # Scrape only files matching this regex (CI perf comparison, #186).
    file_name_regex = os.environ.get("SCRAPE_FILE_NAME_REGEX") or None
    Logger.info(f"Scrape file name regex: {file_name_regex}")

    second_to_wait_between_opreation = os.environ.get(
        "SECOND_TO_WAIT_BETWEEN_OPERATIONS", 60 * 30
    )
    try:
        second_to_wait_between_opreation = int(second_to_wait_between_opreation)
    except ValueError:
        second_to_wait_between_opreation = 60

    second_to_wait_after_final_operations = os.environ.get(
        "SECOND_TO_WAIT_AFTER_FINAL_OPERATIONS", 0
    )
    try:
        second_to_wait_after_final_operations = int(
            second_to_wait_after_final_operations
        )
    except ValueError:
        second_to_wait_after_final_operations = 0

    publisher = SupermarketDataPublisher(
        **processing_settings,
        app_folder=os.environ["APP_DATA_PATH"],
        data_folder="dumps",
        outputs_folder="outputs",
        status_folder="status",
        enabled_scrapers=enabled_scrapers,
        enabled_file_types=enabled_file_types,
        long_term_db_target=KaggleUploader(
            dataset_remote_name=os.environ["KAGGLE_DATASET_REMOTE_NAME"],
            # None unless WHEN is set: each publish then stamps its own time (#216)
            when=when,
        ),
        short_term_db_target=output_short_term_destination_from_env(
            os.environ.get("OUTPUT_DESTINATION", "mongo")
        ),
        limit=limit,
        when_date=when,
        re_download_unparsed=re_download_unparsed,
        file_name_regex=file_name_regex,
    )

    # Mark the start with the version, so the dashboard shows each deploy
    # (FETCHER_VERSION is the image tag, baked into the image at build time)
    publisher.heartbeat.log_fetcher_start(os.environ.get("FETCHER_VERSION") or "unknown")

    # Check health every minute into health_status.json, and exit when nothing
    # has made progress for FETCHER_STALL_EXIT_MINUTES, so Docker restarts a
    # hung fetcher (#192)
    publisher.heartbeat.start_health_monitor()

    # self execute operations if OPERATION is set
    operations = os.environ.get("OPERATION", "")
    if operations != "":
        Logger.info(f"Executing operations: {operations}")
        # Non-zero when any operation failed, so `docker compose up
        # --exit-code-from` and the job fail instead of staying green (#122).
        failed = publisher._execute_operations(operations)
        sys.exit(1 if failed else 0)
    else:
        Logger.info(f"Running publisher")
        publisher.run(
            second_to_wait_between_opreation=second_to_wait_between_opreation,
            second_to_wait_after_final_operations=second_to_wait_after_final_operations,
            should_execute_final_operations=os.environ.get(
                "EXEC_FINAL_OPERATIONS_CONDITION", "EOD"
            ),
            should_stop_dag=os.environ.get("STOP_DAG_CONDITION", "NEVER"),
            # Without a short-term database the cycle skips api_update (#261)
            operations=loop_operations_from_env(),
            final_operations="publishing,clean_all_source_data",
        )
