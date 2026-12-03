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
from utils import now
from utils import Logger, exit_cleanly_on_sigterm, use_forkserver
from utils.alerts import OperationStateAlerts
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


def _flag_from_env(name, default):
    """A true/false setting from the environment; unset or empty is `default`."""
    raw = os.environ.get(name, "").strip().lower()
    if raw == "":
        return default
    return raw in ("1", "true", "yes")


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


if __name__ == "__main__":
    exit_cleanly_on_sigterm()
    use_forkserver()

    # Allow providing when from environment variable, otherwise use current time
    when_str = os.environ.get("WHEN", None)
    when = None
    if when_str:
        # Parse the datetime string from environment variable
        when = datetime.datetime.fromisoformat(when_str.replace("Z", "+00:00"))
        if when.tzinfo is None:
            # If no timezone info, assume Jerusalem timezone
            import pytz

            when = pytz.timezone("Asia/Jerusalem").localize(when)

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
            when=when if when else now(),
        ),
        short_term_db_target=output_short_term_destination_from_env(
            os.environ.get("OUTPUT_DESTINATION", "mongo")
        ),
        limit=limit,
        when_date=when,
        re_download_unparsed=re_download_unparsed,
        file_name_regex=file_name_regex,
    )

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
        # Persist mode (#212): each iteration runs as a fresh one-shot
        # main.py, so its memory is freed when it ends, and Discord hears
        # about an operation only when it starts failing or recovers. Set
        # DISCORD_LOG_LEVEL=CRITICAL so per-run errors don't reach it too.
        if _flag_from_env("RUN_ITERATIONS_IN_SUBPROCESS", True):
            publisher.iteration_command = [sys.executable, os.path.abspath(__file__)]
        if _flag_from_env("ALERT_ON_STATE_CHANGE", True):
            publisher.alerts = OperationStateAlerts(os.environ["APP_DATA_PATH"])
        publisher.run(
            second_to_wait_between_opreation=second_to_wait_between_opreation,
            second_to_wait_after_final_operations=second_to_wait_after_final_operations,
            should_execute_final_operations=os.environ.get(
                "EXEC_FINAL_OPERATIONS_CONDITION", "EOD"
            ),
            should_stop_dag=os.environ.get("STOP_DAG_CONDITION", "NEVER"),
            operations="scraping,converting,api_update,clean_dump_files",
            final_operations="publishing,clean_all_source_data",
        )
