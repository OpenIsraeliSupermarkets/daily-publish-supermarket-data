"""Every step is safe to stop, and a publish is tracked on disk (#211).

- A SIGTERM exits at once, in any operation: each step is safe to kill (the
  scraper writes dumps atomically, the parser journals its CSV appends).
- The source data is cleaned only after the Kaggle upload returned OK. A
  failed or cut publish keeps the data and runs again.
- The day of the last finished upload is kept on disk, so a restart after
  midnight still publishes that day, once.
"""

import datetime
import json
import os
import signal
from unittest.mock import Mock, patch

import pytest

from managers.long_term_database_manager import LongTermDatasetManager
from publishers.dag_simulator import SupermarketDataPublisher
from utils.publish_state import PublishState
from utils.signals import exit_cleanly_on_sigterm


@pytest.fixture
def publisher(tmp_path):
    """A publisher whose tz check is skipped, with its state in tmp_path."""
    instance = SupermarketDataPublisher(
        long_term_db_target=Mock(),
        short_term_db_target=Mock(),
        app_folder=str(tmp_path),
    )
    with patch.object(SupermarketDataPublisher, "_check_tz", lambda self: None):
        yield instance


@pytest.fixture
def sigterm_exits():
    """Install the process's SIGTERM handler for the test, then restore the old one."""
    previous = signal.getsignal(signal.SIGTERM)
    exit_cleanly_on_sigterm()
    yield
    signal.signal(signal.SIGTERM, previous)


def _send_sigterm():
    os.kill(os.getpid(), signal.SIGTERM)


# --- SIGTERM exits at once ----------------------------------------------------


@pytest.mark.parametrize("operation", ["scraping", "converting", "publishing"])
def test_sigterm_stops_at_once_in_any_operation(publisher, sigterm_exits, operation):
    calls = []

    def execute(op):
        calls.append(op)
        if op == operation:
            _send_sigterm()
            calls.append("not reached")

    publisher._execute_single_operation = execute

    with pytest.raises(SystemExit):
        publisher._execute_operations(f"{operation},clean_all_source_data")

    assert calls == [operation]


# --- clean only after a successful upload ------------------------------------


def test_successful_publish_records_uploaded_then_cleans(publisher):
    order = []
    publisher._upload_to_kaggle = lambda run_id=None: order.append(
        ("upload", PublishState(publisher.app_folder).status())
    )
    publisher._clean_all_source_data = lambda: order.append(
        ("clean", PublishState(publisher.app_folder).status())
    )

    publisher._upload_and_clean()

    # The state says "uploading" during the upload, "uploaded" before the clean.
    assert order == [("upload", "uploading"), ("clean", "uploaded")]


def test_failed_upload_keeps_the_data_and_the_state(publisher):
    publisher._upload_to_kaggle = Mock(side_effect=ValueError("Kaggle 500"))
    publisher._clean_all_source_data = Mock()

    with pytest.raises(ValueError):
        publisher._upload_and_clean()

    publisher._clean_all_source_data.assert_not_called()
    assert PublishState(publisher.app_folder).was_cut()


def test_clean_after_a_failed_publish_is_skipped_in_the_dag(publisher):
    calls = []

    def execute(operation):
        calls.append(operation)
        if operation == "publishing":
            raise ValueError("Kaggle 500")

    publisher._execute_single_operation = execute

    failed = publisher.run("publishing,clean_all_source_data")

    assert calls == ["publishing"]
    assert failed == ["publishing"]


def test_clean_after_a_good_publish_still_runs(publisher):
    calls = []
    publisher._execute_single_operation = calls.append
    publisher.run("publishing,clean_all_source_data")
    assert calls == ["publishing", "clean_all_source_data"]


def test_the_run_id_is_in_the_kaggle_version_message():
    manager = LongTermDatasetManager(
        outputs_folder="out",
        long_term_db_target=Mock(),
        scraping_status_folder="s",
        converting_status_folder="c",
        run_id="20261204T001700",
    )
    assert manager._version_message().startswith("Run: 20261204T001700, ")


# --- when the final operations run (EOD) --------------------------------------


def _write_state(publisher, **state):
    with open(PublishState(publisher.app_folder).path, "w", encoding="utf-8") as f:
        json.dump(state, f)


def _eod_at(publisher, now):
    with patch.object(publisher, "_now", return_value=now):
        return publisher._should_execute_final_operations("EOD")


def test_cut_publish_runs_again_at_once(publisher):
    _write_state(publisher, day="2026-12-03", run_id="x", status="uploading")
    publisher.last_execution_time = datetime.datetime(2026, 12, 3, 12, 0)
    assert _eod_at(publisher, datetime.datetime(2026, 12, 3, 12, 30))


def test_restart_after_midnight_still_publishes(publisher):
    _write_state(publisher, day="2026-12-02", run_id="x", status="uploaded")
    publisher.last_execution_time = datetime.datetime(2026, 12, 3, 0, 20)
    assert _eod_at(publisher, datetime.datetime(2026, 12, 3, 0, 50))


def test_no_second_publish_on_the_same_day(publisher):
    _write_state(publisher, day="2026-12-03", run_id="x", status="uploaded")
    publisher.last_execution_time = datetime.datetime(2026, 12, 2, 23, 50)
    assert not _eod_at(publisher, datetime.datetime(2026, 12, 3, 12, 0))


def test_fresh_install_waits_for_midnight(publisher):
    # No state file: the first iteration of the day must not publish.
    publisher.last_execution_time = datetime.datetime(2026, 12, 3, 12, 0)
    assert not _eod_at(publisher, datetime.datetime(2026, 12, 3, 12, 30))
    # The iteration that crosses midnight does.
    publisher.last_execution_time = datetime.datetime(2026, 12, 3, 23, 50)
    assert _eod_at(publisher, datetime.datetime(2026, 12, 4, 0, 20))


def test_unreadable_state_counts_as_none(publisher):
    with open(PublishState(publisher.app_folder).path, "w", encoding="utf-8") as f:
        f.write("{half a fi")
    state = PublishState(publisher.app_folder)
    assert state.read() is None
    assert not state.was_cut()
    assert state.last_uploaded_day() is None


def test_a_good_publish_records_the_day(publisher):
    publisher._upload_to_kaggle = lambda run_id=None: None
    publisher._clean_all_source_data = lambda: None
    with patch(
        "publishers.base_publisher.now",
        return_value=datetime.datetime(2026, 12, 4, 0, 40),
    ):
        publisher._upload_and_clean()
    state = PublishState(publisher.app_folder)
    assert state.status() == "uploaded"
    assert state.last_uploaded_day() == datetime.date(2026, 12, 4)
