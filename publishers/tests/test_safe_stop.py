"""A stop or a restart never breaks a run (#211).

- A SIGTERM during an upload or its cleanup waits until it ends; during any
  other operation it stops at once, as before.
- The day the final operations last ran is kept on disk, so a restart after
  midnight still publishes that day.
"""

import datetime
import json
import os
import signal
from unittest.mock import Mock, patch

import pytest

from publishers.dag_simulator import SupermarketDataPublisher
from utils.signals import defer_sigterm, exit_cleanly_on_sigterm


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


def _heartbeat(publisher):
    with open(publisher.heartbeat.heartbeat_path, encoding="utf-8") as f:
        return json.load(f)


# --- SIGTERM ---------------------------------------------------------------


def test_defer_sigterm_finishes_the_block_then_exits(sigterm_exits):
    done = []
    with pytest.raises(SystemExit) as exit_info:
        with defer_sigterm("test"):
            _send_sigterm()
            done.append("rest of the block")
    assert done == ["rest of the block"]
    assert exit_info.value.code == 128 + signal.SIGTERM


def test_defer_sigterm_without_a_signal_changes_nothing(sigterm_exits):
    with defer_sigterm("test"):
        pass
    # The usual handler is back: a SIGTERM now exits at once.
    with pytest.raises(SystemExit):
        _send_sigterm()


def test_sigterm_during_publishing_waits_for_it_and_records_it(
    publisher, sigterm_exits
):
    calls = []

    def execute(operation):
        calls.append(operation)
        if operation == "publishing":
            _send_sigterm()
            calls.append("publishing finished")

    publisher._execute_single_operation = execute

    with pytest.raises(SystemExit):
        publisher._execute_operations("publishing,clean_all_source_data")

    # Publishing ran to the end and is in the heartbeat; nothing after it ran.
    assert calls == ["publishing", "publishing finished"]
    assert _heartbeat(publisher)["operations"]["publishing"]["status"] == "success"


def test_sigterm_during_scraping_stops_at_once(publisher, sigterm_exits):
    calls = []

    def execute(operation):
        calls.append(operation)
        if operation == "scraping":
            _send_sigterm()
            calls.append("scraping finished")

    publisher._execute_single_operation = execute

    with pytest.raises(SystemExit):
        publisher._execute_operations("scraping,converting")

    assert calls == ["scraping"]


# --- final operations after a restart ---------------------------------------


def _write_state(publisher, day):
    with open(publisher._final_operations_state_path(), "w", encoding="utf-8") as f:
        json.dump({"last_date": day.isoformat()}, f)


def test_restart_after_midnight_still_publishes(publisher):
    # Restarted on Dec 3; the final operations last ran on Dec 2.
    _write_state(publisher, datetime.date(2026, 12, 2))
    publisher.last_execution_time = datetime.datetime(2026, 12, 3, 0, 20)
    with patch.object(
        publisher, "_now", return_value=datetime.datetime(2026, 12, 3, 0, 50)
    ):
        assert publisher._should_execute_final_operations("EOD")


def test_no_second_publish_on_the_same_day(publisher):
    _write_state(publisher, datetime.date(2026, 12, 3))
    publisher.last_execution_time = datetime.datetime(2026, 12, 2, 23, 50)
    with patch.object(
        publisher, "_now", return_value=datetime.datetime(2026, 12, 3, 12, 0)
    ):
        assert not publisher._should_execute_final_operations("EOD")


def test_fresh_install_waits_for_midnight(publisher):
    # No state file: the first iteration of the day must not publish.
    publisher.last_execution_time = datetime.datetime(2026, 12, 3, 12, 0)
    with patch.object(
        publisher, "_now", return_value=datetime.datetime(2026, 12, 3, 12, 30)
    ):
        assert not publisher._should_execute_final_operations("EOD")
    # The iteration that crosses midnight does.
    publisher.last_execution_time = datetime.datetime(2026, 12, 3, 23, 50)
    with patch.object(
        publisher, "_now", return_value=datetime.datetime(2026, 12, 4, 0, 20)
    ):
        assert publisher._should_execute_final_operations("EOD")


def test_unreadable_state_falls_back_to_midnight(publisher):
    with open(publisher._final_operations_state_path(), "w", encoding="utf-8") as f:
        f.write("{half a fi")
    assert publisher._last_final_operations_date() is None


def test_run_records_the_day_of_the_final_operations(publisher):
    publisher._execute_single_operation = lambda operation: None
    times = iter(
        [
            datetime.datetime(2026, 12, 2, 23, 50),  # iteration starts
            datetime.datetime(2026, 12, 3, 0, 20),  # check: crossed midnight
            datetime.datetime(2026, 12, 3, 0, 21),  # final operations start
            datetime.datetime(2026, 12, 3, 0, 40),  # recorded
        ]
    )
    with patch.object(publisher, "_now", side_effect=lambda: next(times)):
        publisher.run(
            operations="scraping",
            final_operations="publishing",
            second_to_wait_between_opreation=0,
            should_execute_final_operations="EOD",
            should_stop_dag="ONCE",
        )
    assert publisher._last_final_operations_date() == datetime.date(2026, 12, 3)
