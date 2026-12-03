"""Persist mode runs each iteration in a fresh process and alerts only when an
operation's state changes (#212)."""

import json
import os
import signal
import sys
import textwrap
import threading
import time
from unittest.mock import Mock, patch

import pytest

from publishers.dag_simulator import SupermarketDataPublisher
from utils.alerts import OperationStateAlerts
from utils.signals import exit_cleanly_on_sigterm


# --- alerts on state change ---------------------------------------------------


def test_alerts_once_when_failing_and_once_when_recovered(tmp_path):
    sent = []
    alerts = OperationStateAlerts(str(tmp_path), send=sent.append)

    alerts.record({"scraping": None, "api_update": "ConnectionError"})
    alerts.record({"scraping": None, "api_update": "ConnectionError"})
    alerts.record({"scraping": None, "api_update": None})

    assert len(sent) == 2
    assert "'api_update' is failing (ConnectionError)" in sent[0]
    assert "'api_update' recovered" in sent[1]


def test_alert_state_survives_a_restart(tmp_path):
    sent = []
    OperationStateAlerts(str(tmp_path), send=sent.append).record(
        {"publishing": "HTTPError"}
    )
    # A new process: the same failure is not news, the recovery is.
    restarted = OperationStateAlerts(str(tmp_path), send=sent.append)
    restarted.record({"publishing": "HTTPError"})
    restarted.record({"publishing": None})

    assert len(sent) == 2
    assert "recovered" in sent[1]


def test_success_after_a_fresh_start_sends_nothing(tmp_path):
    sent = []
    OperationStateAlerts(str(tmp_path), send=sent.append).record({"scraping": None})
    assert not sent


def test_unreadable_alert_state_starts_fresh(tmp_path):
    (tmp_path / "operation_alert_state.json").write_text("{broken", encoding="utf-8")
    sent = []
    OperationStateAlerts(str(tmp_path), send=sent.append).record({"scraping": "E"})
    assert len(sent) == 1


# --- iterations in a child process ------------------------------------------


@pytest.fixture
def publisher(tmp_path):
    instance = SupermarketDataPublisher(
        long_term_db_target=Mock(),
        short_term_db_target=Mock(),
        app_folder=str(tmp_path),
    )
    with patch.object(SupermarketDataPublisher, "_check_tz", lambda self: None):
        yield instance


def _child(script):
    """A child command that runs `script` with HEARTBEAT set to the file path."""
    return [sys.executable, "-c", textwrap.dedent(script)]


def _fake_child_writing(publisher, results, exit_code=0):
    """A child that writes `results` ({operation: status}) to the heartbeat."""
    operations = {
        op: {
            "status": status,
            "error_type": "ValueError" if status == "failed" else None,
        }
        for op, status in results.items()
    }
    heartbeat = {"last_update": "2026-12-03T00:00:00", "operations": operations}
    return _child(
        f"""
        import json, sys
        with open({publisher.heartbeat.heartbeat_path!r}, "w") as f:
            json.dump({heartbeat!r}, f)
        sys.exit({exit_code})
        """
    )


def test_child_results_are_read_from_the_heartbeat(publisher):
    publisher.iteration_command = _fake_child_writing(
        publisher, {"scraping": "success", "converting": "failed"}, exit_code=1
    )
    failed, results = publisher._execute_in_subprocess("scraping,converting")
    assert failed == ["converting"]
    assert results == {"scraping": None, "converting": "ValueError"}


def test_operations_a_killed_child_never_finished_count_as_failed(publisher):
    # The child finished scraping, then was OOM-killed during converting.
    publisher.iteration_command = _fake_child_writing(
        publisher, {"scraping": "success"}, exit_code=137
    )
    failed, results = publisher._execute_in_subprocess("scraping,converting")
    assert failed == ["converting"]
    assert results["converting"] == "ExitCode137"


def test_last_iterations_results_are_not_read_as_the_new_one(publisher):
    # A finished earlier iteration left "success" in the heartbeat...
    publisher.heartbeat.start_operation("scraping")
    publisher.heartbeat.complete_operation("scraping", success=True)
    # ...and the new child dies before writing anything.
    publisher.iteration_command = _child("import sys; sys.exit(1)")
    failed, _ = publisher._execute_in_subprocess("scraping")
    assert failed == ["scraping"]


def test_the_child_gets_the_iterations_operations(publisher, tmp_path):
    out = tmp_path / "operation.txt"
    publisher.iteration_command = _child(
        f"""
        import os
        open({str(out)!r}, "w").write(os.environ["OPERATION"])
        """
    )
    publisher._execute_in_subprocess("publishing,clean_all_source_data")
    assert out.read_text() == "publishing,clean_all_source_data"


def test_sigterm_is_passed_to_the_child_and_waited_for(publisher, tmp_path):
    marker = tmp_path / "child-got-sigterm"
    publisher.iteration_command = _child(
        f"""
        import signal, sys, time
        def stop(signum, frame):
            open({str(marker)!r}, "w").write("yes")
            sys.exit(143)
        signal.signal(signal.SIGTERM, stop)
        print("ready", flush=True)
        time.sleep(30)
        """
    )
    previous = signal.getsignal(signal.SIGTERM)
    exit_cleanly_on_sigterm()
    try:
        timer = threading.Timer(1.5, os.kill, (os.getpid(), signal.SIGTERM))
        timer.start()
        started = time.monotonic()
        with pytest.raises(SystemExit):
            publisher._execute_in_subprocess("scraping")
        timer.join()
    finally:
        signal.signal(signal.SIGTERM, previous)
    assert marker.read_text() == "yes"
    assert time.monotonic() - started < 20


def test_iteration_records_alerts(publisher, tmp_path):
    sent = []
    publisher.alerts = OperationStateAlerts(str(tmp_path), send=sent.append)
    publisher.iteration_command = _fake_child_writing(
        publisher, {"api_update": "failed"}, exit_code=1
    )
    publisher._execute_iteration("api_update")
    assert len(sent) == 1
    with open(tmp_path / "operation_alert_state.json", encoding="utf-8") as f:
        assert json.load(f)["api_update"]["status"] == "failed"


def test_in_process_iteration_records_alerts_too(publisher, tmp_path):
    sent = []
    publisher.alerts = OperationStateAlerts(str(tmp_path), send=sent.append)

    def execute(operation):
        raise KeyError("boom")

    publisher._execute_single_operation = execute
    publisher._execute_iteration("scraping")
    assert sent == ["🔴 Operation 'scraping' is failing (KeyError)."]


def test_each_run_gets_a_run_id(publisher, tmp_path):
    out = tmp_path / "run_id.txt"
    publisher.iteration_command = _child(
        f"""
        import os
        open({str(out)!r}, "w").write(os.environ["RUN_ID"])
        """
    )
    publisher._execute_in_subprocess("scraping")
    assert len(out.read_text()) == len("20261203T231700")


def test_operation_results_reach_the_metrics_file(publisher, tmp_path):
    publisher._execute_single_operation = lambda operation: None
    publisher._execute_operations("scraping")
    text = (tmp_path / "metrics" / "fetcher.prom").read_text(encoding="utf-8")
    assert 'last_success_timestamp_seconds{operation="scraping"}' in text
