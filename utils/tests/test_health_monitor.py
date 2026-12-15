"""The health monitor writes the health status for healthcheck.py and exits the
fetcher when nothing has made progress for too long (#192)."""

import json
import os
from datetime import datetime, timedelta

import pytest

from utils.heartbeat import (
    HealthMonitor,
    HeartbeatManager,
    health_metrics_text,
    stall_exit_minutes_from_env,
)


def _write(path, data):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        json.dump(data, f)


def _heartbeat(app_data, last_update, operation="scraping", status="running"):
    _write(
        os.path.join(app_data, "heartbeat.json"),
        {
            "last_update": last_update.isoformat(),
            "current_operation": operation,
            "operations": {
                operation: {"status": status, "started_at": last_update.isoformat()}
            },
        },
    )


def _status(app_data, folder, last_modified):
    _write(
        os.path.join(app_data, folder, "status.json"),
        {"events": [], "_metadata": {"last_modified": last_modified.isoformat()}},
    )


def _monitor(app_data, stall_minutes=120, started_minutes_ago=600):
    """A monitor that records exits instead of exiting, started long ago so
    only the files decide."""
    exits = []
    monitor = HealthMonitor(
        str(app_data),
        max_age_seconds=3600,
        stall_exit_minutes=stall_minutes,
        exit_process=exits.append,
    )
    monitor.started_at = datetime.now().astimezone() - timedelta(
        minutes=started_minutes_ago
    )
    return monitor, exits


def _health_status(app_data):
    with open(os.path.join(app_data, "health_status.json"), encoding="utf-8") as f:
        return json.load(f)


# Exiting on a stall


def test_a_stale_heartbeat_exits_the_process(tmp_path):
    _heartbeat(tmp_path, datetime.now() - timedelta(minutes=200))
    monitor, exits = _monitor(tmp_path)

    assert monitor.check_once()
    assert exits == [1]
    assert _health_status(tmp_path)["healthy"] is False


def test_a_recent_heartbeat_does_not_exit(tmp_path):
    _heartbeat(tmp_path, datetime.now() - timedelta(minutes=10))
    monitor, exits = _monitor(tmp_path)

    assert not monitor.check_once()
    assert exits == []
    assert _health_status(tmp_path)["healthy"] is True


def test_a_recent_status_file_counts_as_progress(tmp_path):
    _heartbeat(tmp_path, datetime.now() - timedelta(minutes=200))
    _status(tmp_path, "converting_status", datetime.now() - timedelta(minutes=5))
    monitor, exits = _monitor(tmp_path)

    assert not monitor.check_once()
    assert exits == []


def test_a_failed_operation_is_unhealthy_but_does_not_exit(tmp_path):
    _heartbeat(tmp_path, datetime.now() - timedelta(minutes=10), "publishing", "failed")
    monitor, exits = _monitor(tmp_path)

    assert not monitor.check_once()
    assert exits == []
    assert _health_status(tmp_path)["healthy"] is False


def test_an_old_heartbeat_from_before_the_start_does_not_exit(tmp_path):
    # Left by an earlier container; this process started 5 minutes ago.
    _heartbeat(tmp_path, datetime.now() - timedelta(days=2))
    monitor, exits = _monitor(tmp_path, started_minutes_ago=5)

    assert not monitor.check_once()
    assert exits == []


def test_zero_writes_the_status_but_never_exits(tmp_path):
    _heartbeat(tmp_path, datetime.now() - timedelta(minutes=200))
    monitor, exits = _monitor(tmp_path, stall_minutes=0)

    assert not monitor.check_once()
    assert exits == []
    assert _health_status(tmp_path)["healthy"] is False


# Reading the status in healthcheck.py


def test_healthcheck_reads_the_monitor_result(tmp_path):
    _heartbeat(tmp_path, datetime.now() - timedelta(minutes=10))
    monitor, _ = _monitor(tmp_path)
    monitor.check_once()

    healthy, _ = HealthMonitor.read_status(str(tmp_path), max_age_seconds=300)
    assert healthy


def test_healthcheck_is_unhealthy_without_a_status_file(tmp_path):
    healthy, message = HealthMonitor.read_status(str(tmp_path), max_age_seconds=300)
    assert not healthy
    assert "No readable health status" in message


def test_healthcheck_is_unhealthy_when_the_monitor_stopped_writing(tmp_path):
    _write(
        os.path.join(tmp_path, "health_status.json"),
        {
            "healthy": True,
            "message": "Healthy",
            "checked_at": (
                datetime.now().astimezone() - timedelta(minutes=10)
            ).isoformat(),
        },
    )
    healthy, message = HealthMonitor.read_status(str(tmp_path), max_age_seconds=300)
    assert not healthy
    assert "not updated" in message


# The setting


@pytest.mark.parametrize(
    "value, expected", [(None, 120), ("", 120), ("0", 0), ("45", 45)]
)
def test_the_stall_minutes_come_from_the_environment(monkeypatch, value, expected):
    if value is None:
        monkeypatch.delenv("FETCHER_STALL_EXIT_MINUTES", raising=False)
    else:
        monkeypatch.setenv("FETCHER_STALL_EXIT_MINUTES", value)
    assert stall_exit_minutes_from_env() == expected


@pytest.mark.parametrize("value", ["soon", "-1"])
def test_a_bad_stall_minutes_value_is_refused(monkeypatch, value):
    monkeypatch.setenv("FETCHER_STALL_EXIT_MINUTES", value)
    with pytest.raises(ValueError):
        stall_exit_minutes_from_env()


# The report healthcheck.py and the system test read (#204)


def _monitor_status(app_data, healthy=True, message="Healthy", age_seconds=0):
    """health_status.json as the monitor writes it, age_seconds ago."""
    checked_at = datetime.now().astimezone() - timedelta(seconds=age_seconds)
    _write(
        os.path.join(app_data, "health_status.json"),
        {"healthy": healthy, "message": message, "checked_at": checked_at.isoformat()},
    )


def test_report_has_the_verdict_and_the_operations(tmp_path):
    _heartbeat(tmp_path, datetime.now(), operation="publishing", status="success")
    _monitor_status(tmp_path)

    report = HealthMonitor.read_report(str(tmp_path), max_age_seconds=300)

    assert report["healthy"]
    assert report["message"] == "Healthy"
    assert report["checked_at"]
    assert report["current_operation"] == "publishing"
    assert report["operations"]["publishing"]["status"] == "success"


def test_report_without_files_is_unhealthy_and_unchecked(tmp_path):
    report = HealthMonitor.read_report(str(tmp_path), max_age_seconds=300)

    assert not report["healthy"]
    assert "No readable health status" in report["message"]
    assert report["checked_at"] is None
    assert report["operations"] == {}


def test_report_of_a_failed_operation_carries_its_error(tmp_path):
    # The monitor turns a failed operation into unhealthy with its error.
    _heartbeat(tmp_path, datetime.now(), operation="publishing", status="failed")
    _monitor_status(
        tmp_path, healthy=False, message="Operations failed: publishing. Errors: 429"
    )

    report = HealthMonitor.read_report(str(tmp_path), max_age_seconds=300)

    assert not report["healthy"]
    assert "429" in report["message"]
    assert report["operations"]["publishing"]["status"] == "failed"


def test_report_of_a_stale_status_is_unhealthy_but_keeps_the_operations(tmp_path):
    # Prod between scrapes: the fetcher exited, its last operations stay readable.
    _heartbeat(tmp_path, datetime.now(), operation="scraping", status="success")
    _monitor_status(tmp_path, age_seconds=900)

    report = HealthMonitor.read_report(str(tmp_path), max_age_seconds=300)

    assert not report["healthy"]
    assert "not updated" in report["message"]
    assert report["operations"]["scraping"]["status"] == "success"


def test_read_status_gives_the_report_verdict(tmp_path):
    _monitor_status(tmp_path, healthy=False, message="No progress for 4000s")

    report = HealthMonitor.read_report(str(tmp_path), max_age_seconds=300)
    healthy, message = HealthMonitor.read_status(str(tmp_path), max_age_seconds=300)

    assert (healthy, message) == (report["healthy"], report["message"])


# The health as metrics, for Alloy and Grafana


def _metrics(app_data):
    with open(os.path.join(app_data, "fetcher_health.prom"), encoding="utf-8") as f:
        return f.read()


def test_each_check_writes_the_health_metrics(tmp_path):
    _heartbeat(tmp_path, datetime.now())
    monitor, _ = _monitor(tmp_path)

    monitor.check_once()

    text = _metrics(tmp_path)
    assert "fetcher_healthy 1\n" in text
    assert "fetcher_health_checked_timestamp_seconds " in text
    assert 'fetcher_operation_failed{operation="scraping"} 0' in text
    assert not os.path.exists(os.path.join(tmp_path, "fetcher_health.prom.tmp"))


def test_a_failed_operation_shows_in_the_metrics(tmp_path):
    _heartbeat(tmp_path, datetime.now(), operation="publishing", status="failed")
    monitor, _ = _monitor(tmp_path)

    monitor.check_once()

    text = _metrics(tmp_path)
    assert "fetcher_healthy 0\n" in text
    assert 'fetcher_operation_failed{operation="publishing"} 1' in text


def test_metrics_give_when_each_operation_last_succeeded():
    done = datetime(2026, 12, 13, 9, 0).astimezone()
    text = health_metrics_text(
        True,
        12.4,
        1_800_000_000,
        {"scraping": {"status": "running"}, 'odd"name': {"status": "failed"}},
        {"publishing": done.isoformat(), "broken": "not a date"},
    )

    assert "fetcher_idle_seconds 12\n" in text
    assert "fetcher_health_checked_timestamp_seconds 1800000000\n" in text
    assert (
        'fetcher_operation_last_success_timestamp_seconds{operation="publishing"} '
        f"{done.timestamp():.0f}"
    ) in text
    assert 'operation="broken"' not in text
    assert 'fetcher_operation_failed{operation="scraping"} 0' in text
    assert 'fetcher_operation_failed{operation="odd\\"name"} 1' in text
    assert text.endswith("\n")


def test_a_success_still_counts_after_a_restart(tmp_path):
    # The daily publish ended well, then the container restarted.
    manager = HeartbeatManager(os.path.join(tmp_path, "heartbeat.json"))
    manager.reset()
    manager.start_operation("publishing")
    manager.complete_operation("publishing", success=True)
    manager.reset()
    manager.start_operation("scraping")
    monitor, _ = _monitor(tmp_path)

    monitor.check_once()

    text = _metrics(tmp_path)
    assert (
        'fetcher_operation_last_success_timestamp_seconds{operation="publishing"}'
        in text
    )
    assert 'fetcher_operation_failed{operation="publishing"}' not in text


def test_a_failure_keeps_the_last_success(tmp_path):
    manager = HeartbeatManager(os.path.join(tmp_path, "heartbeat.json"))
    manager.start_operation("publishing")
    manager.complete_operation("publishing", success=True)
    manager.start_operation("publishing")
    manager.complete_operation("publishing", success=False, error="429")
    monitor, _ = _monitor(tmp_path)

    monitor.check_once()

    text = _metrics(tmp_path)
    assert 'fetcher_operation_failed{operation="publishing"} 1' in text
    assert 'last_success_timestamp_seconds{operation="publishing"}' in text


def test_without_a_heartbeat_the_metrics_still_have_the_verdict(tmp_path):
    monitor, _ = _monitor(tmp_path)

    monitor.check_once()

    text = _metrics(tmp_path)
    assert "fetcher_healthy 0\n" in text
    assert "fetcher_operation_failed" not in text


def test_completed_operation_logs_task_start_and_duration(tmp_path, monkeypatch):
    """The completed-operation log line carries task, started_at and
    duration_seconds, for the dashboard's "Current job" chart."""
    from utils import heartbeat as hb

    lines = []
    monkeypatch.setattr(hb.Logger, "info", lambda msg, *a, **k: lines.append(msg))
    manager = HeartbeatManager(os.path.join(tmp_path, "heartbeat.json"))
    manager.start_operation("converting")
    manager.complete_operation("converting", success=True)
    done = [line for line in lines if "Completed operation 'converting'" in line]
    assert done, lines
    assert " with status 'success' task=parser started_at=" in done[0]
    assert " duration_seconds=" in done[0]


def test_completion_fields_skip_unreadable_times():
    """A heartbeat entry without readable times adds nothing to the line."""
    from utils.heartbeat import completion_fields

    assert completion_fields({"started_at": None, "completed_at": None}) == ""
    assert completion_fields({}) == ""


def test_a_running_operation_is_logged_and_reported(tmp_path, monkeypatch):
    """While an operation runs, the monitor logs it with how long it has run,
    and reports when it started, for "Current job" and "Running now"."""
    from utils import heartbeat as hb

    lines = []
    monkeypatch.setattr(hb.Logger, "info", lambda msg, *a, **k: lines.append(msg))
    started = datetime.now().astimezone() - timedelta(minutes=10)
    _heartbeat(tmp_path, started, operation="converting")
    monitor, _ = _monitor(tmp_path)

    monitor.check_once()

    running = [line for line in lines if "Running operation 'converting'" in line]
    assert running, lines
    assert " task=parser started_at=" in running[0]
    seconds = float(running[0].rsplit("duration_seconds=", 1)[1])
    assert 590 <= seconds <= 610
    text = _metrics(tmp_path)
    assert (
        'fetcher_running_operation_started_timestamp_seconds{operation="converting",'
        f'task="parser"}} {started.timestamp():.0f}'
    ) in text
    assert (
        "fetcher_process_started_timestamp_seconds "
        f"{monitor.started_at.timestamp():.0f}\n"
    ) in text


def test_nothing_running_logs_and_reports_no_running_operation(tmp_path, monkeypatch):
    from utils import heartbeat as hb

    lines = []
    monkeypatch.setattr(hb.Logger, "info", lambda msg, *a, **k: lines.append(msg))
    _heartbeat(tmp_path, datetime.now().astimezone(), status="success")
    monitor, _ = _monitor(tmp_path)

    monitor.check_once()

    assert not [line for line in lines if "Running operation" in line]
    text = _metrics(tmp_path)
    assert "fetcher_running_operation" not in text
    assert "fetcher_process_started_timestamp_seconds " in text


def test_started_operation_logs_task_and_start(tmp_path, monkeypatch):
    from utils import heartbeat as hb

    lines = []
    monkeypatch.setattr(hb.Logger, "info", lambda msg, *a, **k: lines.append(msg))
    manager = HeartbeatManager(os.path.join(tmp_path, "heartbeat.json"))
    manager.start_operation("publishing")
    begun = [line for line in lines if "Started operation 'publishing'" in line]
    assert begun, lines
    assert " task=publish started_at=" in begun[0]
    assert " duration_seconds=0.0" in begun[0]


# The last start: clean, or cut in the middle of an operation


def _start_after(tmp_path, cut_in=None):
    """One process runs scraping, then stops in ``cut_in`` (or between
    operations); a new process starts."""
    path = os.path.join(tmp_path, "heartbeat.json")
    manager = HeartbeatManager(path)
    manager.reset()
    manager.start_operation("scraping")
    manager.complete_operation("scraping", success=True)
    if cut_in:
        manager.start_operation(cut_in)
    HeartbeatManager(path).reset()


def test_a_start_after_a_cut_names_the_operation_in_the_metrics(tmp_path):
    _start_after(tmp_path, cut_in="converting")
    monitor, _ = _monitor(tmp_path)

    monitor.check_once()

    text = _metrics(tmp_path)
    assert "fetcher_last_start_clean 0\n" in text
    assert (
        'fetcher_last_start_cut_operation{operation="converting",task="parser"} 1'
        in text
    )


def test_a_start_after_a_stop_between_operations_is_clean(tmp_path):
    _start_after(tmp_path)
    monitor, _ = _monitor(tmp_path)

    monitor.check_once()

    text = _metrics(tmp_path)
    assert "fetcher_last_start_clean 1\n" in text
    assert "fetcher_last_start_cut_operation" not in text


def test_the_last_start_stays_clean_or_cut_until_the_next_start(tmp_path):
    _start_after(tmp_path, cut_in="publishing")
    manager = HeartbeatManager(os.path.join(tmp_path, "heartbeat.json"))
    manager.start_operation("publishing")
    manager.complete_operation("publishing", success=True)
    monitor, _ = _monitor(tmp_path)

    monitor.check_once()

    assert "fetcher_last_start_clean 0\n" in _metrics(tmp_path)


def test_without_a_last_start_there_is_no_clean_metric():
    text = health_metrics_text(True, 0, 0, {})
    assert "fetcher_last_start" not in text


def test_the_metrics_name_the_running_version(tmp_path, monkeypatch):
    monkeypatch.setenv("FETCHER_VERSION", "v0.0.56")
    _start_after(tmp_path)
    monitor, _ = _monitor(tmp_path)

    monitor.check_once()

    assert 'fetcher_build_info{version="v0.0.56"} 1\n' in _metrics(tmp_path)


def test_without_a_version_variable_the_version_reads_unknown(tmp_path, monkeypatch):
    monkeypatch.delenv("FETCHER_VERSION", raising=False)
    _start_after(tmp_path)
    monitor, _ = _monitor(tmp_path)

    monitor.check_once()

    assert 'fetcher_build_info{version="unknown"} 1\n' in _metrics(tmp_path)
