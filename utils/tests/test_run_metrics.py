"""Each operation's last success and failure, as a Prometheus textfile (#213)."""

import json

from utils.run_metrics import record_health, record_operation_result


def _prom(tmp_path):
    return (tmp_path / "metrics" / "fetcher.prom").read_text(encoding="utf-8")


def test_success_and_failure_are_written_per_operation(tmp_path):
    record_operation_result(str(tmp_path), "scraping", True, when=100)
    record_operation_result(str(tmp_path), "publishing", False, when=200)

    text = _prom(tmp_path)
    assert (
        'fetcher_operation_last_success_timestamp_seconds{operation="scraping"} 100'
        in text
    )
    assert (
        'fetcher_operation_last_failure_timestamp_seconds{operation="publishing"} 200'
        in text
    )
    assert "# TYPE fetcher_operation_last_success_timestamp_seconds gauge" in text


def test_a_new_result_keeps_the_other_values(tmp_path):
    record_operation_result(str(tmp_path), "scraping", True, when=100)
    record_operation_result(str(tmp_path), "scraping", False, when=150)
    record_operation_result(str(tmp_path), "scraping", True, when=300)

    text = _prom(tmp_path)
    assert 'last_success_timestamp_seconds{operation="scraping"} 300' in text
    assert 'last_failure_timestamp_seconds{operation="scraping"} 150' in text


def test_a_broken_state_file_starts_over_and_never_raises(tmp_path):
    (tmp_path / "metrics").mkdir()
    (tmp_path / "metrics" / "fetcher_operations.json").write_text("{bad", "utf-8")
    record_operation_result(str(tmp_path), "scraping", True, when=1)
    state = json.loads(
        (tmp_path / "metrics" / "fetcher_operations.json").read_text("utf-8")
    )
    assert state == {"scraping": {"success": 1}}


def test_an_unwritable_folder_never_raises(tmp_path):
    blocker = tmp_path / "file"
    blocker.write_text("x", "utf-8")
    # app_folder is a file: the metrics folder can't be made.
    record_operation_result(str(blocker), "scraping", True)


def test_health_is_written_for_grafana(tmp_path):
    record_health(str(tmp_path), healthy=False, when=1764800000)
    text = (tmp_path / "metrics" / "fetcher_health.prom").read_text(encoding="utf-8")
    assert "fetcher_healthy 0\n" in text
    assert "fetcher_health_checked_timestamp_seconds 1764800000\n" in text
