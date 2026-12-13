"""The system test's check of the fetcher's health report (#204)."""

from system_tests.fetcher_published import DONE, FAILED, WAITING, published_state


def _report(operations, healthy=True, checked_at="2026-11-28T15:00:00+02:00"):
    return {
        "healthy": healthy,
        "message": "",
        "checked_at": checked_at,
        "current_operation": None,
        "operations": {op: {"status": s} for op, s in operations.items()},
    }


def test_done_when_both_final_operations_succeeded():
    report = _report({"publishing": "success", "clean_all_source_data": "success"})
    assert published_state(report) == DONE


def test_waiting_while_cleanup_runs():
    report = _report({"publishing": "success", "clean_all_source_data": "running"})
    assert published_state(report) == WAITING


def test_waiting_before_the_monitor_wrote():
    assert published_state(_report({}, healthy=False, checked_at=None)) == WAITING


def test_failed_when_the_fetcher_is_unhealthy():
    assert published_state(_report({"publishing": "failed"}, healthy=False)) == FAILED
