"""One look at the fetcher's progress, from the health files it writes (#204).

local_test.sh runs it in persistent mode, inside the data-fetcher container,
through its `wait_until` helper, until the loop has published and cleaned up.
It reads the same report healthcheck.py reads (HealthMonitor.read_report).

Exit codes:
    0: publishing and clean_all_source_data both succeeded (done)
    1: not there yet (keep waiting)
    2: the fetcher reports unhealthy (stop waiting, it failed)
"""

import json
import os
import sys

# Run as `python system_tests/fetcher_published.py`: make the repo importable.
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

FINAL_OPERATIONS = ("publishing", "clean_all_source_data")

DONE, WAITING, FAILED = 0, 1, 2


def published_state(report: dict) -> int:
    """DONE, WAITING or FAILED for one health report."""
    # Step 1: the monitor hasn't written its first verdict yet.
    if not report.get("checked_at"):
        return WAITING

    # Step 2: unhealthy covers a failed operation (its `error_type` is in
    # `operations`) and a fetcher that stopped making progress.
    if not report.get("healthy"):
        return FAILED

    # Step 3: done once both final operations succeeded.
    operations = report.get("operations") or {}
    if all(
        (operations.get(op) or {}).get("status") == "success" for op in FINAL_OPERATIONS
    ):
        return DONE
    return WAITING


def main() -> int:
    """Read the report once, print it, and exit with the state."""
    # pylint: disable=import-outside-toplevel
    from utils.heartbeat import HEALTH_STATUS_MAX_AGE_SECONDS, HealthMonitor

    report = HealthMonitor.read_report(
        os.environ.get("APP_DATA_PATH", "app_data"), HEALTH_STATUS_MAX_AGE_SECONDS
    )
    print(
        f"fetcher: healthy={report.get('healthy')} "
        f"current_operation={report.get('current_operation')}"
    )
    state = published_state(report)
    if state == FAILED:
        print(json.dumps(report, indent=2, ensure_ascii=False, default=str))
    return state


if __name__ == "__main__":
    sys.exit(main())
