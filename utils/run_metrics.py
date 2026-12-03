"""When each operation last succeeded and failed, as a Prometheus textfile (#213).

Alloy on home-server reads `app_data/metrics/fetcher.prom` with its node
exporter's textfile collector and sends it to Grafana Cloud, where the
missed-run alerts check it (supermarket-pipeline #154). For example:

    fetcher_operation_last_success_timestamp_seconds{operation="scraping"} 1764800000
    fetcher_operation_last_failure_timestamp_seconds{operation="publishing"} 1764700000

The values are kept in `metrics/fetcher_operations.json` too, so each write
keeps the other operations' values, across restarts.
"""

import json
import os
import time

from utils.logging_config import Logger

METRICS_FOLDER = "metrics"
STATE_FILE = "fetcher_operations.json"
PROM_FILE = "fetcher.prom"


def _write_atomically(path, text):
    tmp_path = path + ".tmp"
    with open(tmp_path, "w", encoding="utf-8") as f:
        f.write(text)
    os.replace(tmp_path, path)


def render(state):
    """The textfile for `state` ({operation: {"success": ts, "failure": ts}})."""
    lines = []
    for kind in ("success", "failure"):
        name = f"fetcher_operation_last_{kind}_timestamp_seconds"
        lines.append(f"# HELP {name} Unix time the operation last ended with {kind}.")
        lines.append(f"# TYPE {name} gauge")
        for operation in sorted(state):
            value = state[operation].get(kind)
            if value is not None:
                lines.append(f'{name}{{operation="{operation}"}} {value:.0f}')
    return "\n".join(lines) + "\n"


def record_operation_result(app_folder, operation, success, when=None):
    """Record that `operation` just ended, and rewrite the textfile.

    Never raises: a metrics problem must not fail the operation itself.
    """
    try:
        # Step 1: read what earlier operations recorded.
        folder = os.path.join(app_folder, METRICS_FOLDER)
        os.makedirs(folder, exist_ok=True)
        state_path = os.path.join(folder, STATE_FILE)
        try:
            with open(state_path, "r", encoding="utf-8") as f:
                state = json.load(f)
            if not isinstance(state, dict):
                state = {}
        except (FileNotFoundError, ValueError):
            state = {}

        # Step 2: set this operation's time, keep the rest.
        kind = "success" if success else "failure"
        state.setdefault(operation, {})[kind] = (
            when if when is not None else time.time()
        )

        # Step 3: write both files atomically, so Alloy never reads half a file.
        _write_atomically(state_path, json.dumps(state, indent=2))
        _write_atomically(os.path.join(folder, PROM_FILE), render(state))
    except Exception as e:  # pylint: disable=broad-exception-caught
        Logger.error("Can't record the metrics of %s: %s", operation, e)
