"""Discord alerts when an operation starts failing or recovers (#212).

In persist mode the fetcher runs the same operations every 30 minutes. An
alert on every failed run would repeat itself all day, so this module only
speaks when an operation's state changes:

- it failed, and the last time it ran it had not failed: "failing";
- it succeeded, and the last time it ran it had failed: "recovered".

The last state of each operation is kept on disk, so a restart neither
repeats an alert nor forgets that an operation was failing. Only the
exception's type is sent, never its message, as on /service_health (#204).
"""

import json
import logging
import os
from datetime import datetime
from typing import Dict, Optional

from utils.logging_config import Logger

ALERT_STATE_FILE = "operation_alert_state.json"


def _build_alert_logger() -> logging.Logger:
    """A logger that always sends to Discord (when a webhook is set), whatever
    DISCORD_LOG_LEVEL the main logger uses, and also prints to the console."""
    logger = logging.getLogger("fetcher-alerts")
    if logger.handlers:
        return logger
    logger.setLevel(logging.INFO)
    logger.propagate = False
    console = logging.StreamHandler()
    console.setFormatter(logging.Formatter("%(name)-12s %(asctime)s ALERT %(message)s"))
    logger.addHandler(console)
    webhook = os.getenv("DISCORD_WEBHOOK_URL")
    if webhook:
        try:
            from discord_logging.handler import (  # pylint: disable=import-outside-toplevel
                DiscordHandler,
            )

            handler = DiscordHandler(
                "Supermarket Scraping Bot",
                webhook,
                avatar_url="https://cdn-icons-png.flaticon.com/512/3081/3081840.png",
            )
            handler.setFormatter(logging.Formatter("%(message)s"))
            handler.setLevel(logging.INFO)
            logger.addHandler(handler)
        except Exception as e:  # pylint: disable=broad-exception-caught
            Logger.warning("Failed to initialize the Discord alert handler: %s", e)
    return logger


class OperationStateAlerts:
    """Remembers each operation's last result and alerts when it changes."""

    def __init__(self, app_folder: str, send=None):
        self.state_path = os.path.join(app_folder, ALERT_STATE_FILE)
        # `send` takes the message; tests pass their own.
        self.send = send or _build_alert_logger().info

    def _read(self) -> Dict:
        try:
            with open(self.state_path, "r", encoding="utf-8") as f:
                state = json.load(f)
            return state if isinstance(state, dict) else {}
        except FileNotFoundError:
            return {}
        except Exception as e:  # pylint: disable=broad-exception-caught
            Logger.error("Can't read the alert state, starting fresh: %s", e)
            return {}

    def _write(self, state: Dict):
        os.makedirs(os.path.dirname(self.state_path) or ".", exist_ok=True)
        tmp_path = self.state_path + ".tmp"
        with open(tmp_path, "w", encoding="utf-8") as f:
            json.dump(state, f, ensure_ascii=False, indent=2)
        os.replace(tmp_path, self.state_path)

    def record(self, results: Dict[str, Optional[str]]):
        """Record one run's results and send an alert for each change.

        `results` maps each operation to None when it succeeded, or to the
        exception type when it failed.
        """
        # Step 1: compare each result with the operation's last state.
        state = self._read()
        now = datetime.now().astimezone().isoformat()
        for operation, error_type in results.items():
            previous = state.get(operation, {})
            was_failing = previous.get("status") == "failed"
            failing = error_type is not None

            # Step 2: alert only on a change of state.
            if failing and not was_failing:
                self.send(f"🔴 Operation '{operation}' is failing ({error_type}).")
            elif not failing and was_failing:
                self.send(
                    f"🟢 Operation '{operation}' recovered "
                    f"(failing since {previous.get('since', 'unknown')})."
                )

            # Step 3: keep the new state; `since` is when it last changed.
            if failing != was_failing or "since" not in previous:
                since = now
            else:
                since = previous["since"]
            state[operation] = {
                "status": "failed" if failing else "success",
                "error_type": error_type,
                "since": since,
            }
        self._write(state)
