"""How far the last Kaggle publish got, kept on disk (#211).

The publishing step owns its own fail-safe, like the scraper and the parser:
it records each action after it is done, in app_data/publish_state.json:

    {"status": "uploaded" | "cleaned", "day": "2026-12-05", "at": ...}

- "uploaded": the upload call returned OK. The source data may now be cleaned.
- "cleaned": the source data was cleaned. This publish is complete.

A publish that runs again after a stop reads the status: "uploaded" means the
upload already happened, so it only cleans (no second Kaggle version).
Anything else means it uploads.
"""

import datetime
import os
from typing import Optional

from utils.state_file import read_state, write_state

PUBLISH_STATE_FILE = "publish_state.json"

UPLOADED = "uploaded"
CLEANED = "cleaned"


class PublishState:
    """Read and write app_data/publish_state.json."""

    def __init__(self, app_folder: str):
        self.path = os.path.join(app_folder, PUBLISH_STATE_FILE)

    def status(self) -> Optional[str]:
        """The last recorded action, or None when nothing was published yet."""
        state = read_state(self.path)
        return state.get("status") if state else None

    def record(self, status: str, when: datetime.datetime) -> None:
        """Record that ``status`` (an action) is done."""
        write_state(
            self.path,
            {"status": status, "day": when.date().isoformat(), "at": when.isoformat()},
        )
