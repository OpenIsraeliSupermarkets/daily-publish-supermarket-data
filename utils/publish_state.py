"""Where the last Kaggle publish got to, kept on disk (#211).

A publish can be cut by a stop, an out-of-memory kill or a power cut, and
Kaggle processes a new version some time after the upload call returns. So the
fetcher can't learn from Kaggle whether its last publish finished. It records
that itself, in app_data/publish_state.json:

    {"day": "2026-12-04", "run_id": "20261204T001700",
     "status": "uploading" | "uploaded",
     "started_at": ..., "uploaded_at": ...}

- "uploading": written before the upload starts. If it is still there at the
  next start, the publish was cut and runs again.
- "uploaded": the upload call returned OK. The day counts as published, and
  only now may the source data be cleaned.
"""

import datetime
import json
import os
from typing import Optional

from utils.logging_config import Logger

PUBLISH_STATE_FILE = "publish_state.json"

UPLOADING = "uploading"
UPLOADED = "uploaded"


class PublishState:
    """Read and write app_data/publish_state.json."""

    def __init__(self, app_folder: str):
        self.path = os.path.join(app_folder, PUBLISH_STATE_FILE)

    # --- writing ----------------------------------------------------------

    def start(self, run_id: str, when: datetime.datetime) -> None:
        """A publish is about to upload."""
        self._write(
            {
                "day": when.date().isoformat(),
                "run_id": run_id,
                "status": UPLOADING,
                "started_at": when.isoformat(),
            }
        )

    def mark_uploaded(self, when: datetime.datetime) -> None:
        """The upload call returned OK."""
        state = self.read() or {}
        state.update(
            {
                "day": when.date().isoformat(),
                "status": UPLOADED,
                "uploaded_at": when.isoformat(),
            }
        )
        self._write(state)

    # --- reading ----------------------------------------------------------

    def read(self) -> Optional[dict]:
        """The state, or None when there is none or it can't be read."""
        try:
            with open(self.path, "r", encoding="utf-8") as f:
                return json.load(f)
        except FileNotFoundError:
            return None
        except (OSError, ValueError) as e:
            Logger.error("Can't read the publish state: %s", e)
            return None

    def status(self) -> Optional[str]:
        state = self.read()
        return state.get("status") if state else None

    def was_cut(self) -> bool:
        """True when the last publish started but never finished uploading."""
        return self.status() == UPLOADING

    def last_uploaded_day(self) -> Optional[datetime.date]:
        """The day of the last finished upload, or None."""
        state = self.read()
        if not state or state.get("status") != UPLOADED:
            return None
        try:
            return datetime.date.fromisoformat(state["day"])
        except (KeyError, ValueError):
            return None

    # --- helpers ----------------------------------------------------------

    def _write(self, state: dict) -> None:
        """Write atomically (temp file, then rename), so a kill never leaves
        half a file."""
        os.makedirs(os.path.dirname(self.path) or ".", exist_ok=True)
        tmp_path = self.path + ".tmp"
        with open(tmp_path, "w", encoding="utf-8") as f:
            json.dump(state, f)
        os.replace(tmp_path, self.path)
