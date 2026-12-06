"""A small JSON state file, written atomically (#211).

The fetcher's steps record their progress after each action, so a kill at any
moment leaves either the old record or the new one, never half a file.
"""

import json
import os
from typing import Optional

from utils.logging_config import Logger


def read_state(path: str) -> Optional[dict]:
    """The state in ``path``, or None when there is none or it can't be read."""
    try:
        with open(path, "r", encoding="utf-8") as f:
            return json.load(f)
    except FileNotFoundError:
        return None
    except (OSError, ValueError) as e:
        Logger.error("Can't read the state file %s: %s", path, e)
        return None


def write_state(path: str, state: dict) -> None:
    """Write ``state`` to ``path``: a temp file first, then a rename."""
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    tmp_path = path + ".tmp"
    with open(tmp_path, "w", encoding="utf-8") as f:
        json.dump(state, f)
    os.replace(tmp_path, path)
