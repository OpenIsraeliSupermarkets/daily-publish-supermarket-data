"""Base class for a step's progress file: one pydantic model as JSON (#211).

A step records its progress after each action. The file is written to a temp
file and renamed, so a kill at any moment leaves the old record or the new
one, never half a file.
"""

import os
from typing import Generic, Optional, Type, TypeVar

from pydantic import BaseModel, ValidationError

from utils.logging_config import Logger

StateT = TypeVar("StateT", bound=BaseModel)


class StateFile(Generic[StateT]):
    """A JSON file in the app folder holding one ``MODEL``.

    Subclasses set ``FILE_NAME`` and ``MODEL``.
    """

    FILE_NAME: str
    MODEL: Type[StateT]

    def __init__(self, app_folder: str):
        self.path = os.path.join(app_folder, self.FILE_NAME)

    def read(self) -> Optional[StateT]:
        """The recorded state, or None when there is none or it can't be read."""
        try:
            with open(self.path, "r", encoding="utf-8") as f:
                return self.MODEL.model_validate_json(f.read())
        except FileNotFoundError:
            return None
        except (OSError, ValidationError) as e:
            Logger.error("Can't read the state file %s: %s", self.path, e)
            return None

    def write(self, state: StateT) -> None:
        """Record ``state``: a temp file first, then a rename."""
        os.makedirs(os.path.dirname(self.path) or ".", exist_ok=True)
        tmp_path = self.path + ".tmp"
        with open(tmp_path, "w", encoding="utf-8") as f:
            f.write(state.model_dump_json())
        os.replace(tmp_path, self.path)
