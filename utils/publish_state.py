"""How far the last Kaggle publish got, kept on disk (#211).

The publishing step owns its own fail-safe, like the scraper and the parser:
it records each action after it is done, in app_data/publish_state.json.

A publish that runs again after a stop reads the status: "uploaded" means the
upload already happened, so it only cleans (no second Kaggle version).
Anything else means it uploads.
"""

import datetime
from typing import Literal, Optional

from pydantic import BaseModel

from utils.state_file import StateFile

UPLOADED = "uploaded"
CLEANED = "cleaned"


class PublishState(BaseModel):
    """The last action of the last publish."""

    # "uploaded": the upload call returned OK; the source data may be cleaned.
    # "cleaned": the source data was cleaned; the publish is complete.
    status: Literal["uploaded", "cleaned"]
    day: datetime.date
    at: datetime.datetime


class PublishStateFile(StateFile[PublishState]):
    """app_data/publish_state.json"""

    FILE_NAME = "publish_state.json"
    MODEL = PublishState

    def status(self) -> Optional[str]:
        """The last recorded action, or None when nothing was published yet."""
        state = self.read()
        return state.status if state else None

    def record(self, status: str, when: datetime.datetime) -> None:
        """Record that ``status`` (an action) is done."""
        self.write(PublishState(status=status, day=when.date(), at=when))
