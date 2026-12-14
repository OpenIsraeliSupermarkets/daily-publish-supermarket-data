"""Where the fetcher's loop was, kept on disk (#211).

Each step (scraping, converting, publishing, ...) keeps its own progress and
picks up where it stopped. The loop only has to remember which step it was in.
It records, in app_data/dag_state.json, after each operation ends (success or
failure; a failed operation does not stop the DAG, #122).
"""

import datetime
from typing import List, Optional

from pydantic import BaseModel

from utils.state_file import StateFile


class DagState(BaseModel):
    """The DAG that ran last, how far it got, and the last publish day."""

    # The DAG that ran last and its operations that ended, in order. When
    # "done" is shorter than the DAG, the DAG was cut.
    dag: Optional[str] = None
    done: List[str] = []
    # The day the data on disk started: stamped on the first cycle of a fresh
    # install, then replaced with the day of each publish that finished
    # without a failure. The first cycle of any later day publishes. Kept on
    # disk, so a restart around midnight still runs the day's publish.
    final_day: Optional[datetime.date] = None
    # The unpublished day whose catch-up scrape finished. The first cycle
    # after midnight scrapes the stamped day once more, for the files a chain
    # posted late; after that, scraping follows the clock even while the
    # publish of that day is retried.
    caught_up_day: Optional[datetime.date] = None

    def was_cut(self) -> bool:
        """True when the DAG stopped before all its operations ended."""
        return bool(self.dag) and len(self.done) < len(self.dag.split(","))


class DagStateFile(StateFile[DagState]):
    """app_data/dag_state.json"""

    FILE_NAME = "dag_state.json"
    MODEL = DagState

    def _state(self) -> DagState:
        return self.read() or DagState()

    def cut_dag(self) -> Optional[str]:
        """The DAG that was cut before all its operations ended, or None."""
        state = self._state()
        return state.dag if state.was_cut() else None

    def operations_left(self, dag: str) -> List[str]:
        """The operations of ``dag`` still to run: all of them, unless this
        DAG was cut, then the ones after the last that ended."""
        operations = dag.split(",")
        if self.cut_dag() != dag:
            return operations
        return operations[len(self._state().done) :]

    def operation_ended(self, dag: str, operation: str) -> None:
        """Record that ``operation`` of ``dag`` ended."""
        state = self._state()
        done = state.done if self.cut_dag() == dag else []
        self.write(state.model_copy(update={"dag": dag, "done": done + [operation]}))

    def final_day(self) -> Optional[datetime.date]:
        """The day the final operations last finished, or None."""
        return self._state().final_day

    def record_final_day(self, day: datetime.date) -> None:
        """Record that the final operations finished on ``day``."""
        self.write(self._state().model_copy(update={"final_day": day}))

    def caught_up_day(self) -> Optional[datetime.date]:
        """The unpublished day whose catch-up scrape finished, or None."""
        return self._state().caught_up_day

    def record_caught_up_day(self, day: datetime.date) -> None:
        """Record that the catch-up scrape of ``day`` finished."""
        self.write(self._state().model_copy(update={"caught_up_day": day}))
