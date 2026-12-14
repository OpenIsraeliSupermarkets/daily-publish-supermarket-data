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
    # The day the final operations last finished without a failure. It
    # replaces the in-memory last-run time, so a restart around midnight
    # still runs the day's publish.
    final_day: Optional[datetime.date] = None
    # The day of the first cycle on this machine, kept until the first
    # publish. A fresh install publishes on the first cycle of a later day.
    first_cycle_day: Optional[datetime.date] = None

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

    def first_cycle_day(self) -> Optional[datetime.date]:
        """The day of the first cycle on this machine, or None."""
        return self._state().first_cycle_day

    def record_first_cycle_day(self, day: datetime.date) -> None:
        """Record the day of the first cycle, unless one is recorded."""
        state = self._state()
        if state.first_cycle_day is None:
            self.write(state.model_copy(update={"first_cycle_day": day}))
