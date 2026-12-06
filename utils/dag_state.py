"""Where the fetcher's loop was, kept on disk (#211).

Each step (scraping, converting, publishing, ...) keeps its own progress and
picks up where it stopped. The loop only has to remember which step it was in.
It records, in app_data/dag_state.json, after each operation ends (success or
failure; a failed operation does not stop the DAG, #122):

    {"dag": "scraping,converting,api_update",
     "done": ["scraping"],
     "final_day": "2026-12-05"}

- "dag" + "done": the DAG that ran last and the operations of it that ended.
  When "done" is shorter than the DAG, the DAG was cut; running it again
  starts at the first operation not done.
- "final_day": the day the final operations last finished without a failure.
  It replaces the in-memory last-run time, so a restart around midnight still
  runs the day's publish.
"""

import datetime
import os
from typing import List, Optional

from utils.state_file import read_state, write_state

DAG_STATE_FILE = "dag_state.json"


class DagState:
    """Read and write app_data/dag_state.json."""

    def __init__(self, app_folder: str):
        self.path = os.path.join(app_folder, DAG_STATE_FILE)

    def _read(self) -> dict:
        return read_state(self.path) or {}

    def cut_dag(self) -> Optional[str]:
        """The DAG that was cut before all its operations ended, or None."""
        state = self._read()
        dag, done = state.get("dag"), state.get("done", [])
        if dag and len(done) < len(dag.split(",")):
            return dag
        return None

    def operations_left(self, dag: str) -> List[str]:
        """The operations of ``dag`` still to run: all of them, unless this
        DAG was cut, then the ones after the last that ended."""
        operations = dag.split(",")
        if self.cut_dag() != dag:
            return operations
        return operations[len(self._read().get("done", [])) :]

    def operation_ended(self, dag: str, operation: str) -> None:
        """Record that ``operation`` of ``dag`` ended."""
        state = self._read()
        done = state.get("done", []) if self.cut_dag() == dag else []
        state.update({"dag": dag, "done": done + [operation]})
        write_state(self.path, state)

    def final_day(self) -> Optional[datetime.date]:
        """The day the final operations last finished, or None."""
        day = self._read().get("final_day")
        try:
            return datetime.date.fromisoformat(day) if day else None
        except ValueError:
            return None

    def record_final_day(self, day: datetime.date) -> None:
        """Record that the final operations finished on ``day``."""
        state = self._read()
        state["final_day"] = day.isoformat()
        write_state(self.path, state)
