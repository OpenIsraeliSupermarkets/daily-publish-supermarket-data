"""WHEN only goes with a single-shot run.

The fetcher container runs in one of two modes, picked by its env:

- single shot: OPERATION is set (run those operations once and exit), or
  STOP_DAG_CONDITION=ONCE (one pass of the loop);
- persist: the loop with STOP_DAG_CONDITION=NEVER (the default), which
  scrapes "now" on every cycle.

WHEN fixes the day to scrape. That makes sense for a single shot (a backfill
of one day), but in persist mode it would scrape the same day forever. This
module refuses that combination at start-up, so the container fails with a
clear message instead of quietly scraping the wrong day.
"""

SINGLE_SHOT = "single_shot"
PERSIST = "persist"


def run_mode_from_env(env):
    """``SINGLE_SHOT`` or ``PERSIST``, from the container env."""
    if (env.get("OPERATION") or "").strip():
        return SINGLE_SHOT
    if (env.get("STOP_DAG_CONDITION") or "NEVER").strip().upper() == "ONCE":
        return SINGLE_SHOT
    return PERSIST


def check_when_matches_run_mode(env):
    """Raise ValueError when WHEN is set for a persist (looping) run.

    Returns the run mode, so the caller can log it.
    """
    mode = run_mode_from_env(env)
    when = (env.get("WHEN") or "").strip()
    if when and mode == PERSIST:
        raise ValueError(
            f"WHEN={when} only goes with a single-shot run: set OPERATION, or "
            "STOP_DAG_CONDITION=ONCE. A persist run (STOP_DAG_CONDITION=NEVER) "
            "scrapes the current day on every cycle and must not set WHEN."
        )
    return mode
