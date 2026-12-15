"""Is the data-fetcher between cycles, so a stop cuts no operation?

The fetcher marks the wait between cycles in heartbeat.json with
``waiting_until`` (Unix seconds, utils/heartbeat.py start_waiting) and removes
the mark when the next operation starts. deploy.yml runs this before it stops
the fetcher and stops only when it exits 0.

Exits 0 when the fetcher waits and the wait has at least --margin seconds
left, so the stop lands before the next cycle starts; 1 otherwise. A version
from before the mark exits 0 when no operation runs. Prints why. Standard library only: it runs on the machine, not in the image.

    python3 scripts/fetcher_between_cycles.py app_data/heartbeat.json
"""

from __future__ import annotations

import argparse
import json
import sys
import time


def between_cycles(heartbeat: dict, now: float, margin: float) -> tuple[bool, str]:
    """(True, why) when no operation runs and the wait has margin left.

    A version from before the mark (no ``last_start`` in its heartbeat) can't
    say it waits, so for it no running operation is enough.
    """
    operation = heartbeat.get("current_operation")
    if operation:
        return False, f"running {operation}"
    if "last_start" not in heartbeat:
        return True, "no operation runs (this version does not mark the wait)"
    until = heartbeat.get("waiting_until")
    if not isinstance(until, (int, float)):
        return False, "not in the wait between cycles"
    left = until - now
    if left < margin:
        return False, f"the wait ends in {max(left, 0):.0f}s, too close to the next cycle"
    return True, f"waiting, {left:.0f}s before the next cycle"


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0])
    parser.add_argument("heartbeat", help="path to app_data/heartbeat.json")
    parser.add_argument(
        "--margin",
        type=float,
        default=60,
        help="seconds of the wait that must be left (default 60)",
    )
    args = parser.parse_args(argv)
    try:
        with open(args.heartbeat, encoding="utf-8") as f:
            heartbeat = json.load(f)
    except (OSError, ValueError) as e:
        print(f"Can't read the heartbeat: {e}")
        return 1
    if not isinstance(heartbeat, dict):
        print("The heartbeat is not a JSON object")
        return 1
    ok, why = between_cycles(heartbeat, time.time(), args.margin)
    print(why)
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
