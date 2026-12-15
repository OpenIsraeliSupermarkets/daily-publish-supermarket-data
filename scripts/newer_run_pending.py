"""Is a newer run of this workflow waiting to start?

deploy.yml asks this while it waits for the fetcher's wait between cycles.
When a newer run of the same workflow (a later Release, or a later Deploy run
by hand) is queued or running, this deploy is superseded: it ends without
stopping the fetcher, and the newer run deploys the latest version. Without
this, each release would wait its turn and deploy every version in order.

Exits 0 when a newer run is pending, 1 when none is, 2 when GitHub can't be
asked (then the deploy goes on as usual). Standard library only: it runs on
the machine, not in the image.

    GH_TOKEN=... python3 scripts/newer_run_pending.py OWNER/REPO RUN_ID
"""

from __future__ import annotations

import json
import os
import sys
import urllib.request

API = "https://api.github.com"


def newer_runs(runs: list, run_number: int) -> list:
    """The runs after ``run_number`` that have not completed."""
    return [
        run
        for run in runs
        if isinstance(run, dict)
        and isinstance(run.get("run_number"), int)
        and run["run_number"] > run_number
        and run.get("status") != "completed"
    ]


def _get(path: str, token: str) -> dict:
    request = urllib.request.Request(
        API + path,
        headers={
            "Accept": "application/vnd.github+json",
            "Authorization": f"Bearer {token}",
            "X-GitHub-Api-Version": "2022-11-28",
        },
    )
    with urllib.request.urlopen(request, timeout=20) as response:
        return json.load(response)


def main(argv=None, get=_get) -> int:
    args = sys.argv[1:] if argv is None else argv
    if len(args) != 2:
        print("usage: newer_run_pending.py OWNER/REPO RUN_ID")
        return 2
    repo, run_id = args
    token = os.environ.get("GH_TOKEN", "")
    try:
        mine = get(f"/repos/{repo}/actions/runs/{run_id}", token)
        runs = get(
            f"/repos/{repo}/actions/workflows/{mine['workflow_id']}/runs?per_page=30",
            token,
        ).get("workflow_runs", [])
        newer = newer_runs(runs, mine["run_number"])
    except Exception as e:  # pylint: disable=broad-exception-caught
        print(f"Can't ask GitHub for newer runs: {e}")
        return 2
    if not newer:
        print("no newer run")
        return 1
    first = min(newer, key=lambda run: run["run_number"])
    print(f"newer run #{first['run_number']} is {first.get('status')}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
