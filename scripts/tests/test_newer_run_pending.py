"""A deploy that waits ends when a newer release is pending (Sefi, 2026-12-15)."""

from scripts.newer_run_pending import main, newer_runs


def _runs(*pairs):
    return [{"run_number": n, "status": s} for n, s in pairs]


def test_a_later_run_that_has_not_finished_is_newer():
    runs = _runs((57, "pending"), (56, "in_progress"), (55, "completed"))
    assert [r["run_number"] for r in newer_runs(runs, 56)] == [57]


def test_a_later_run_that_finished_or_an_earlier_one_is_not():
    runs = _runs((57, "completed"), (55, "in_progress"))
    assert newer_runs(runs, 56) == []


def _fake_get(runs):
    def get(path, token):
        if path.endswith("/actions/runs/100"):
            return {"workflow_id": 7, "run_number": 56}
        assert "/actions/workflows/7/runs" in path
        return {"workflow_runs": runs}

    return get


def test_main_says_whether_a_newer_run_is_pending(capsys):
    assert main(["o/r", "100"], get=_fake_get(_runs((57, "queued")))) == 0
    assert "#57" in capsys.readouterr().out
    assert main(["o/r", "100"], get=_fake_get(_runs((56, "in_progress")))) == 1


def test_main_without_github_goes_on_as_usual():
    def broken(path, token):
        raise OSError("no network")

    assert main(["o/r", "100"], get=broken) == 2
    assert main(["o/r"]) == 2
