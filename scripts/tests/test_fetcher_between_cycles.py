"""deploy.yml stops the fetcher only between cycles (Sefi, 2026-12-15)."""

import json
import time

from scripts.fetcher_between_cycles import between_cycles, main


def test_waiting_with_time_left_is_between_cycles():
    ok, why = between_cycles({"current_operation": None, "waiting_until": 1000}, 400, 60)
    assert ok and "600s" in why


def test_a_running_operation_is_not():
    ok, why = between_cycles(
        {"current_operation": "scraping", "waiting_until": 1000}, 400, 60
    )
    assert not ok and "scraping" in why


def test_no_waiting_mark_is_not():
    # Between two operations of one cycle: nothing runs, but no mark.
    ok, _ = between_cycles({"current_operation": None}, 400, 60)
    assert not ok


def test_a_wait_about_to_end_is_not():
    ok, _ = between_cycles({"current_operation": None, "waiting_until": 430}, 400, 60)
    assert not ok


def test_main_reads_the_heartbeat_file(tmp_path, capsys):
    path = tmp_path / "heartbeat.json"
    path.write_text(json.dumps({"current_operation": None, "waiting_until": time.time() + 600}))
    assert main([str(path)]) == 0
    path.write_text(json.dumps({"current_operation": "converting"}))
    assert main([str(path)]) == 1
    assert "converting" in capsys.readouterr().out


def test_main_without_a_heartbeat_is_not_between_cycles(tmp_path):
    assert main([str(tmp_path / "missing.json")]) == 1
