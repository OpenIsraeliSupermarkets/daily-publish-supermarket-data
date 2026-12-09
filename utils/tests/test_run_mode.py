"""WHEN only goes with a single-shot run (utils/run_mode.py)."""

import pytest

from utils.run_mode import PERSIST, SINGLE_SHOT, check_when_matches_run_mode


def test_persist_without_when_is_fine():
    env = {"OPERATION": "", "STOP_DAG_CONDITION": "NEVER"}
    assert check_when_matches_run_mode(env) == PERSIST


def test_persist_is_the_default():
    assert check_when_matches_run_mode({}) == PERSIST


def test_persist_with_when_is_refused():
    env = {"STOP_DAG_CONDITION": "NEVER", "WHEN": "2026-12-08T10:00:00"}
    with pytest.raises(ValueError, match="single-shot"):
        check_when_matches_run_mode(env)


def test_default_loop_with_when_is_refused():
    with pytest.raises(ValueError):
        check_when_matches_run_mode({"WHEN": "2026-12-08"})


def test_operation_with_when_is_a_single_shot():
    env = {"OPERATION": "scraping,converting", "WHEN": "2026-12-08"}
    assert check_when_matches_run_mode(env) == SINGLE_SHOT


def test_loop_once_with_when_is_a_single_shot():
    env = {"STOP_DAG_CONDITION": "ONCE", "WHEN": "2026-12-08"}
    assert check_when_matches_run_mode(env) == SINGLE_SHOT


def test_single_shot_without_when_is_fine():
    assert check_when_matches_run_mode({"OPERATION": "scraping"}) == SINGLE_SHOT


def test_blank_when_counts_as_unset():
    # compose passes WHEN= when it is not set
    env = {"STOP_DAG_CONDITION": "NEVER", "WHEN": "  "}
    assert check_when_matches_run_mode(env) == PERSIST
