"""WHEN (a fixed day) is only allowed in a one-shot run."""

import pytest

from main import when_from_env


@pytest.fixture(autouse=True)
def clean_env(monkeypatch):
    for name in ("WHEN", "OPERATION", "STOP_DAG_CONDITION"):
        monkeypatch.delenv(name, raising=False)


def test_no_when_is_the_clock_in_any_mode(monkeypatch):
    monkeypatch.setenv("WHEN", "")
    assert when_from_env() is None


@pytest.mark.parametrize("stop", [None, "", "NEVER"])
def test_when_in_persist_mode_is_refused(monkeypatch, stop):
    monkeypatch.setenv("WHEN", "2026-12-08T10:00:00")
    if stop is not None:
        monkeypatch.setenv("STOP_DAG_CONDITION", stop)
    with pytest.raises(ValueError, match="one-shot"):
        when_from_env()


def test_when_with_operation_is_a_one_shot_day(monkeypatch):
    monkeypatch.setenv("WHEN", "2026-12-08T10:00:00")
    monkeypatch.setenv("OPERATION", "scraping,converting")
    when = when_from_env()
    assert when.date().isoformat() == "2026-12-08"
    assert str(when.tzinfo) == "Asia/Jerusalem"


def test_when_with_stop_once_is_a_one_shot_day(monkeypatch):
    monkeypatch.setenv("WHEN", "2026-12-08T10:00:00Z")
    monkeypatch.setenv("STOP_DAG_CONDITION", "ONCE")
    assert when_from_env().date().isoformat() == "2026-12-08"
