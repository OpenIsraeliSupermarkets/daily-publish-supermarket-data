"""The fetcher's log lines start with its logger's name, never a level word,
so Grafana reads each line's level from the level column (2026-12-13)."""

import io
import logging

from utils.logging_config import LOGGER_NAME, Logger


def _line(log, message):
    stream = io.StringIO()
    handler = logging.StreamHandler(stream)
    handler.setFormatter(Logger.logger.handlers[0].formatter)
    Logger.logger.addHandler(handler)
    try:
        log(message)
    finally:
        Logger.logger.removeHandler(handler)
    return stream.getvalue()


def test_an_info_line_does_not_start_with_a_level(monkeypatch):
    line = _line(Logger.info, "Heartbeat: Started operation 'scraping'")
    first = line.split()[0]
    assert first == LOGGER_NAME
    assert first.upper() not in {"DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"}
    assert " INFO " in line and "WARNING" not in line


def test_info_lines_still_reach_the_log():
    assert Logger.logger.isEnabledFor(logging.INFO)
