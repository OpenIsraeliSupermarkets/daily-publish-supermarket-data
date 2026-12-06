"""Tests for home-server's Grafana alerts and dashboard (#222)."""

import json
import logging
from pathlib import Path

import pytest

from scripts import apply_grafana


@pytest.fixture(autouse=True)
def dry_run(monkeypatch):
    """Never call Grafana: every write is printed instead."""
    monkeypatch.setattr(apply_grafana, "DRY_RUN", True)


def test_six_alerts_with_unique_ids():
    """The six rules are there, each with its own uid."""
    uids = [alert["uid"] for alert in apply_grafana.m.ALERTS]
    assert uids == [
        "home-server-silent",
        "home-server-no-scrape",
        "home-server-no-publish",
        "home-server-fetcher-down",
        "home-server-fetcher-restarting",
        "home-server-fetcher-memory",
    ]


def test_rules_read_home_server_only():
    """Every rule and panel selects host="home-server", never supermarket-pipeline's prod."""
    queries = [alert["query"] for alert in apply_grafana.m.ALERTS]
    queries += [panel["query"] for panel in apply_grafana.m.DASHBOARD_PANELS]
    assert all('host="home-server"' in query for query in queries)


def test_no_line_in_the_window_fires():
    """No "Done the operation=scraping" line in 6 h is no data, and that fires."""
    scrape = apply_grafana.m.ALERTS[1]
    assert scrape["source"] == "loki"
    assert '"Done the operation=scraping" [6h]' in scrape["query"]
    assert scrape["no_data_fires"]


def test_log_lines_the_alerts_read_are_still_written():
    """The log alerts read lines the fetcher already writes. If one changes in
    publishers/dag_publisher.py, the alerts would go blind, so fail here."""
    code = (
        Path(__file__).resolve().parents[2] / "publishers" / "dag_publisher.py"
    ).read_text()
    assert 'Logger.info("Done the operation=%s", operation)' in code
    assert 'Logger.error(f"Operation {operation} failed: {e}")' in code
    assert apply_grafana.m.DONE_LINE.format(operation="%s") == "Done the operation=%s"
    assert (
        apply_grafana.m.FAILED_LINE.format(operation="{operation}")
        == "Operation {operation} failed"
    )


def test_fetcher_logs_info_lines():
    """ "Done the operation=" is INFO: the fetcher's logger must let INFO through."""
    from utils.logging_config import Logger  # pylint: disable=import-outside-toplevel

    assert Logger.logger.getEffectiveLevel() <= logging.INFO


def test_rule_body_shape():
    """Query A, then threshold C on it, in our own folder and group."""
    sources = {"prometheus": "prom", "loki": "logs"}
    body = apply_grafana.rule_body(apply_grafana.m.ALERTS[2], sources)
    assert body["folderUID"] == "home-server-fetcher"
    assert body["ruleGroup"] == "home-server-critical"
    assert body["condition"] == "C"
    assert body["data"][0]["datasourceUid"] == "logs"
    assert body["data"][0]["model"]["queryType"] == "instant"
    threshold = body["data"][1]["model"]["conditions"][0]["evaluator"]
    assert threshold == {"type": "lt", "params": [1]}
    memory = apply_grafana.rule_body(apply_grafana.m.ALERTS[5], sources)
    assert memory["data"][0]["datasourceUid"] == "prom"


def test_dry_run_sends_nothing_and_skips_the_policy(capsys):
    """A dry run prints the folder, the rule group and the dashboard, nothing else."""
    apply_grafana.main()
    printed = capsys.readouterr().out
    assert "/api/v1/provisioning/policies" not in printed
    assert "contact-points" not in printed
    assert "rule-groups/home-server-critical" in printed
    assert "Grafana is up to date." in printed
    json.loads(
        json.dumps(apply_grafana.dashboard_body({"prometheus": "prom", "loki": "logs"}))
    )
