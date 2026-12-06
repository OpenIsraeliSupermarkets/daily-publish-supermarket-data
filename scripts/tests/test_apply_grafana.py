"""Tests for home-server's Grafana alerts and dashboard (#222)."""

import json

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
        "home-server-fetcher-unhealthy",
        "home-server-fetcher-memory",
    ]


def test_rules_read_home_server_only():
    """Every rule and panel selects host="home-server", never supermarket-pipeline's prod."""
    queries = [alert["query"] for alert in apply_grafana.m.ALERTS]
    queries += [panel["query"] for panel in apply_grafana.m.DASHBOARD_PANELS]
    assert all('host="home-server"' in query for query in queries)


def test_never_written_metric_counts_as_never():
    """A scrape metric that was never written still fires the alert."""
    scrape = apply_grafana.m.ALERTS[1]
    assert "or vector(0)" in scrape["query"]
    assert 'operation="scraping"' in scrape["query"]


def test_rule_body_shape():
    """Query A, then threshold C on it, in our own folder and group."""
    body = apply_grafana.rule_body(apply_grafana.m.ALERTS[2], "prom")
    assert body["folderUID"] == "home-server-fetcher"
    assert body["ruleGroup"] == "home-server-critical"
    assert body["condition"] == "C"
    threshold = body["data"][1]["model"]["conditions"][0]["evaluator"]
    assert threshold == {"type": "gt", "params": [26]}


def test_dry_run_sends_nothing_and_skips_the_policy(capsys):
    """A dry run prints the folder, the rule group and the dashboard, nothing else."""
    apply_grafana.main()
    printed = capsys.readouterr().out
    assert "/api/v1/provisioning/policies" not in printed
    assert "contact-points" not in printed
    assert "rule-groups/home-server-critical" in printed
    assert "Grafana is up to date." in printed
    json.loads(json.dumps(apply_grafana.dashboard_body("prom")))
