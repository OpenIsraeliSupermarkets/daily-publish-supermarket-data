"""Tests for the data-fetcher's Grafana alerts and dashboard."""

import json
import re
from pathlib import Path

import pytest

from scripts import apply_grafana

m = apply_grafana.m
REPO = Path(__file__).resolve().parents[2]


@pytest.fixture(autouse=True)
def dry_run(monkeypatch):
    """Never call Grafana: every write is printed instead."""
    monkeypatch.setattr(apply_grafana, "DRY_RUN", True)


def test_each_alert_has_its_own_uid():
    uids = [alert["uid"] for alert in m.ALERTS]
    assert len(uids) == len(set(uids))
    assert "daily-publish-no-publish" in uids
    assert "daily-publish-operation-failed" in uids


def test_every_query_reads_production_only():
    """Every rule and panel selects the daily publish in production, so a
    system test's metrics (env="system-test") never fire an alert."""
    queries = [alert["query"] for alert in m.ALERTS]
    queries += [panel["query"] for panel in m.DASHBOARD_PANELS]
    for query in queries:
        for selector in re.findall(r"\{([^}]*)\}", query):
            if "=" in selector:
                assert 'pipeline="daily-publish",env="production"' in selector, query


def test_the_metrics_the_alerts_read_are_written():
    """The fetcher writes every fetcher_* metric the alerts read
    (utils/heartbeat.py), and Alloy keeps them (observability/config.alloy)."""
    code = (REPO / "utils" / "heartbeat.py").read_text()
    used = set()
    for query in [a["query"] for a in m.ALERTS] + [
        p["query"] for p in m.DASHBOARD_PANELS
    ]:
        used.update(re.findall(r"\bfetcher_[a-z_]+", query))
    assert used, "no fetcher_* metric in the alerts"
    for metric in used:
        assert f"{metric} " in code or f"{metric}{{" in code, metric
    alloy = (REPO / "observability" / "config.alloy").read_text()
    assert "fetcher_.+" in alloy
    assert '"textfile"' in alloy


def test_a_silent_machine_and_a_missing_health_report_fire():
    """No data on these two means nothing reports, which must fire."""
    by_uid = {alert["uid"]: alert for alert in m.ALERTS}
    assert by_uid["daily-publish-silent"]["no_data_fires"]
    assert by_uid["daily-publish-health-missing"]["no_data_fires"]


def test_rule_body_shape():
    """Query A, then threshold C on it, in our own folder and group."""
    body = apply_grafana.rule_body(m.ALERTS[4], "prom")
    assert body["uid"] == "daily-publish-no-publish"
    assert body["folderUID"] == m.FOLDER_UID
    assert body["ruleGroup"] == m.RULE_GROUP
    assert body["condition"] == "C"
    assert body["noDataState"] == "OK"
    assert body["data"][0]["datasourceUid"] == "prom"
    assert body["data"][0]["model"]["instant"] is True
    threshold = body["data"][1]["model"]["conditions"][0]["evaluator"]
    assert threshold == {"type": "gt", "params": [26 * 3600]}


def test_dry_run_sends_nothing_and_leaves_notifications_alone(capsys):
    """A dry run prints the folder, the rule group and the dashboard, and
    never touches contact points or notification policies."""
    apply_grafana.main()
    printed = capsys.readouterr().out
    assert "/api/v1/provisioning/policies" not in printed
    assert "contact-points" not in printed
    assert f"rule-groups/{m.RULE_GROUP}" in printed
    assert "Grafana is up to date." in printed
    json.loads(json.dumps(apply_grafana.dashboard_body()))


def test_dashboard_keeps_the_base_and_adds_current_job():
    """The pushed dashboard is dashboard.json plus "Current job" and the
    health panels, with no staging choice and no two panels overlapping."""
    base = json.loads(apply_grafana.DASHBOARD_BASE.read_text())
    dashboard = apply_grafana.dashboard_body()["dashboard"]
    titles = [p["title"] for p in dashboard["panels"]]
    for panel in base["panels"]:
        assert panel["title"] in titles
    assert "Current job" in titles
    for panel in m.DASHBOARD_PANELS:
        assert panel["title"] in titles
    ids = [p["id"] for p in dashboard["panels"]]
    assert len(ids) == len(set(ids))
    assert dashboard["uid"] == m.DASHBOARD_UID
    assert "staging" not in json.dumps(dashboard).lower()
    env = [v for v in dashboard["templating"]["list"] if v["name"] == "env"]
    assert env and env[0]["type"] == "constant" and env[0]["query"] == "production"
    sources = [v for v in dashboard["templating"]["list"] if v["type"] == "datasource"]
    assert sources and all(v["hide"] == 2 for v in sources)
    cells = set()
    for panel in dashboard["panels"]:
        g = panel["gridPos"]
        for x in range(g["x"], g["x"] + g["w"]):
            for y in range(g["y"], g["y"] + g["h"]):
                assert (x, y) not in cells, panel["title"]
                cells.add((x, y))


def test_current_job_reads_what_the_fetcher_logs():
    """The chart's query matches the started, running and completed lines the
    fetcher writes, and every task it colors is one the fetcher logs."""
    from utils.heartbeat import OPERATION_TASKS, completion_fields, operation_task

    line = (
        "Heartbeat: Completed operation 'scraping' with status 'success'"
        f" task={operation_task('scraping')}"
        + completion_fields(
            {"started_at": "2026-12-13T11:20:00", "completed_at": "2026-12-13T11:35:12"}
        )
    )
    pattern = re.search(r"regexp `([^`]+)`", m.CURRENT_JOB_QUERY).group(1)
    found = re.search(pattern, line)
    assert found, line
    assert found.group("task") == "scrape"
    assert found.group("duration_seconds") == "912.0"
    assert set(OPERATION_TASKS.values()) <= set(m.TASK_COLORS)
    from utils.heartbeat import SHORT_TERM_DB_TASKS

    assert set(SHORT_TERM_DB_TASKS.values()) <= set(m.TASK_COLORS)


def test_current_job_keeps_the_running_and_started_lines():
    from datetime import datetime, timedelta

    from utils.heartbeat import completion_fields

    pattern = re.search(r"regexp `([^`]+)`", m.CURRENT_JOB_QUERY).group(1)
    begun = datetime.now() - timedelta(minutes=5)
    for kind in ("Started", "Running"):
        line = f"Heartbeat: {kind} operation 'converting' task=parser" + completion_fields(
            {"started_at": begun.isoformat()}, now=datetime.now()
        )
        assert re.search(r"Heartbeat: (Started|Running|Completed) operation", line)
        found = re.search(pattern, line)
        assert found and found.group("task") == "parser", line


def test_the_header_shows_running_now_publishes_and_uptime_from_the_fetcher():
    dashboard = apply_grafana.dashboard_body()["dashboard"]
    header = {p["title"]: p for p in dashboard["panels"] if p["gridPos"]["y"] == 1}
    assert {"Running now", "Publishes OK", "Publish failures"} <= set(header)
    assert not {"Scrapes OK", "Parses OK"} & set(header)
    assert "fetcher_running_operation_started" in header["Running now"]["targets"][0]["expr"]
    uptime = header["Fetcher up for"]["targets"][0]["expr"]
    assert "fetcher_process_started_timestamp_seconds" in uptime


def test_current_job_marks_each_deploy_with_its_version(caplog):
    """The deploy and restart marks read the line the fetcher logs at start,
    and sit on "Current job"."""
    import logging

    from utils.heartbeat import HeartbeatManager

    dashboard = apply_grafana.dashboard_body()["dashboard"]
    current_job = next(p for p in dashboard["panels"] if p["title"] == "Current job")
    marks = {a["name"]: a for a in dashboard["annotations"]["list"] if "expr" in a}
    assert set(marks) == {"Deploys", "Restarts"}
    assert all(a["filter"]["ids"] == [current_job["id"]] for a in marks.values())

    import tempfile

    with tempfile.TemporaryDirectory() as folder, caplog.at_level(
        logging.INFO, logger="data-fetcher"
    ):
        HeartbeatManager(f"{folder}/heartbeat.json").log_fetcher_start("v0.0.49")
    line = next(r.getMessage() for r in caplog.records if "Fetcher started" in r.getMessage())
    deploy = marks["Deploys"]["expr"]
    assert re.search(r'\|= "([^"]+)"', deploy).group(1) in line
    found = re.search(re.search(r"regexp `([^`]+)`", deploy).group(1), line)
    assert found and found.group("version") == "v0.0.49"
    assert "Restart" not in deploy and "kind=Restart " in marks["Restarts"]["expr"]


def test_no_publish_counts_from_the_first_report_before_any_publish():
    """A fresh install has no publishing success to count from. The rule
    falls back to the fetcher's first health report, so a fetcher that
    never publishes still fires (home-server, 2026-12-14)."""
    query = {a["uid"]: a for a in m.ALERTS}["daily-publish-no-publish"]["query"]
    first, fallback = query.split(" or ")
    assert 'operation="publishing"' in first
    assert "max_over_time(" in first
    assert "min(min_over_time(fetcher_health_checked_timestamp_seconds" in fallback
    assert fallback.endswith("[3d])))")
    assert query.count("(") == query.count(")")
