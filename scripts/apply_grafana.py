#!/usr/bin/env python3
"""Push the data-fetcher's alerts and dashboard (observability/grafana/monitoring.py)
to Grafana Cloud.

Run by .github/workflows/grafana_apply.yml. Safe to run again: every step
creates the object or replaces it by its fixed id.

Steps, in order:
  1. our folder
  2. our rule group (the alerts on the fetcher's health metrics)
  3. our dashboard

It does not touch contact points or notification policies. They are shared
by the whole stack; a firing alert goes wherever the stack's policy sends it.

Env (required; never printed):
  GRAFANA_URL         the stack, e.g. https://<stack>.grafana.net
  GRAFANA_API_TOKEN   service-account token with the Editor role
Optional:
  DRY_RUN=1           print what would be sent, send nothing (no env needed)

Stdlib only, so it runs on any runner without installing anything.
"""

import json
import os
import sys
import urllib.error
import urllib.request
from pathlib import Path

# monitoring.py sits with the Alloy config, not in a package.
sys.path.insert(
    0, str(Path(__file__).resolve().parent.parent / "observability" / "grafana")
)
import monitoring as m  # noqa: E402  pylint: disable=wrong-import-position,import-error

DRY_RUN = os.environ.get("DRY_RUN") == "1"


# ---------------------------------------------------------------------------
# Small helpers: read the environment, call the Grafana API.
# ---------------------------------------------------------------------------


def env(name):
    """A setting from the environment; stop with a clear message if missing."""
    value = os.environ.get(name)
    if not value:
        if DRY_RUN:
            return f"<{name}>"
        sys.exit(f"apply_grafana: {name} is not set")
    return value


def grafana(method, path, body=None, ok=(200, 201, 202, 204)):
    """One JSON call to the stack's API. Returns (status, parsed body).

    In a dry run, writes are printed instead of sent, and reads return nothing.
    """
    if DRY_RUN:
        if method != "GET":
            print(f"DRY_RUN {method} {path}\n{json.dumps(body, indent=2)}")
        return 200, {}
    url = env("GRAFANA_URL").rstrip("/") + path
    request = urllib.request.Request(
        url,
        data=None if body is None else json.dumps(body).encode(),
        method=method,
    )
    request.add_header("Authorization", f"Bearer {env('GRAFANA_API_TOKEN')}")
    request.add_header("Content-Type", "application/json")
    request.add_header("Accept", "application/json")
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            status, raw = response.status, response.read()
    except urllib.error.HTTPError as error:
        status, raw = error.code, error.read()
    if status not in ok:
        sys.exit(f"apply_grafana: {method} {path} -> {status}: {raw.decode()[:500]}")
    return status, json.loads(raw) if raw.strip() else {}


def datasource_uid():
    """The stack's own Prometheus data source. Grafana Cloud names it
    grafanacloud-<stack>-prom; its uid is usually grafanacloud-prom."""
    if DRY_RUN:
        return "grafanacloud-prom"
    _, sources = grafana("GET", "/api/datasources")
    for source in sources:
        if source.get("uid") == "grafanacloud-prom":
            return source["uid"]
    for source in sources:
        if source.get("type") == "prometheus" and source.get("name", "").endswith(
            "-prom"
        ):
            return source["uid"]
    return sys.exit("apply_grafana: no Grafana Cloud Prometheus data source found")


# ---------------------------------------------------------------------------
# Step 1: the folder.
# ---------------------------------------------------------------------------


def apply_folder():
    """Create our folder if it doesn't exist yet."""
    status, _ = grafana("GET", f"/api/folders/{m.FOLDER_UID}", ok=(200, 404))
    if DRY_RUN or status == 404:
        grafana("POST", "/api/folders", {"uid": m.FOLDER_UID, "title": m.FOLDER_TITLE})
    print(f"folder: {m.FOLDER_TITLE}")


# ---------------------------------------------------------------------------
# Step 2: the alert rules.
# ---------------------------------------------------------------------------


def rule_body(alert, datasource):
    """One alert from monitoring.py in Grafana's rule shape: query A, threshold C."""
    comparison, value = alert["fires_when"]
    return {
        "uid": alert["uid"],
        "title": alert["title"],
        "folderUID": m.FOLDER_UID,
        "ruleGroup": m.RULE_GROUP,
        "condition": "C",
        "for": alert["for"],
        "noDataState": "Alerting" if alert["no_data_fires"] else "OK",
        "execErrState": "Error",
        "labels": {"severity": "critical", "pipeline": "daily-publish"},
        "annotations": {"summary": alert["summary"]},
        "data": [
            {
                "refId": "A",
                "datasourceUid": datasource,
                "relativeTimeRange": {"from": 600, "to": 0},
                "model": {
                    "refId": "A",
                    "expr": alert["query"],
                    "instant": True,
                    "range": False,
                },
            },
            {
                "refId": "C",
                "datasourceUid": "__expr__",
                "relativeTimeRange": {"from": 0, "to": 0},
                "model": {
                    "refId": "C",
                    "type": "threshold",
                    "expression": "A",
                    "conditions": [
                        {"evaluator": {"type": comparison, "params": [value]}}
                    ],
                },
            },
        ],
    }


def apply_rules():
    """Replace our whole rule group, so a rule removed from monitoring.py goes too."""
    datasource = datasource_uid()
    grafana(
        "PUT",
        f"/api/v1/provisioning/folder/{m.FOLDER_UID}/rule-groups/{m.RULE_GROUP}",
        {
            "title": m.RULE_GROUP,
            "interval": 60,
            "rules": [rule_body(alert, datasource) for alert in m.ALERTS],
        },
    )
    print(f"alert rules: {len(m.ALERTS)} in {m.RULE_GROUP}")


# ---------------------------------------------------------------------------
# Step 3: the dashboard.
# ---------------------------------------------------------------------------


def dashboard_body(datasource):
    """Our alerts' state across the top, then one 24-hour graph per panel."""
    panels = [
        {
            "id": 1,
            "type": "alertlist",
            "title": "Alerts",
            "gridPos": {"x": 0, "y": 0, "w": 24, "h": 6},
            "options": {
                "viewMode": "list",
                "stateFilter": {"firing": True, "pending": True, "normal": True},
                "folder": {"uid": m.FOLDER_UID},
                "maxItems": 10,
            },
        }
    ]
    for index, panel in enumerate(m.DASHBOARD_PANELS):
        source = {"type": "prometheus", "uid": datasource}
        panels.append(
            {
                "id": index + 2,
                "type": "timeseries",
                "title": panel["title"],
                "datasource": source,
                "gridPos": {
                    "x": 12 * (index % 2),
                    "y": 6 + 8 * (index // 2),
                    "w": 12,
                    "h": 8,
                },
                "fieldConfig": {"defaults": {"unit": panel["unit"]}, "overrides": []},
                "targets": [
                    {
                        "refId": "A",
                        "expr": panel["query"],
                        "legendFormat": panel.get("legend", ""),
                        "datasource": source,
                    }
                ],
            }
        )
    return {
        "dashboard": {
            "uid": m.DASHBOARD_UID,
            "title": m.DASHBOARD_TITLE,
            "time": {"from": "now-24h", "to": "now"},
            "refresh": "1m",
            "schemaVersion": 39,
            "panels": panels,
        },
        "folderUid": m.FOLDER_UID,
        "overwrite": True,
        "message": "apply_grafana.py",
    }


def apply_dashboard():
    """Create or replace our dashboard."""
    grafana("POST", "/api/dashboards/db", dashboard_body(datasource_uid()))
    print(f"dashboard: {m.DASHBOARD_TITLE}")


def main():
    """Push the folder, then the rules, then the dashboard."""
    apply_folder()
    apply_rules()
    apply_dashboard()
    print("Grafana is up to date.")


if __name__ == "__main__":
    main()
