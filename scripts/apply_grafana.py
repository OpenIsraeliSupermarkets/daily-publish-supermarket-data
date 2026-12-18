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


DASHBOARD_BASE = Path(m.__file__).with_name("dashboard.json")
# "Current job" goes under the base's top row of numbers, which ends here.
INSERT_AT_Y = 5
OUR_FIRST_ID = 100
PROM = {"type": "prometheus", "uid": "${ds_prom}"}
LOKI = {"type": "loki", "uid": "${ds_loki}"}


def current_job_panel(panel_id, y):
    """Each run of an operation, colored by task: at each log line about it
    (started, every minute while running, completed), how long it had run.
    So a run rises from its start time to its full duration, and the run
    going now keeps growing at the right edge."""
    return {
        "id": panel_id,
        "type": "timeseries",
        "title": "Current job",
        "description": (
            "Each shape is one run of an operation, colored by its task "
            "(scrape, parser, publish, mongo, dump-clean: the downloaded files "
            "after every round, full-clean: everything the day made, after "
            "the publish). It starts at the run's start time and rises to how "
            "long the run took; the run going now keeps growing at the right "
            "edge. A red mark is a deploy, with its version; a gray mark is a "
            "restart of the same version."
        ),
        "datasource": LOKI,
        "gridPos": {"x": 0, "y": y, "w": 24, "h": 9},
        "targets": [
            {
                "refId": "A",
                "datasource": LOKI,
                "queryType": "range",
                "maxLines": 5000,
                "expr": m.CURRENT_JOB_QUERY,
            }
        ],
        "transformations": [
            {
                "id": "extractFields",
                "options": {"source": "labels", "format": "auto", "replace": False},
            },
            {
                "id": "filterFieldsByName",
                "options": {"include": {"names": ["Time", "duration_seconds", "task"]}},
            },
            {
                "id": "convertFieldType",
                "options": {
                    "fields": {},
                    "conversions": [
                        {"targetField": "duration_seconds", "destinationType": "number"},
                    ],
                },
            },
            # Loki returns the newest line first; a graph needs time order.
            {"id": "sortBy", "options": {"sort": [{"field": "Time", "desc": False}]}},
            {
                "id": "partitionByValues",
                "options": {
                    "fields": ["task"],
                    "keepFields": False,
                    "naming": {"asLabels": True},
                },
            },
        ],
        "fieldConfig": {
            "defaults": {
                "unit": "s",
                "min": 0,
                "displayName": "${__field.labels.task}",
                "color": {"mode": "palette-classic-by-name"},
                "custom": {
                    "drawStyle": "line",
                    "lineInterpolation": "linear",
                    "lineWidth": 1,
                    "fillOpacity": 60,
                    "showPoints": "always",
                    "pointSize": 4,
                    "spanNulls": False,
                    # A run logs a line a minute; a longer gap is between
                    # two runs, so the line breaks there.
                    "insertNulls": 180000,
                    "stacking": {"group": "A", "mode": "none"},
                },
            },
            "overrides": [
                {
                    "matcher": {"id": "byName", "options": task},
                    "properties": [
                        {"id": "color", "value": {"mode": "fixed", "fixedColor": color}}
                    ],
                }
                for task, color in m.TASK_COLORS.items()
            ],
        },
        "options": {
            "legend": {"displayMode": "list", "placement": "bottom", "showLegend": True},
            "tooltip": {"mode": "multi", "sort": "desc"},
        },
    }


def fetcher_start_annotations(panel_ids):
    """Marks on the given panels where the fetcher started: red for a deploy
    of a new version, gray for a restart of the same one. Hover shows the
    version."""
    marks = []
    for kind, color, text in (
        ("Deploy", "red", "Deployed {{version}} (was {{previous}})"),
        ("Restart", "gray", "Restarted {{version}}"),
    ):
        marks.append(
            {
                "name": f"{kind}s",
                "datasource": LOKI,
                "enable": True,
                "hide": False,
                "iconColor": color,
                "expr": m.FETCHER_START_QUERY.replace("KIND", kind),
                "titleFormat": kind,
                "textFormat": text,
                "tagKeys": "version",
                "filter": {"exclude": False, "ids": list(panel_ids)},
            }
        )
    return marks


def health_panels(first_id, y):
    """A row, our alerts' state, then one graph per DASHBOARD_PANELS entry."""
    panels = [
        {
            "id": first_id,
            "type": "row",
            "title": "Fetcher health and alerts",
            "collapsed": False,
            "panels": [],
            "gridPos": {"x": 0, "y": y, "w": 24, "h": 1},
        },
        {
            "id": first_id + 1,
            "type": "alertlist",
            "title": "Alerts",
            "gridPos": {"x": 0, "y": y + 1, "w": 24, "h": 6},
            "options": {
                "viewMode": "list",
                "stateFilter": {"firing": True, "pending": True, "normal": True},
                "folder": {"uid": m.FOLDER_UID},
                "maxItems": 10,
            },
        },
    ]
    top = y + 7
    for index, panel in enumerate(m.DASHBOARD_PANELS):
        # a panel reads the metrics unless it says it reads the logs
        source = LOKI if panel.get("logs") else PROM
        panels.append(
            {
                "id": first_id + 2 + index,
                "type": "timeseries",
                "title": panel["title"],
                "datasource": source,
                "gridPos": {"x": 12 * (index % 2), "y": top + 8 * (index // 2), "w": 12, "h": 8},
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
    return panels


def bottom(panels):
    """The first free grid row under these panels."""
    return max(p["gridPos"]["y"] + p["gridPos"]["h"] for p in panels)


def make_room(panels, at_y, height):
    """Move every panel at or below grid row at_y down by height."""
    for panel in panels:
        if panel["gridPos"]["y"] >= at_y:
            panel["gridPos"]["y"] += height


def dashboard_body():
    """dashboard.json, with "Current job" under its top row of numbers, its
    deploy and restart marks, and the fetcher's health panels just above its
    Machine row."""
    dashboard = json.loads(DASHBOARD_BASE.read_text(encoding="utf-8"))
    panels = dashboard["panels"]

    # 1. "Current job", under the top row of numbers.
    current_job = current_job_panel(OUR_FIRST_ID, INSERT_AT_Y)
    make_room(panels, INSERT_AT_Y, current_job["gridPos"]["h"])
    panels.append(current_job)

    # 2. The health row and graphs, above the Machine row (or at the end).
    machine = [p for p in panels if p.get("type") == "row" and p["title"] == "Machine"]
    at_y = machine[0]["gridPos"]["y"] if machine else bottom(panels)
    health = health_panels(OUR_FIRST_ID + 1, at_y)
    make_room(panels, at_y, bottom(health) - at_y)
    panels.extend(health)

    dashboard["panels"] = sorted(panels, key=lambda p: (p["gridPos"]["y"], p["gridPos"]["x"]))

    # 3. Deploy and restart marks on "Current job".
    annotations = dashboard.setdefault("annotations", {}).setdefault("list", [])
    annotations.extend(fetcher_start_annotations([current_job["id"]]))

    dashboard["uid"] = m.DASHBOARD_UID
    dashboard["title"] = m.DASHBOARD_TITLE
    return {
        "dashboard": dashboard,
        "folderUid": m.FOLDER_UID,
        "overwrite": True,
        "message": "apply_grafana.py",
    }


def apply_dashboard():
    """Create or replace our dashboard."""
    grafana("POST", "/api/dashboards/db", dashboard_body())
    print(f"dashboard: {m.DASHBOARD_TITLE}")


def main():
    """Push the folder, then the rules, then the dashboard."""
    apply_folder()
    apply_rules()
    apply_dashboard()
    print("Grafana is up to date.")


if __name__ == "__main__":
    main()
