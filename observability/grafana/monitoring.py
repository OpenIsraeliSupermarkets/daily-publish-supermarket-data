"""What Grafana Cloud watches on the daily publish's data-fetcher, as code.

scripts/apply_grafana.py pushes this to the Grafana Cloud stack
(.github/workflows/grafana_apply.yml). Change a rule here, in a PR: edits made
in the Grafana UI are replaced on the next apply. Design:
docs/decisions/fetcher-health-alerts.md.

Two parts:
  1. ALERTS: what notifies Sefi. A firing alert goes through the stack's
     notification policy and contact point, which this repo does not touch.
  2. The "Daily publish: data-fetcher" dashboard: dashboard.json beside this
     file (the log, publish and scrape results, and the machine), with
     CURRENT_JOB and DASHBOARD_PANELS added under its top row of numbers.
     Edit dashboard.json for the rest; changes made in the Grafana UI are
     replaced on the next apply.

The series come from Alloy on the production machine
(observability/config.alloy):
  - fetcher_*: the data-fetcher's health monitor writes them every minute
    (utils/heartbeat.py, fetcher_health.prom);
  - fetcher_quality_*: what each cycle collected and its quality verdict,
    written after every cycle (managers/quality_metrics.py,
    fetcher_quality.prom), drawn in dashboard.json's "What it collected" row;
  - up and container_*: Alloy's own scrape and cAdvisor.
Every series carries pipeline="daily-publish" and env="production"; the host
label is left out, so moving to another machine needs no change here.
"""

# ---------------------------------------------------------------------------
# Names shared by the parts below.
# ---------------------------------------------------------------------------

PRODUCTION = 'pipeline="daily-publish",env="production"'
# The data-fetcher container, as cAdvisor names it.
FETCHER_CONTAINER = f'{PRODUCTION},name="data-fetcher"'

# Our own folder, rule group and dashboard, apart from anything else in the
# stack, so no other apply overwrites them.
FOLDER_UID = "daily-publish-fetcher"
FOLDER_TITLE = "Daily publish: data-fetcher"
RULE_GROUP = "daily-publish-fetcher"
DASHBOARD_UID = "daily-publish-fetcher"
DASHBOARD_TITLE = "Daily publish: data-fetcher"


def hours_since_success(operation):
    """Seconds since `operation` last ended well. The fetcher keeps the last
    success across restarts; the 3-day window only matters if the series
    disappeared, which the "health not reported" alert catches first."""
    return (
        "time() - max(max_over_time("
        f'fetcher_operation_last_success_timestamp_seconds{{{PRODUCTION},operation="{operation}"}}'
        "[3d]))"
    )


def hours_since_success_or_first_report(operation):
    """Like hours_since_success, but when `operation` has never ended well
    it counts from the fetcher's first health report in the last 3 days. A
    fresh install that never publishes has no success to count from; without
    this the alert has no data and stays quiet (found 2026-12-14)."""
    return (
        f"({hours_since_success(operation)}) or (time() - min(min_over_time("
        f"fetcher_health_checked_timestamp_seconds{{{PRODUCTION}}}[3d])))"
    )


# ---------------------------------------------------------------------------
# 1. Alerts.
#
# Each rule is: a PromQL query that returns one number per series; a
# comparison; and how long it must hold before the alert fires ("for").
# "no_data_fires" says what to do when the query returns nothing. A summary
# may name a label of the series, like {{ $labels.operation }}.
# ---------------------------------------------------------------------------

ALERTS = [
    # The machine stopped sending anything: it, Docker or Alloy is down.
    {
        "uid": "daily-publish-silent",
        "title": "Production machine silent",
        "query": f"count(up{{{PRODUCTION}}} == 1)",
        "fires_when": ("lt", 1),
        "for": "10m",
        "no_data_fires": True,
        "summary": "No metrics from the daily publish's production machine for 10 minutes. The machine, Docker or Alloy is down.",
    },
    # The fetcher's health monitor writes every minute. No fresh report means
    # the container is stopped or the monitor died. The deploy restarts the
    # container in about a minute, well inside the 15 minutes this allows.
    {
        "uid": "daily-publish-health-missing",
        "title": "data-fetcher health not reported",
        "query": f"max(time() - fetcher_health_checked_timestamp_seconds{{{PRODUCTION}}})",
        "fires_when": ("gt", 600),
        "for": "5m",
        "no_data_fires": True,
        "summary": "The data-fetcher has not reported its health for 15 minutes. Its container is stopped or its health monitor died.",
    },
    # The fetcher made no progress for an hour, the same limit its own health
    # check uses (HEALTHCHECK_MAX_AGE_SECONDS). After 2 hours it exits and
    # Docker restarts it (FETCHER_STALL_EXIT_MINUTES).
    {
        "uid": "daily-publish-fetcher-stalled",
        "title": "data-fetcher stalled",
        "query": f"max(fetcher_idle_seconds{{{PRODUCTION}}})",
        "fires_when": ("gt", 3600),
        "for": "5m",
        "no_data_fires": False,
        "summary": "The data-fetcher has made no progress for over an hour. It restarts itself after 2 hours.",
    },
    # An operation's last run failed. One alert per operation.
    {
        "uid": "daily-publish-operation-failed",
        "title": "data-fetcher operation failed",
        "query": f"max by (operation) (fetcher_operation_failed{{{PRODUCTION}}})",
        "fires_when": ("gt", 0),
        "for": "0m",
        "no_data_fires": False,
        "summary": "The data-fetcher's {{ $labels.operation }} step failed. It clears when the next run of that step succeeds.",
    },
    # The daily publish to Kaggle was missed: 24 hours, plus 2 of slack. On a
    # fresh install with no publish yet, it counts from the first health
    # report, so a fetcher that never publishes still fires.
    {
        "uid": "daily-publish-no-publish",
        "title": "No publish to Kaggle for 26 hours",
        "query": hours_since_success_or_first_report("publishing"),
        "fires_when": ("gt", 26 * 3600),
        "for": "5m",
        "no_data_fires": False,
        "summary": "The data-fetcher has not published to Kaggle for over 26 hours.",
    },
    # No scrape ended well for 6 hours: several missed runs in a row.
    {
        "uid": "daily-publish-no-scrape",
        "title": "No successful scrape for 6 hours",
        "query": hours_since_success("scraping"),
        "fires_when": ("gt", 6 * 3600),
        "for": "5m",
        "no_data_fires": False,
        "summary": "The data-fetcher has not finished a scrape for over 6 hours.",
    },
    # The container keeps restarting: crashes, out-of-memory kills, or the
    # stall exit above.
    {
        "uid": "daily-publish-fetcher-restarting",
        "title": "data-fetcher keeps restarting",
        "query": f"max(changes(container_start_time_seconds{{{FETCHER_CONTAINER}}}[1h]))",
        "fires_when": ("gt", 2),
        "for": "0m",
        "no_data_fires": False,
        "summary": "The data-fetcher container restarted more than twice in the last hour.",
    },
]


# ---------------------------------------------------------------------------
# 2. The dashboard. dashboard.json is the base; these panels go under its top
#    row of numbers: "Current job", then the alerts' state and one graph each.
# ---------------------------------------------------------------------------

# "Current job": each run of an operation, colored by task, while it runs and
# after. The fetcher logs task, started_at and duration_seconds when an
# operation starts, every minute while it runs, and when it ends
# (utils/heartbeat.py), so each run rises from its start time to its full
# duration and the run going now keeps growing. Runs logged before that have
# only the line at the end, or none.
CURRENT_JOB_QUERY = (
    '{pipeline="daily-publish", env="$env", host=~"$host", container="data-fetcher"}'
    ' |~ "Heartbeat: (Started|Running|Completed) operation" |= "duration_seconds="'
    " | regexp `task=(?P<task>\\S+) started_at=(?P<started_at>\\S+)"
    " duration_seconds=(?P<duration_seconds>[0-9.]+)`"
)
# The fetcher's start lines (utils/heartbeat.py log_fetcher_start), drawn as
# marks on "Current job": a deploy of a new version, or a restart of the same.
FETCHER_START_QUERY = (
    '{pipeline="daily-publish", env="$env", host=~"$host", container="data-fetcher"}'
    ' |= "Heartbeat: Fetcher started kind=KIND "'
    " | regexp `version=(?P<version>\\S+) previous=(?P<previous>\\S+)`"
)
TASK_COLORS = {
    "scrape": "blue",
    "parser": "purple",
    "publish": "green",
    "dump-clean": "orange",
    "full-clean": "red",
    "mongo": "yellow",
    "kafka": "yellow",
}

DASHBOARD_PANELS = [
    {
        "title": "Healthy (1) or not (0)",
        "query": f"max(fetcher_healthy{{{PRODUCTION}}})",
        "unit": "short",
    },
    {
        "title": "Minutes since the last progress",
        "query": f"max(fetcher_idle_seconds{{{PRODUCTION}}}) / 60",
        "unit": "short",
    },
    {
        "title": "Hours since each operation last ended well",
        "query": (
            "(time() - max by (operation) "
            f"(fetcher_operation_last_success_timestamp_seconds{{{PRODUCTION}}})) / 3600"
        ),
        "unit": "short",
        "legend": "{{operation}}",
    },
    {
        "title": "Failed operations",
        "query": f"max by (operation) (fetcher_operation_failed{{{PRODUCTION}}})",
        "unit": "short",
        "legend": "{{operation}}",
    },
    {
        # One line per version the fetcher ran; the legend names it
        # (FETCHER_VERSION, the image tag baked into the image at build time).
        "title": "Running version",
        "query": f"max by (version) (fetcher_build_info{{{PRODUCTION}}})",
        "unit": "short",
        "legend": "{{version}}",
    },
    {
        # 0 when the fetcher's previous process was stopped in the middle of an
        # operation (a deploy that did not wait, a crash, a stall exit); the
        # next panel names the operation. Kept until the next start.
        "title": "Last start clean (1) or cut an operation (0)",
        "query": f"min(fetcher_last_start_clean{{{PRODUCTION}}})",
        "unit": "short",
    },
    {
        "title": "Operation the last start cut",
        "query": f"max by (operation) (fetcher_last_start_cut_operation{{{PRODUCTION}}})",
        "unit": "short",
        "legend": "{{operation}}",
    },
    {
        # Source file names the fetcher couldn't read into chain id, store and
        # date (data_models/file_details.py UNREADABLE_NAME), one line per name. Should stay empty:
        # the parser skips files whose names it can't read. Read from the logs.
        "title": "Unreadable source file names, per hour",
        "query": (
            f'sum by (file_name) (count_over_time({{{PRODUCTION},container="data-fetcher"}}'
            ' |= "Unreadable source file name:"'
            " | regexp `file_name=(?P<file_name>\\S+)` [1h]))"
        ),
        "unit": "short",
        "legend": "{{file_name}}",
        "logs": True,
    },
    {
        "title": "data-fetcher memory (% of limit)",
        "query": (
            f"100 * max(container_memory_working_set_bytes{{{FETCHER_CONTAINER}}})"
            f" / max(container_spec_memory_limit_bytes{{{FETCHER_CONTAINER}}})"
        ),
        "unit": "percent",
    },
    {
        "title": "data-fetcher restarts, per hour",
        "query": f"max(changes(container_start_time_seconds{{{FETCHER_CONTAINER}}}[1h]))",
        "unit": "short",
    },
]
