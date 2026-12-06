"""What Grafana Cloud watches on home-server's data-fetcher, as code (#222).

Read by scripts/apply_grafana.py, which pushes it to the Grafana Cloud stack.
Change a threshold here, in a PR; edits made in the Grafana UI are overwritten
on the next apply. Design: docs/decisions/222-home-server-alerts.md.

Two parts:
  1. ALERTS: six critical rules. They reach the Discord alerts channel
     through the stack's notification policy, which supermarket-pipeline owns.
  2. DASHBOARD_PANELS: the "home-server data-fetcher" dashboard.

Every series comes from home-server's Alloy (observability/config.alloy, #213),
labelled host="home-server".
"""

# ---------------------------------------------------------------------------
# Names shared by the parts below.
# ---------------------------------------------------------------------------

HOME_SERVER = 'host="home-server"'
# The data-fetcher container, as cAdvisor names it.
FETCHER = f'{HOME_SERVER},name="data-fetcher"'

# Our own folder, rule group and dashboard, apart from supermarket-pipeline's
# "Prod monitoring", so neither apply overwrites the other.
FOLDER_UID = "home-server-fetcher"
FOLDER_TITLE = "home-server data-fetcher"
RULE_GROUP = "home-server-critical"
DASHBOARD_UID = "home-server-fetcher"
DASHBOARD_TITLE = "home-server data-fetcher"


def hours_since_success(operation):
    """Hours since the fetcher's `operation` last succeeded.

    The fetcher writes the timestamp after each successful operation
    (utils/run_metrics.py). `or vector(0)` makes a metric that was never
    written count as "never", so the alert fires instead of staying quiet.
    """
    return (
        "(time() - (max(fetcher_operation_last_success_timestamp_seconds"
        f'{{{HOME_SERVER},operation="{operation}"}}) or vector(0))) / 3600'
    )


# ---------------------------------------------------------------------------
# 1. Alerts. Critical only.
#
# Each rule is: a PromQL query that returns one number, a comparison, and how
# long it must hold before the alert fires ("for"). "no_data_fires" says what
# to do when the query returns nothing.
# ---------------------------------------------------------------------------

ALERTS = [
    # home-server stopped sending metrics: the host, Docker or Alloy is down.
    {
        "uid": "home-server-silent",
        "title": "home-server silent",
        "query": f"count(up{{{HOME_SERVER}}} == 1)",
        "fires_when": ("lt", 1),
        "for": "10m",
        "no_data_fires": True,
        "summary": "No metrics from home-server for 10 minutes.",
    },
    # No successful scrape for 6 hours. An iteration is a scrape plus a 30 min
    # wait, so this is about two missed iterations in a row.
    {
        "uid": "home-server-no-scrape",
        "title": "No successful scrape",
        "query": hours_since_success("scraping"),
        "fires_when": ("gt", 6),
        "for": "5m",
        "no_data_fires": False,
        "summary": "home-server's data-fetcher has not scraped successfully for 6 hours.",
    },
    # No successful publish to Kaggle for 26 hours: the daily publish was
    # missed (24 h, plus 2 h of slack for a long run).
    {
        "uid": "home-server-no-publish",
        "title": "No successful publish",
        "query": hours_since_success("publishing"),
        "fires_when": ("gt", 26),
        "for": "5m",
        "no_data_fires": False,
        "summary": "home-server's data-fetcher has not published to Kaggle for 26 hours.",
    },
    # The data-fetcher container is not running: cAdvisor stops reporting a
    # stopped container, while home-server itself still sends metrics.
    {
        "uid": "home-server-fetcher-down",
        "title": "data-fetcher not running",
        "query": f"count(container_memory_working_set_bytes{{{FETCHER}}})",
        "fires_when": ("lt", 1),
        "for": "5m",
        "no_data_fires": True,
        "summary": "home-server's data-fetcher container has not been running for 5 minutes.",
    },
    # The fetcher's own health check (#192) failed, or stopped being written
    # (its monitor writes every minute). 1 = healthy and checked in the last
    # 10 minutes, 0 otherwise. It also fails after a failed operation.
    {
        "uid": "home-server-fetcher-unhealthy",
        "title": "data-fetcher unhealthy",
        "query": (
            f"(max(fetcher_healthy{{{HOME_SERVER}}})"
            f" and on() (time() - max(fetcher_health_checked_timestamp_seconds{{{HOME_SERVER}}}) < 600))"
            " or on() vector(0)"
        ),
        "fires_when": ("lt", 1),
        "for": "15m",
        "no_data_fires": True,
        "summary": "home-server's data-fetcher has been unhealthy for 15 minutes.",
    },
    # The fetcher is near its memory limit (4G by default): an OOM kill is
    # close. Then decide whether it needs a fresh process per iteration.
    {
        "uid": "home-server-fetcher-memory",
        "title": "data-fetcher near memory limit",
        "query": (
            f"max(container_memory_working_set_bytes{{{FETCHER}}})"
            f" / max(container_spec_memory_limit_bytes{{{FETCHER}}})"
        ),
        "fires_when": ("gt", 0.85),
        "for": "15m",
        "no_data_fires": False,
        "summary": "home-server's data-fetcher has used over 85% of its memory limit for 15 minutes.",
    },
]


# ---------------------------------------------------------------------------
# 2. The dashboard: the alerts' state on top, then one 24-hour graph each.
# The run logs are in Explore, Loki data source:
#   {host="home-server", container="data-fetcher"} | run="<run id>"
# ---------------------------------------------------------------------------

DASHBOARD_PANELS = [
    {
        "title": "Hours since last success, per operation",
        "query": (
            "(time() - max by (operation)"
            f" (fetcher_operation_last_success_timestamp_seconds{{{HOME_SERVER}}})) / 3600"
        ),
        "unit": "h",
        "legend": "{{operation}}",
    },
    {
        "title": "Memory by container",
        "query": f"container_memory_working_set_bytes{{{HOME_SERVER}}}",
        "unit": "bytes",
        "legend": "{{name}}",
    },
    {
        "title": "CPU by container (cores)",
        "query": (
            "sum by (name)"
            f" (rate(container_cpu_usage_seconds_total{{{HOME_SERVER}}}[5m]))"
        ),
        "unit": "short",
        "legend": "{{name}}",
    },
    {
        "title": "data-fetcher memory (% of limit)",
        "query": (
            f"100 * max(container_memory_working_set_bytes{{{FETCHER}}})"
            f" / max(container_spec_memory_limit_bytes{{{FETCHER}}})"
        ),
        "unit": "percent",
    },
    {
        "title": "data-fetcher healthy (1 = yes)",
        "query": f"max(fetcher_healthy{{{HOME_SERVER}}})",
        "unit": "short",
    },
    {
        "title": "Disk free on / (%)",
        "query": (
            f'100 * node_filesystem_avail_bytes{{{HOME_SERVER},mountpoint="/"}}'
            f' / node_filesystem_size_bytes{{{HOME_SERVER},mountpoint="/"}}'
        ),
        "unit": "percent",
    },
]
