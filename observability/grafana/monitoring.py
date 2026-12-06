"""What Grafana Cloud watches on home-server's data-fetcher, as code (#222).

Read by scripts/apply_grafana.py, which pushes it to the Grafana Cloud stack.
Change a threshold here, in a PR; edits made in the Grafana UI are overwritten
on the next apply. Design: docs/decisions/222-home-server-alerts.md.

Two parts:
  1. ALERTS: six critical rules. They reach the Discord alerts channel
     through the stack's notification policy, which supermarket-pipeline owns.
  2. DASHBOARD_PANELS: the "home-server data-fetcher" dashboard.

Every series and log line comes from home-server's Alloy
(observability/config.alloy, #213), labelled host="home-server". What the
fetcher did (scraped, published) is read from its log; the fetcher writes
nothing just for monitoring.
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


# The data-fetcher's log in Loki, as Alloy labels it (#213).
FETCHER_LOG = f'{{{HOME_SERVER},container="data-fetcher"}}'

# The lines the fetcher already writes after each operation
# (publishers/dag_publisher.py). The fetcher writes nothing just for Grafana;
# a test (scripts/tests/test_apply_grafana.py) pins these lines to the code.
DONE_LINE = "Done the operation={operation}"
FAILED_LINE = "Operation {operation} failed"


def times_done(operation, window):
    """How many times the fetcher logged that `operation` ended well in `window`.

    No line in the window gives no data, and those rules fire on no data.
    """
    line = DONE_LINE.format(operation=operation)
    return f'sum(count_over_time({FETCHER_LOG} |= "{line}" [{window}]))'


# ---------------------------------------------------------------------------
# 1. Alerts. Critical only.
#
# Each rule is: a query that returns one number, on the metrics ("prometheus",
# PromQL) or on the fetcher's log ("loki", LogQL); a comparison; and how long
# it must hold before the alert fires ("for"). "no_data_fires" says what to do
# when the query returns nothing.
# ---------------------------------------------------------------------------

ALERTS = [
    # home-server stopped sending metrics: the host, Docker or Alloy is down.
    {
        "uid": "home-server-silent",
        "title": "home-server silent",
        "source": "prometheus",
        "query": f"count(up{{{HOME_SERVER}}} == 1)",
        "fires_when": ("lt", 1),
        "for": "10m",
        "no_data_fires": True,
        "summary": "No metrics from home-server for 10 minutes.",
    },
    # No "Done the operation=scraping" line for 6 hours. An iteration is a
    # scrape plus a 30 min wait, so this is about two missed iterations in a row.
    {
        "uid": "home-server-no-scrape",
        "title": "No successful scrape",
        "source": "loki",
        "query": times_done("scraping", "6h"),
        "fires_when": ("lt", 1),
        "for": "5m",
        "no_data_fires": True,
        "summary": "home-server's data-fetcher has not scraped successfully for 6 hours.",
    },
    # No "Done the operation=publishing" line for 26 hours: the daily publish
    # to Kaggle was missed (24 h, plus 2 h of slack for a long run).
    {
        "uid": "home-server-no-publish",
        "title": "No successful publish",
        "source": "loki",
        "query": times_done("publishing", "26h"),
        "fires_when": ("lt", 1),
        "for": "5m",
        "no_data_fires": True,
        "summary": "home-server's data-fetcher has not published to Kaggle for 26 hours.",
    },
    # The data-fetcher container is not running: cAdvisor stops reporting a
    # stopped container, while home-server itself still sends metrics.
    {
        "uid": "home-server-fetcher-down",
        "title": "data-fetcher not running",
        "source": "prometheus",
        "query": f"count(container_memory_working_set_bytes{{{FETCHER}}})",
        "fires_when": ("lt", 1),
        "for": "5m",
        "no_data_fires": True,
        "summary": "home-server's data-fetcher container has not been running for 5 minutes.",
    },
    # The data-fetcher keeps restarting: Docker restarts it when it exits,
    # including the #192 stall exit, so a stuck or crashing fetcher shows up
    # as restarts. More than 2 in an hour fires.
    {
        "uid": "home-server-fetcher-restarting",
        "title": "data-fetcher keeps restarting",
        "source": "prometheus",
        "query": f"max(changes(container_start_time_seconds{{{FETCHER}}}[1h]))",
        "fires_when": ("gt", 2),
        "for": "0m",
        "no_data_fires": False,
        "summary": "home-server's data-fetcher restarted more than twice in the last hour.",
    },
    # The fetcher is near its memory limit (4G by default): an OOM kill is
    # close. Then decide whether it needs a fresh process per iteration.
    {
        "uid": "home-server-fetcher-memory",
        "title": "data-fetcher near memory limit",
        "source": "prometheus",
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
# A run's whole log is in Explore, Loki data source:
#   {host="home-server", container="data-fetcher"}
# ---------------------------------------------------------------------------

DASHBOARD_PANELS = [
    {
        "title": "Operations done, per hour",
        "source": "loki",
        "query": (
            "sum by (operation) (count_over_time("
            f'{FETCHER_LOG} |= "Done the operation="'
            r" | regexp `Done the operation=(?P<operation>\S+)` [1h]))"
        ),
        "unit": "short",
        "legend": "{{operation}}",
    },
    {
        "title": "Operations failed, per hour",
        "source": "loki",
        "query": (
            "sum by (operation) (count_over_time("
            rf"{FETCHER_LOG} |~ `Operation \S+ failed`"
            r" | regexp `Operation (?P<operation>\S+) failed` [1h]))"
        ),
        "unit": "short",
        "legend": "{{operation}}",
    },
    {
        "title": "Memory by container",
        "source": "prometheus",
        "query": f"container_memory_working_set_bytes{{{HOME_SERVER}}}",
        "unit": "bytes",
        "legend": "{{name}}",
    },
    {
        "title": "CPU by container (cores)",
        "source": "prometheus",
        "query": (
            "sum by (name)"
            f" (rate(container_cpu_usage_seconds_total{{{HOME_SERVER}}}[5m]))"
        ),
        "unit": "short",
        "legend": "{{name}}",
    },
    {
        "title": "data-fetcher memory (% of limit)",
        "source": "prometheus",
        "query": (
            f"100 * max(container_memory_working_set_bytes{{{FETCHER}}})"
            f" / max(container_spec_memory_limit_bytes{{{FETCHER}}})"
        ),
        "unit": "percent",
    },
    {
        "title": "data-fetcher restarts, per hour",
        "source": "prometheus",
        "query": f"max(changes(container_start_time_seconds{{{FETCHER}}}[1h]))",
        "unit": "short",
    },
    {
        "title": "Disk free on / (%)",
        "source": "prometheus",
        "query": (
            f'100 * node_filesystem_avail_bytes{{{HOME_SERVER},mountpoint="/"}}'
            f' / node_filesystem_size_bytes{{{HOME_SERVER},mountpoint="/"}}'
        ),
        "unit": "percent",
    },
]
