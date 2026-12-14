# Quality numbers on the dashboard after every cycle

## Problem

The dashboard proved the fetcher ran (operations, publishes), not what it
collected. The quality numbers (pipeline_health.json) were already recomputed
after every converting cycle, but only reached Kaggle once a day, where the
daily quality gate reads them the next morning. In production no limits were
set, so every cycle logged `overall_healthy=None`.

## Decision

- After every cycle, `write_quality_indicators` also writes
  `fetcher_quality.prom` into app_data (managers/quality_metrics.py). Alloy's
  textfile collector already reads that folder and keeps `fetcher_.+`, so no
  Alloy change is needed.
- The gate's limits move to one file, `scripts/quality_thresholds.env`. The
  gate script reads it (a set variable still wins), and the fetcher gets it
  through `env_file` in docker-compose.yml, so each cycle is judged as the
  gate judges the day.
- dashboard.json gets a "What it collected" row: the last cycle's verdict,
  when it was computed, each indicator against its limit, each indicator
  cycle by cycle, downloads per chain so far today, and new files per hour.

## Notes

- Counts cover the status window: they climb through the day and drop to
  zero after the full clean that follows the publish. One cycle's work is the
  step between two points.
- Per-chain series add about three per enabled chain to Grafana Cloud.
