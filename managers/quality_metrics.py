"""Each cycle's quality indicators as Prometheus metrics, for the dashboard.

``write_quality_indicators`` recomputes ``pipeline_health.json`` after every
converting cycle. This writes the same numbers, and the verdict against the
quality gate's limits (scripts/quality_thresholds.env), to
``fetcher_quality.prom`` in app_data, where Alloy's textfile collector picks
them up beside ``fetcher_health.prom`` (observability/config.alloy). The
dashboard's "What it collected" row reads them.

The counts cover the status window, so they climb through the day and go
back to zero when the full clean after the day's publish empties it. What one
cycle added is the step between two points.
"""

from __future__ import annotations

import os
from typing import Any, Dict, List, Optional

from managers.indicators import INDICATORS
from utils import Logger

QUALITY_METRICS_FILE = "fetcher_quality.prom"


def _label(value: Any) -> str:
    """A Prometheus label value, escaped."""
    return str(value).replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n")


def _per_chain_counts(scraper_quality: Dict[str, Any]) -> Dict[str, Dict[str, int]]:
    """Per chain: files seen on the site, downloaded, and failed to download;
    failed listings, and whether the newest listing failed (offline)."""
    counts: Dict[str, Dict[str, int]] = {}
    for iteration in scraper_quality.get("iterations", []):
        for chain, metrics in (iteration.get("scrapers") or {}).items():
            row = counts.setdefault(
                chain,
                {"saw": 0, "downloaded": 0, "failed": 0, "listing_failed": 0, "offline": 0},
            )
            row["listing_failed"] += metrics.get("listing_failed", 0)
            row["offline"] = max(row["offline"], 1 if metrics.get("offline") else 0)
            row["saw"] += metrics.get("saw", 0)
            row["downloaded"] += metrics.get("downloaded", 0)
            row["failed"] += sum(
                1
                for entry in metrics.get("saw_not_downloaded") or []
                if isinstance(entry, dict) and entry.get("reason") == "download_failed"
            )
    return counts


def quality_metrics_text(
    pipeline_health: Dict[str, Any],
    scraper_quality: Dict[str, Any],
    computed_at: float,
) -> str:
    """The cycle's quality as Prometheus text.

    - fetcher_quality_computed_timestamp_seconds: when this cycle's numbers
      were computed.
    - fetcher_quality_healthy: 1 when every judged indicator is within its
      limit, 0 when any is not. Left out when none was judged (no limits set).
    - fetcher_quality_indicator{indicator}: each gate indicator's value.
    - fetcher_quality_indicator_threshold{indicator, op}: its limit (op is
      min, a floor, or max, a ceiling). Left out when no limit is set.
    - fetcher_quality_indicator_ok{indicator}: 1 within the limit, else 0.
      Left out when no limit is set.
    - fetcher_quality_files_seen / _downloaded / _download_failed{chain}:
      files so far in the status window, per chain.
    - fetcher_quality_listing_failed{chain}: times so far in the status
      window that the chain's site did not answer for its file list.
    - fetcher_quality_site_offline{chain}: 1 when the chain's newest scrape
      could not get its file list (the site is offline), else 0.
    """
    thresholds = pipeline_health.get("thresholds") or {}
    lines: List[str] = [
        "# HELP fetcher_quality_computed_timestamp_seconds When the quality indicators were last computed.",
        "# TYPE fetcher_quality_computed_timestamp_seconds gauge",
        f"fetcher_quality_computed_timestamp_seconds {computed_at:.0f}",
    ]

    overall: Optional[bool] = pipeline_health.get("overall_healthy")
    if overall is not None:
        lines += [
            "# HELP fetcher_quality_healthy 1 when every judged quality indicator is within its limit.",
            "# TYPE fetcher_quality_healthy gauge",
            f"fetcher_quality_healthy {1 if overall else 0}",
        ]

    values, limits, oks = [], [], []
    for indicator in INDICATORS:
        value = indicator.value(pipeline_health)
        if value is None:
            continue
        name = _label(indicator.name)
        values.append(f'fetcher_quality_indicator{{indicator="{name}"}} {float(value):g}')
        threshold = thresholds.get(indicator.threshold_key)
        if threshold is None:
            continue
        limits.append(
            f'fetcher_quality_indicator_threshold{{indicator="{name}",op="{indicator.op}"}}'
            f" {float(threshold):g}"
        )
        ok = 1 if indicator.passes(value, threshold) else 0
        oks.append(f'fetcher_quality_indicator_ok{{indicator="{name}"}} {ok}')
    if values:
        lines += [
            "# HELP fetcher_quality_indicator A quality gate indicator's value this cycle.",
            "# TYPE fetcher_quality_indicator gauge",
            *values,
        ]
    if limits:
        lines += [
            "# HELP fetcher_quality_indicator_threshold The quality gate's limit for the indicator.",
            "# TYPE fetcher_quality_indicator_threshold gauge",
            *limits,
            "# HELP fetcher_quality_indicator_ok 1 when the indicator is within its limit.",
            "# TYPE fetcher_quality_indicator_ok gauge",
            *oks,
        ]

    counts = _per_chain_counts(scraper_quality)
    for metric, key, help_text in (
        ("fetcher_quality_files_seen", "saw", "Files the chain's site listed so far in the status window."),
        ("fetcher_quality_files_downloaded", "downloaded", "Files downloaded so far in the status window."),
        ("fetcher_quality_files_download_failed", "failed", "Files that failed to download so far in the status window."),
        ("fetcher_quality_listing_failed", "listing_failed", "Failed listings of the chain's site so far in the status window."),
        ("fetcher_quality_site_offline", "offline", "1 when the chain's newest scrape could not get its file list."),
    ):
        if not counts:
            break
        lines += [f"# HELP {metric} {help_text}", f"# TYPE {metric} gauge"]
        lines += [
            f'{metric}{{chain="{_label(chain)}"}} {counts[chain][key]}'
            for chain in sorted(counts)
        ]
    return "\n".join(lines) + "\n"


def write_quality_metrics(
    metrics_folder: str,
    pipeline_health: Dict[str, Any],
    scraper_quality: Dict[str, Any],
    computed_at: float,
) -> None:
    """Write fetcher_quality.prom atomically. A failure is logged, never raised:
    the dashboard missing a cycle must not stop the pipeline."""
    try:
        text = quality_metrics_text(pipeline_health, scraper_quality, computed_at)
        os.makedirs(metrics_folder, exist_ok=True)
        path = os.path.join(metrics_folder, QUALITY_METRICS_FILE)
        # The collector reads only *.prom, so the .tmp file is never half read.
        tmp_path = path + ".tmp"
        with open(tmp_path, "w", encoding="utf-8") as handle:
            handle.write(text)
        os.replace(tmp_path, path)
    except Exception as error:  # pylint: disable=broad-exception-caught
        Logger.error("Could not write the quality metrics: %s", error)
