"""Tests for the per-cycle quality metrics the dashboard reads."""

import os

from managers.quality_metrics import (
    QUALITY_METRICS_FILE,
    quality_metrics_text,
    write_quality_metrics,
)

THRESHOLDS = {
    "scraper_download_success_rate_min": 0.95,
    "scraper_no_data_scrapers_max": 0,
    "parser_parse_success_rate_min": 0.98,
    "unparsed_downloads_max": 0,
    "end_to_end_coverage_rate_min": 0.99,
    "not_in_csv_max": 0,
}


def _health(overall=True, download_rate=1.0, thresholds=None):
    return {
        "thresholds": THRESHOLDS if thresholds is None else thresholds,
        "overall_healthy": overall,
        "scraper": {
            "attempted_download_success_rate": download_rate,
            "scrapers_with_no_data": 0,
        },
        "parser": {"parse_success_rate": 1.0},
        "unparsed_downloads": {"total_files": 0, "by_chain": []},
        "end_to_end_coverage": {"coverage_rate": 1.0, "buckets": {}},
    }


SCRAPER_QUALITY = {
    "iterations": [
        {
            "scrapers": {
                "SHUFERSAL": {
                    "saw": 10,
                    "downloaded": 8,
                    "saw_not_downloaded": [
                        {"file_name": "a", "reason": "download_failed"},
                        {"file_name": "b", "reason": "skipped_by_filter"},
                    ],
                },
                "VICTORY": {"saw": 0, "downloaded": 0, "no_data": True},
            }
        }
    ]
}


def _metrics(text):
    """{'name{labels}': value} for every sample line."""
    samples = {}
    for line in text.splitlines():
        if line and not line.startswith("#"):
            key, value = line.rsplit(" ", 1)
            samples[key] = float(value)
    return samples


def test_reports_counts_per_chain():
    samples = _metrics(quality_metrics_text(_health(), SCRAPER_QUALITY, 1700000000))
    assert samples['fetcher_quality_files_seen{chain="SHUFERSAL"}'] == 10
    assert samples['fetcher_quality_files_downloaded{chain="SHUFERSAL"}'] == 8
    assert samples['fetcher_quality_files_download_failed{chain="SHUFERSAL"}'] == 1
    assert samples['fetcher_quality_files_downloaded{chain="VICTORY"}'] == 0
    assert samples["fetcher_quality_computed_timestamp_seconds"] == 1700000000


def test_reports_failed_listings_and_offline_sites():
    quality = {
        "iterations": [
            {
                "scrapers": {
                    "RAMI_LEVY": {"saw": 0, "downloaded": 0, "listing_failed": 3, "offline": True},
                    "SHUFERSAL": {"saw": 10, "downloaded": 10, "listing_failed": 1, "offline": False},
                    "VICTORY": {"saw": 5, "downloaded": 5},
                }
            }
        ]
    }
    samples = _metrics(quality_metrics_text(_health(), quality, 0))
    assert samples['fetcher_quality_listing_failed{chain="RAMI_LEVY"}'] == 3
    assert samples['fetcher_quality_site_offline{chain="RAMI_LEVY"}'] == 1
    assert samples['fetcher_quality_listing_failed{chain="SHUFERSAL"}'] == 1
    assert samples['fetcher_quality_site_offline{chain="SHUFERSAL"}'] == 0
    assert samples['fetcher_quality_site_offline{chain="VICTORY"}'] == 0


def test_reports_each_indicator_with_its_limit_and_verdict():
    text = quality_metrics_text(_health(download_rate=0.9), SCRAPER_QUALITY, 0)
    samples = _metrics(text)
    rate = 'indicator="attempted_download_success_rate"'
    assert samples[f"fetcher_quality_indicator{{{rate}}}"] == 0.9
    assert samples[f'fetcher_quality_indicator_threshold{{{rate},op="min"}}'] == 0.95
    assert samples[f"fetcher_quality_indicator_ok{{{rate}}}"] == 0
    assert samples['fetcher_quality_indicator_ok{indicator="parse_success_rate"}'] == 1


def test_overall_verdict():
    assert _metrics(quality_metrics_text(_health(True), {}, 0))["fetcher_quality_healthy"] == 1
    assert _metrics(quality_metrics_text(_health(False), {}, 0))["fetcher_quality_healthy"] == 0


def test_without_limits_reports_values_but_no_verdict():
    text = quality_metrics_text(_health(overall=None, thresholds={}), {}, 0)
    assert "fetcher_quality_indicator{" in text
    assert "fetcher_quality_healthy" not in text
    assert "fetcher_quality_indicator_ok" not in text
    assert "fetcher_quality_indicator_threshold" not in text


def test_writes_the_file_atomically(tmp_path):
    write_quality_metrics(str(tmp_path), _health(), SCRAPER_QUALITY, 0)
    assert sorted(os.listdir(tmp_path)) == [QUALITY_METRICS_FILE]
    assert "fetcher_quality_healthy 1" in (tmp_path / QUALITY_METRICS_FILE).read_text()


def test_a_write_failure_does_not_raise(tmp_path):
    blocker = tmp_path / "not_a_folder"
    blocker.write_text("")
    write_quality_metrics(str(blocker), _health(), SCRAPER_QUALITY, 0)
