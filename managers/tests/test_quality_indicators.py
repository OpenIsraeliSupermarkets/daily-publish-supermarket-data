"""Tests for scrape/parse quality indicator computation."""

import json
import os
from datetime import datetime

import pytest
from il_supermarket_scarper import DumpFolderNames, FileTypesFilters

from managers.indicators.scraping import scraper_section
from managers.quality_indicators import (
    PARSER_QUALITY_FILENAME,
    PIPELINE_HEALTH_FILENAME,
    SCRAPER_QUALITY_FILENAME,
    assess_published_health,
    collect_parse_problem_filenames,
    collect_parse_run_parameters,
    collect_scrape_problem_filenames,
    collect_scrape_run_parameters,
    compute_re_download,
    compute_unparsed_downloads,
    compute_improvement_priorities,
    compute_parser_quality,
    compute_pipeline_health,
    compute_scraper_quality,
    generalize_filename_patterns,
    select_quality_issue_candidates,
    write_quality_indicators,
)


def _write_json(path: str, payload: dict) -> None:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8") as handle:
        json.dump(payload, handle, default=str)


def _scraper_status(
    task_id: str,
    started_at: datetime,
    saw_files: list[str],
    downloaded_files: list[str],
    failed_downloads: list[tuple[str, str]] | None = None,
    limit: int | None = None,
    saw_links: dict[str, str] | None = None,
    files_requested: list[str] | None = None,
    when_date: datetime | None = None,
    save_decisions: dict[str, str] | None = None,
    collected_files: list[str] | None = None,
) -> dict:
    saw_links = saw_links or {}
    events = [
        {
            "task_id": task_id,
            "status": "saw",
            "system_timestamp": started_at.isoformat(),
            "file_name": name,
            "link": saw_links.get(name),
            "size": None,
        }
        for name in saw_files
    ]
    events.extend(
        {
            "task_id": task_id,
            "status": "collected",
            "system_timestamp": started_at.isoformat(),
            "file_name": name,
        }
        for name in collected_files or []
    )
    decisions = save_decisions or {}
    events.extend(
        {
            "task_id": task_id,
            "status": "downloaded",
            "system_timestamp": started_at.isoformat(),
            "file_name": name,
            "downloaded_successfully": True,
            "extracted_successfully": True,
            "error_message": None,
            "restart_and_retry": False,
            "save_decision": decisions.get(name),
        }
        for name in downloaded_files
    )
    for file_name, error in failed_downloads or []:
        events.append(
            {
                "task_id": task_id,
                "status": "downloaded",
                "system_timestamp": started_at.isoformat(),
                "file_name": file_name,
                "downloaded_successfully": False,
                "extracted_successfully": False,
                "error_message": error,
                "restart_and_retry": False,
            }
        )
    verified = [
        {
            "task_id": task_id,
            "file_name": name,
            "system_timestamp": started_at.isoformat(),
            "listing_hash": f"hash-{name}",
            "content_sha256": f"sha-{name}",
            "save_decision": decisions.get(name, "save"),
        }
        for name in downloaded_files
    ]
    return {
        "global_status": [
            {
                "task_id": task_id,
                "status": "started",
                "system_timestamp": started_at.isoformat(),
                "limit": limit,
                "files_requested": files_requested,
                "when_date": when_date.isoformat() if when_date else None,
                "filter_null": False,
                "filter_zero": False,
            }
        ],
        "events": events,
        "verified_downloads": verified,
    }


def _parser_status(
    task_id: str,
    started_at: datetime,
    processed: list[tuple[str, int]],
    skipped: list[str] | None = None,
    failed: list[str] | None = None,
) -> dict:
    events = [
        {
            "status": "processed",
            "system_timestamp": started_at.isoformat(),
            "file_name": file_name,
            "store_folder": "bareket",
            "file_type": "PRICE_FILE",
            "row_count": row_count,
            "task_id": task_id,
        }
        for file_name, row_count in processed
    ]
    for file_name in skipped or []:
        events.append(
            {
                "status": "skipped",
                "system_timestamp": started_at.isoformat(),
                "file_name": file_name,
                "store_folder": "bareket",
                "file_type": "PRICE_FILE",
                "task_id": task_id,
            }
        )
    for file_name in failed or []:
        events.append(
            {
                "status": "failed",
                "system_timestamp": started_at.isoformat(),
                "file_name": file_name,
                "store_folder": "bareket",
                "file_type": "PRICE_FILE",
                "error": "parse error",
                "trace": "",
                "row_count": 0,
                "task_id": task_id,
            }
        )
    return {
        "global_status": [
            {
                "status": "started",
                "system_timestamp": started_at.isoformat(),
                "limit": None,
                "scraper": "BAREKET",
                "files_types": "PRICE_FILE",
                "task_id": task_id,
            },
            {
                "status": "completed",
                "system_timestamp": started_at.isoformat(),
                "store_name": "BAREKET",
                "files_types": "PRICE_FILE",
                "had_errors": False,
                "output_path": "/tmp/out.csv",
                "total_files": len(processed),
                "task_id": task_id,
            },
        ],
        "events": events,
    }


@pytest.fixture
def status_dirs(tmp_path):
    scraping = tmp_path / "scraping_status"
    converting = tmp_path / "converting_status"
    quality = tmp_path / "quality"
    scraping.mkdir()
    converting.mkdir()
    return {
        "scraping": str(scraping),
        "converting": str(converting),
        "quality": str(quality),
    }


def test_compute_scraper_quality_counts_saw_and_downloaded(status_dirs):
    started = datetime(2026, 1, 1, 10, 0, 0)
    bareket_file = DumpFolderNames["BAREKET"].value.lower()
    _write_json(
        os.path.join(status_dirs["scraping"], f"{bareket_file}.json"),
        _scraper_status(
            "task-1",
            started,
            saw_files=["Price123.xml", "Price456.xml", "Promo789.xml"],
            downloaded_files=["Price123.xml"],
            failed_downloads=[("Price456.xml", "timeout")],
            files_requested=[
                "PROMO_FILE",
                "STORE_FILE",
                "PRICE_FILE",
                "PROMO_FULL_FILE",
                "PRICE_FULL_FILE",
            ],
        ),
    )

    result = compute_scraper_quality(status_dirs["scraping"], ["BAREKET", "WOLT"])

    assert len(result["iterations"]) == 1
    iteration = result["iterations"][0]
    bareket = iteration["scrapers"]["BAREKET"]
    assert bareket["saw"] == 3
    assert bareket["downloaded"] == 1
    assert bareket["no_data"] is False
    assert bareket["saw_not_downloaded"] == [
        {
            "file_name": "Price456",
            "reason": "download_failed",
            "error": "timeout",
        },
        {
            "file_name": "Promo789",
            "reason": "skipped_by_filter",
            "error": "not selected for download (filtered before collection)",
        },
    ]
    assert iteration["scrapers"]["WOLT"]["no_data"] is True
    assert iteration["scrapers"]["WOLT"]["saw_not_downloaded"] == []
    assert iteration["scrapers_with_no_data"] == 1
    started = bareket["global_status"][0]
    assert started["status"] == "started"
    assert started["limit"] is None
    assert started["files_requested"] == [
        "PROMO_FILE",
        "STORE_FILE",
        "PRICE_FILE",
        "PROMO_FULL_FILE",
        "PRICE_FULL_FILE",
    ]
    assert started["filter_null"] is False


def test_compute_scraper_quality_skipped_by_limit(status_dirs):
    started = datetime(2026, 1, 1, 10, 0, 0)
    bareket_file = DumpFolderNames["BAREKET"].value.lower()
    _write_json(
        os.path.join(status_dirs["scraping"], f"{bareket_file}.json"),
        _scraper_status(
            "task-1",
            started,
            saw_files=["Price1.xml", "Price2.xml"],
            downloaded_files=["Price1.xml"],
            limit=1,
            saw_links={
                "Price2.xml": "http://example.com/Price2.xml.gz",
            },
        ),
    )

    result = compute_scraper_quality(status_dirs["scraping"], ["BAREKET"])

    skipped = result["iterations"][0]["scrapers"]["BAREKET"]["saw_not_downloaded"]
    assert skipped == [
        {
            "file_name": "Price2",
            "link": "http://example.com/Price2.xml.gz",
            "reason": "skipped_by_limit",
            "error": "not selected for download (limit=1, 1/2 files downloaded)",
        }
    ]
    assert result["iterations"][0]["scrapers"]["BAREKET"]["global_status"][0]["limit"] == 1


def test_compute_scraper_quality_unions_every_task(status_dirs):
    bareket_file = DumpFolderNames["BAREKET"].value.lower()
    _write_json(
        os.path.join(status_dirs["scraping"], f"{bareket_file}.json"),
        {
            **_scraper_status(
                "task-1",
                datetime(2026, 1, 1, 8, 0, 0),
                saw_files=["Price1.xml"],
                downloaded_files=["Price1.xml"],
            ),
            "events": _scraper_status(
                "task-1",
                datetime(2026, 1, 1, 8, 0, 0),
                saw_files=["Price1.xml"],
                downloaded_files=["Price1.xml"],
            )["events"]
            + _scraper_status(
                "task-2",
                datetime(2026, 1, 1, 14, 0, 0),
                saw_files=["Price2.xml", "Price3.xml"],
                downloaded_files=[],
            )["events"],
            "global_status": [
                {
                    "task_id": "task-1",
                    "status": "started",
                    "system_timestamp": datetime(2026, 1, 1, 8, 0, 0).isoformat(),
                },
                {
                    "task_id": "task-2",
                    "status": "started",
                    "system_timestamp": datetime(2026, 1, 1, 14, 0, 0).isoformat(),
                },
            ],
            "verified_downloads": _scraper_status(
                "task-1",
                datetime(2026, 1, 1, 8, 0, 0),
                saw_files=["Price1.xml"],
                downloaded_files=["Price1.xml"],
            )["verified_downloads"],
        },
    )

    result = compute_scraper_quality(status_dirs["scraping"], ["BAREKET"])

    assert len(result["iterations"]) == 1
    bareket = result["iterations"][0]["scrapers"]["BAREKET"]
    assert bareket["saw"] == 3
    assert bareket["downloaded"] == 1
    assert bareket["no_data"] is False
    assert bareket["saw_not_downloaded"] == [
        {
            "file_name": "Price2",
            "reason": "skipped_by_filter",
            "error": "not selected for download (filtered before collection)",
        },
        {
            "file_name": "Price3",
            "reason": "skipped_by_filter",
            "error": "not selected for download (filtered before collection)",
        },
    ]
    assert result["iterations"][0]["scrapers_with_no_data"] == 0
    assert len(bareket["global_status"]) == 2


def test_compute_parser_quality_zero_records_and_not_parsed(status_dirs):
    scrape_started = datetime(2026, 1, 1, 10, 0, 0)
    parse_started = datetime(2026, 1, 1, 10, 5, 0)
    bareket_file = DumpFolderNames["BAREKET"].value.lower()

    _write_json(
        os.path.join(status_dirs["scraping"], f"{bareket_file}.json"),
        _scraper_status(
            "scrape-task-1",
            scrape_started,
            saw_files=["Price123.xml", "Price456.xml"],
            downloaded_files=["Price123.xml", "Price456.xml"],
        ),
    )
    _write_json(
        os.path.join(status_dirs["converting"], "bareket_price_file.json"),
        _parser_status(
            "parse-task-1",
            parse_started,
            processed=[("Price123.xml", 0)],
        ),
    )

    result = compute_parser_quality(
        status_dirs["scraping"],
        status_dirs["converting"],
        ["BAREKET"],
        ["PRICE_FILE"],
    )

    assert len(result["iterations"]) == 1
    parser_metrics = result["iterations"][0]["parsers"]["bareket_price_file"]
    assert parser_metrics["zero_record_files"] == ["Price123"]
    assert parser_metrics["downloaded_not_parsed"] == ["Price456"]
    assert parser_metrics["task_id"] == "parse-task-1"
    assert parser_metrics["global_status"][0]["status"] == "started"
    assert parser_metrics["global_status"][0]["scraper"] == "BAREKET"
    assert parser_metrics["global_status"][0]["files_types"] == "PRICE_FILE"


def test_compute_parser_quality_unions_every_task(status_dirs):
    bareket_file = DumpFolderNames["BAREKET"].value.lower()
    morning = datetime(2026, 10, 26, 8, 0, 0)
    afternoon = datetime(2026, 10, 26, 16, 0, 0)
    morning_scrape = _scraper_status(
        "scrape-morning",
        morning,
        saw_files=["PriceMorning.xml", "PriceEmpty.xml"],
        downloaded_files=["PriceMorning.xml", "PriceEmpty.xml"],
    )
    afternoon_scrape = _scraper_status(
        "scrape-afternoon",
        afternoon,
        saw_files=["PriceMorning.xml", "PriceAfternoon.xml"],
        downloaded_files=["PriceMorning.xml", "PriceAfternoon.xml"],
    )
    morning_scrape["events"].extend(afternoon_scrape["events"])
    morning_scrape["global_status"].extend(afternoon_scrape["global_status"])
    morning_scrape["verified_downloads"].extend(afternoon_scrape["verified_downloads"])
    _write_json(
        os.path.join(status_dirs["scraping"], f"{bareket_file}.json"),
        morning_scrape,
    )

    morning_parse = _parser_status(
        "parse-morning",
        morning,
        processed=[("PriceMorning.xml", 4), ("PriceEmpty.xml", 0)],
    )
    afternoon_parse = _parser_status(
        "parse-afternoon",
        afternoon,
        processed=[("PriceEmpty.xml", 2)],
    )
    morning_parse["events"].extend(afternoon_parse["events"])
    morning_parse["global_status"].extend(afternoon_parse["global_status"])
    _write_json(
        os.path.join(status_dirs["converting"], "bareket_price_file.json"),
        morning_parse,
    )

    result = compute_parser_quality(
        status_dirs["scraping"],
        status_dirs["converting"],
        ["BAREKET"],
        ["PRICE_FILE"],
    )

    assert len(result["iterations"]) == 1
    metrics = result["iterations"][0]["parsers"]["bareket_price_file"]
    assert metrics["downloaded_not_parsed"] == ["PriceAfternoon"]
    assert metrics["zero_record_files"] == []
    assert len(metrics["global_status"]) == 2


def _parsed_files(names: list[str], task_id: str = "parse-task") -> list[dict]:
    return [
        {
            "file_name": name,
            "store_folder": "bareket",
            "file_type": "PRICE_FILE",
            "row_count": 1,
            "task_id": task_id,
            "system_timestamp": datetime(2026, 1, 1, 10, 5).isoformat(),
        }
        for name in names
    ]


def test_compute_re_download_is_verified_minus_parsed(status_dirs):
    bareket_file = DumpFolderNames["BAREKET"].value.lower()
    earlier = _scraper_status(
        "task-1",
        datetime(2026, 1, 1, 7, 0),
        saw_files=[],
        downloaded_files=["Price111.xml", "Promo999.xml"],
    )
    later = _scraper_status(
        "task-2",
        datetime(2026, 1, 1, 10, 0),
        saw_files=[],
        downloaded_files=["Price222.xml", "Price333.xml"],
    )
    earlier["verified_downloads"].extend(later["verified_downloads"])
    _write_json(os.path.join(status_dirs["scraping"], f"{bareket_file}.json"), earlier)

    parser = _parser_status(
        "parse-task", datetime(2026, 1, 1, 10, 5), processed=[("Price222", 1)]
    )
    parser["parsed_files"] = _parsed_files(["Price111", "Price222.xml"])
    _write_json(os.path.join(status_dirs["converting"], "bareket_price_file.json"), parser)

    result = compute_re_download(
        status_dirs["scraping"],
        status_dirs["converting"],
        ["BAREKET", "WOLT"],
        ["PRICE_FILE"],
    )

    # Promo999 is a disabled type; WOLT has no status file
    assert result == {"BAREKET": ["Price333"]}


def test_compute_re_download_without_parser_status_requests_all(status_dirs):
    bareket_file = DumpFolderNames["BAREKET"].value.lower()
    _write_json(
        os.path.join(status_dirs["scraping"], f"{bareket_file}.json"),
        _scraper_status(
            "task-1",
            datetime(2026, 1, 1, 7, 0),
            saw_files=[],
            downloaded_files=["Price111.xml"],
        ),
    )

    result = compute_re_download(
        status_dirs["scraping"],
        status_dirs["converting"],
        ["BAREKET"],
        ["PRICE_FILE"],
    )

    assert result == {"BAREKET": ["Price111"]}


def test_compute_re_download_requests_listing_substrings(status_dirs):
    bareket_file = DumpFolderNames["BAREKET"].value.lower()
    _write_json(
        os.path.join(status_dirs["scraping"], f"{bareket_file}.json"),
        _scraper_status(
            "task-1",
            datetime(2026, 1, 1, 7, 0),
            saw_files=[],
            downloaded_files=["PriceNULL444.xml", "PriceNULL555.gz"],
        ),
    )
    parser = _parser_status("parse-task", datetime(2026, 1, 1, 7, 5), processed=[])
    parser["parsed_files"] = _parsed_files(["Price555.xml"])
    _write_json(os.path.join(status_dirs["converting"], "bareket_price_file.json"), parser)

    # compared without NULL, but NULL kept so the name stays a substring
    assert compute_re_download(
        status_dirs["scraping"],
        status_dirs["converting"],
        ["BAREKET"],
        ["PRICE_FILE"],
    ) == {"BAREKET": ["PriceNULL444"]}


def test_compute_re_download_empty_when_all_parsed(status_dirs):
    bareket_file = DumpFolderNames["BAREKET"].value.lower()
    _write_json(
        os.path.join(status_dirs["scraping"], f"{bareket_file}.json"),
        _scraper_status(
            "task-1",
            datetime(2026, 1, 1, 7, 0),
            saw_files=[],
            downloaded_files=["Price111.xml"],
        ),
    )
    parser = _parser_status("parse-task", datetime(2026, 1, 1, 7, 5), processed=[])
    parser["parsed_files"] = _parsed_files(["Price111.xml"])
    _write_json(os.path.join(status_dirs["converting"], "bareket_price_file.json"), parser)

    assert (
        compute_re_download(
            status_dirs["scraping"],
            status_dirs["converting"],
            ["BAREKET"],
            ["PRICE_FILE"],
        )
        == {}
    )


def test_parser_quality_ignores_downloads_that_were_not_requeued(status_dirs):
    scrape_started = datetime(2026, 1, 1, 10, 0, 0)
    parse_started = datetime(2026, 1, 1, 10, 5, 0)
    bareket_file = DumpFolderNames["BAREKET"].value.lower()
    same = "PriceSame.xml"
    stale = "PriceStale.xml"
    fresh = "PriceFresh.xml"
    _write_json(
        os.path.join(status_dirs["scraping"], f"{bareket_file}.json"),
        _scraper_status(
            "scrape-task-1",
            scrape_started,
            saw_files=[same, stale, fresh],
            downloaded_files=[same, stale, fresh],
            save_decisions={
                same: "rewrote_same",
                stale: "stale_older",
                fresh: "created",
            },
        ),
    )
    _write_json(
        os.path.join(status_dirs["converting"], "bareket_price_file.json"),
        _parser_status("parse-task-1", parse_started, processed=[]),
    )

    parser_quality = compute_parser_quality(
        status_dirs["scraping"],
        status_dirs["converting"],
        ["BAREKET"],
        ["PRICE_FILE"],
    )
    scraper_quality = compute_scraper_quality(status_dirs["scraping"], ["BAREKET"])

    parser_metrics = parser_quality["iterations"][0]["parsers"]["bareket_price_file"]
    assert parser_metrics["downloaded_not_parsed"] == ["PriceFresh"]
    assert scraper_quality["iterations"][0]["scrapers"]["BAREKET"]["downloaded"] == 3
    assert (
        scraper_quality["iterations"][0]["scrapers"]["BAREKET"]["saw_not_downloaded"]
        == []
    )




GATE_THRESHOLDS = {
    "scraper_download_success_rate_min": 0.95,
    "parser_parse_success_rate_min": 0.98,
    "scraper_no_data_scrapers_max": 0,
    "unparsed_downloads_max": 0,
    "end_to_end_coverage_rate_min": 0.99,
    "not_in_csv_max": 0,
}


def _published_health(**overrides):
    health = {
        "computed_at": "2026-10-27T04:26:09+02:00",
        "scraper": {
            "attempted_download_success_rate": 0.99,
            "scrapers_with_no_data": 0,
        },
        "parser": {"parse_success_rate": 0.99},
        "unparsed_downloads": {"total_files": 0, "by_chain": []},
        "end_to_end_coverage": {"coverage_rate": 1.0, "buckets": {"published": 3}},
    }
    health.update(overrides)
    return health


def test_assess_published_health_passes_at_threshold():
    assessment = assess_published_health(
        _published_health(),
        thresholds=GATE_THRESHOLDS,
    )
    assert assessment["ok"] is True
    assert [check["name"] for check in assessment["checks"]] == [
        "attempted_download_success_rate",
        "scrapers_with_no_data",
        "parse_success_rate",
        "unparsed_downloads",
        "end_to_end_coverage_rate",
        "not_in_csv",
    ]


def test_assess_published_health_fails_when_a_rate_is_under_threshold():
    assessment = assess_published_health(
        _published_health(parser={"parse_success_rate": 0.90}),
        thresholds=GATE_THRESHOLDS,
    )
    failed = [check["name"] for check in assessment["checks"] if not check["ok"]]
    assert assessment["ok"] is False
    assert failed == ["parse_success_rate"]


def test_compute_unparsed_downloads_is_the_day_set_difference(status_dirs):
    morning = datetime(2026, 10, 26, 8, 13, 0)
    evening = datetime(2026, 10, 26, 15, 6, 0)
    bareket_file = DumpFolderNames["BAREKET"].value.lower()
    seen = "PriceSeen.xml"
    missed = "PriceMissed.xml"
    failed = "PriceFailed.xml"
    morning_status = _scraper_status(
        "scrape-morning",
        morning,
        saw_files=[seen, missed],
        downloaded_files=[seen],
        collected_files=[seen, missed],
    )
    evening_status = _scraper_status(
        "scrape-evening",
        evening,
        saw_files=[seen, failed],
        downloaded_files=[seen],
        failed_downloads=[(failed, "404")],
        collected_files=[seen, failed],
    )
    morning_status["events"].extend(evening_status["events"])
    morning_status["global_status"].extend(evening_status["global_status"])
    _write_json(
        os.path.join(status_dirs["scraping"], f"{bareket_file}.json"),
        morning_status,
    )
    _write_json(
        os.path.join(status_dirs["converting"], "bareket_price_file.json"),
        _parser_status(
            "parse-1",
            morning,
            processed=[(seen, 4)],
            failed=[failed],
        ),
    )

    result = compute_unparsed_downloads(
        status_dirs["scraping"],
        status_dirs["converting"],
        ["BAREKET"],
        ["PRICE_FILE"],
    )

    assert result["total_files"] == 1
    assert result["by_chain"] == [
        {
            "chain": bareket_file,
            "enum": "BAREKET",
            "selected": 2,
            "parser_saw": 2,
            "file_count": 1,
            "files": ["PriceMissed"],
        }
    ]


def test_assess_published_health_fails_when_unparsed_downloads_is_over_max():
    assessment = assess_published_health(
        _published_health(
            unparsed_downloads={
                "total_files": 2,
                "by_chain": [{"chain": "shufersal", "file_count": 2, "files": []}],
            }
        ),
        thresholds=GATE_THRESHOLDS,
    )
    failed = [check["name"] for check in assessment["checks"] if not check["ok"]]
    assert assessment["ok"] is False
    assert failed == ["unparsed_downloads"]


def test_assess_published_health_fails_when_a_rate_is_missing():
    assessment = assess_published_health({"scraper": {}, "parser": {}})
    assert assessment["ok"] is False
    assert all(check["value"] is None for check in assessment["checks"])


def test_compute_pipeline_health_flags_unhealthy_parser():
    scraper_quality = {
        "iterations": [
            {
                "scrapers_with_no_data": 0,
                "scrapers": {
                    "BAREKET": {
                        "saw": 2,
                        "downloaded": 2,
                        "saw_not_downloaded": [],
                    }
                },
            }
        ]
    }
    parser_quality = {
        "iterations": [
            {
                "parsers": {
                    "bareket_price_file": {
                        "zero_record_files": ["Price123"],
                        "downloaded_not_parsed": ["Price456"],
                    }
                }
            }
        ]
    }

    health = compute_pipeline_health(
        scraper_quality,
        parser_quality,
        thresholds=GATE_THRESHOLDS,
    )

    assert health["scraper"]["healthy"] is True
    assert health["parser"]["healthy"] is False
    assert health["parser"]["parse_success_rate"] == 0.0
    assert health["parser"]["below_threshold"] == ["parse_success_rate"]
    assert health["overall_healthy"] is False


def test_compute_pipeline_health_flags_unhealthy_scraper():
    scraper_quality = {
        "iterations": [
            {
                "scrapers_with_no_data": 1,
                "scrapers": {
                    "BAREKET": {
                        "saw": 10,
                        "downloaded": 8,
                        "saw_not_downloaded": [
                            {"reason": "download_failed"},
                            {"reason": "download_failed"},
                        ],
                    }
                },
            }
        ]
    }
    parser_quality = {"iterations": []}

    health = compute_pipeline_health(
        scraper_quality,
        parser_quality,
        thresholds={
            "scraper_download_success_rate_min": 0.95,
            "parser_parse_success_rate_min": 0.98,
            "scraper_no_data_scrapers_max": 0,
        },
    )

    assert health["scraper"]["download_success_rate"] == 0.8
    assert health["scraper"]["attempted_download_success_rate"] == 0.8
    assert health["scraper"]["healthy"] is False
    assert "download_success_rate" in health["scraper"]["below_threshold"]
    assert health["overall_healthy"] is False
    assert health["improvements"]["scraping"][0]["enum"] == "BAREKET"
    assert health["improvements"]["scraping"][0]["chain"] == "bareket"
    assert health["improvements"]["scraping"][0]["issue"] == "download_failures"


def test_compute_pipeline_health_ignores_filter_skips():
    scraper_quality = {
        "iterations": [
            {
                "scrapers_with_no_data": 0,
                "scrapers": {
                    "BAREKET": {
                        "saw": 100,
                        "downloaded": 10,
                        "no_data": False,
                        "saw_not_downloaded": [
                            {"reason": "skipped_by_filter"} for _ in range(90)
                        ],
                    }
                },
            }
        ]
    }

    health = compute_pipeline_health(
        scraper_quality,
        {"iterations": []},
        thresholds={
            "scraper_download_success_rate_min": 0.95,
            "parser_parse_success_rate_min": 0.98,
            "scraper_no_data_scrapers_max": 0,
        },
    )

    assert health["scraper"]["download_success_rate"] == 0.1
    assert health["scraper"]["attempted_download_success_rate"] == 1.0
    assert health["scraper"]["healthy"] is True
    assert health["improvements"]["scraping"] == []


def test_compute_improvement_priorities_ranks_scrape_and_parse_gaps():
    scraper_quality = {
        "iterations": [
            {
                "scrapers": {
                    "TIV_TAAM": {
                        "saw": 10,
                        "downloaded": 10,
                        "no_data": False,
                        "saw_not_downloaded": [],
                    },
                    "WOLT": {
                        "saw": 20,
                        "downloaded": 5,
                        "no_data": False,
                        "saw_not_downloaded": [
                            {"reason": "download_failed"} for _ in range(3)
                        ]
                        + [{"reason": "skipped_by_filter"} for _ in range(12)],
                    },
                    "BAREKET": {
                        "saw": 0,
                        "downloaded": 0,
                        "no_data": True,
                        "saw_not_downloaded": [],
                    },
                }
            }
        ]
    }
    parser_quality = {
        "iterations": [
            {
                "parsers": {
                    "tiv_taam_price_file": {
                        "zero_record_files": [],
                        "downloaded_not_parsed": ["Price1", "Price2"],
                    },
                    "wolt_price_file": {
                        "zero_record_files": ["PriceZero"],
                        "downloaded_not_parsed": [],
                    },
                    "bareket_price_file": {
                        "zero_record_files": [],
                        "downloaded_not_parsed": [],
                    },
                }
            }
        ]
    }

    priorities = compute_improvement_priorities(scraper_quality, parser_quality)

    assert [item["chain"] for item in priorities["scraping"]] == ["wolt", "bareket"]
    assert priorities["scraping"][0]["issue"] == "download_failures"
    assert priorities["scraping"][0]["download_failed"] == 3
    assert priorities["scraping"][1]["issue"] == "no_data"
    assert "tivtaam" not in [item["chain"] for item in priorities["scraping"]]

    assert priorities["parsing"][0]["chain"] == "tivtaam"
    assert priorities["parsing"][0]["enum"] == "TIV_TAAM"
    assert priorities["parsing"][0]["file_type"] == "PRICE_FILE"
    assert priorities["parsing"][0]["issue"] == "downloaded_not_parsed"
    assert priorities["parsing"][0]["downloaded_not_parsed"] == 2
    assert priorities["parsing"][1]["chain"] == "wolt"
    assert priorities["parsing"][1]["issue"] == "zero_records"


def test_select_quality_issue_candidates_groups_parsers_and_skips_small_gaps():

    improvements = {
        "scraping": [
            {
                "chain": "shufersal",
                "enum": "SHUFERSAL",
                "issue": "download_failures",
                "download_failed": 49,
            }
        ],
        "parsing": [
            {
                "chain": "supersapir",
                "enum": "SUPER_SAPIR",
                "file_type": "PRICE_FILE",
                "downloaded_not_parsed": 532,
                "zero_records": 0,
            },
            {
                "chain": "supersapir",
                "enum": "SUPER_SAPIR",
                "file_type": "PROMO_FILE",
                "downloaded_not_parsed": 353,
                "zero_records": 0,
            },
            {
                "chain": "wolt",
                "enum": "WOLT",
                "file_type": "PRICE_FILE",
                "downloaded_not_parsed": 3,
                "zero_records": 1,
            },
        ],
    }

    candidates = select_quality_issue_candidates(improvements, parse_min_files=50)
    assert len(candidates["scraping"]) == 1
    assert candidates["scraping"][0]["fingerprint"] == "scrapers|shufersal|download_failures"
    assert candidates["scraping"][0]["stage"] == "scraping"
    assert [row["chain"] for row in candidates["parsing"]] == ["supersapir"]
    assert candidates["parsing"][0]["total_files"] == 885
    assert candidates["parsing"][0]["fingerprint"] == "parsers|supersapir|parse_gaps"


def test_generalize_filename_patterns_joins_varying_hyphen_fields():
    names = [
        "Promo7290027600007-006-611-20260831-220000",
        "Promo7290027600007-007-029-20260831-220000",
        "Promo7290027600007-015-201-20260831-220000",
        "Price7290696200003-001-089-20260829-060445",
        "Price7290696200003-001-089-20260829-181034",
    ]
    patterns = generalize_filename_patterns(names)
    by_pattern = {row["pattern"]: row for row in patterns}
    assert by_pattern["Promo7290027600007-*-*-20260831-220000"]["count"] == 3
    assert by_pattern["Price7290696200003-001-089-20260829-*"]["count"] == 2
    assert "Promo7290027600007-006-611-20260831-220000" in by_pattern[
        "Promo7290027600007-*-*-20260831-220000"
    ]["examples"]


def test_collect_scrape_and_parse_problem_filenames():
    scraper_quality = {
        "iterations": [
            {
                "scrapers": {
                    "SHUFERSAL": {
                        "saw_not_downloaded": [
                            {
                                "reason": "download_failed",
                                "file_name": "Promo7290027600007-006-611-20260831-220000",
                            },
                            {
                                "reason": "skipped_by_filter",
                                "file_name": "Price7290027600007-001-001-20260831-000000",
                            },
                        ]
                    }
                }
            },
            {
                "scrapers": {
                    "VICTORY_NEW_SOURCE": {
                        "saw_not_downloaded": [
                            {
                                "reason": "skipped_by_filter",
                                "file_name": "Price7290696200003-001-089-20260829-060445",
                            },
                            {
                                "reason": "skipped_by_limit",
                                "file_name": "Price7290696200003-001-089-20260829-999999",
                            },
                        ]
                    }
                }
            },
        ]
    }
    failed = collect_scrape_problem_filenames(
        scraper_quality, "SHUFERSAL", "download_failures"
    )
    assert failed == ["Promo7290027600007-006-611-20260831-220000"]
    saw = collect_scrape_problem_filenames(
        scraper_quality, "VICTORY_NEW_SOURCE", "saw_but_not_downloaded"
    )
    assert saw == ["Price7290696200003-001-089-20260829-060445"]

    parser_quality = {
        "iterations": [
            {
                "parsers": {
                    "super_sapir_price_file": {
                        "downloaded_not_parsed": [
                            "Price7290058156016-001-013-20260831-003647"
                        ],
                        "zero_record_files": [],
                    },
                    "super_sapir_promo_file": {
                        "downloaded_not_parsed": [],
                        "zero_record_files": [
                            "Promo7290058156016-001-013-20260831-003647"
                        ],
                    },
                }
            }
        ]
    }
    parsed = collect_parse_problem_filenames(parser_quality, "supersapir")
    assert parsed == [
        "Price7290058156016-001-013-20260831-003647",
        "Promo7290058156016-001-013-20260831-003647",
    ]
    prices_only = collect_parse_problem_filenames(
        parser_quality, "supersapir", "PRICE_FILE"
    )
    assert prices_only == ["Price7290058156016-001-013-20260831-003647"]


def test_collect_scrape_and_parse_run_parameters():
    scraper_quality = {
        "iterations": [
            {
                "started_at": "2026-08-31T07:00:00+03:00",
                "scrapers": {
                    "SHUFERSAL": {
                        "task_id": "task-a",
                        "global_status": [
                            {
                                "status": "started",
                                "system_timestamp": "2026-08-31 07:45:05.843123+03:00",
                                "task_id": "task-a",
                                "limit": None,
                                "files_requested": ["PRICE_FILE", "PROMO_FILE"],
                                "store_id": None,
                                "files_names_to_scrape": None,
                                "when_date": "2026-08-31 06:44:59.238626+03:00",
                                "filter_null": False,
                                "filter_zero": False,
                            }
                        ],
                    }
                },
            },
            {
                "started_at": "2026-08-31T19:00:00+03:00",
                "scrapers": {
                    "SHUFERSAL": {
                        "task_id": "task-b",
                        "global_status": [
                            {
                                "status": "started",
                                "system_timestamp": "2026-08-31 19:00:00+03:00",
                                "task_id": "task-b",
                                "limit": None,
                                "files_requested": ["PRICE_FILE", "PROMO_FILE"],
                                "store_id": None,
                                "files_names_to_scrape": None,
                                "when_date": "2026-08-31 18:00:00+03:00",
                                "filter_null": False,
                                "filter_zero": False,
                            }
                        ],
                    }
                },
            },
        ]
    }
    scrape_groups = collect_scrape_run_parameters(scraper_quality, "SHUFERSAL")
    assert len(scrape_groups) == 2
    first = scrape_groups[0]["started"]
    assert first == {
        "status": "started",
        "system_timestamp": "2026-08-31 07:45:05.843123+03:00",
        "task_id": "task-a",
        "limit": None,
        "store_id": None,
        "re_download": None,
        "files_names_to_scrape": None,
        "when_date": "2026-08-31 06:44:59.238626+03:00",
        "filter_null": False,
        "filter_zero": False,
        "files_requested": ["PRICE_FILE", "PROMO_FILE"],
    }
    assert scrape_groups[1]["started"]["task_id"] == "task-b"
    assert scrape_groups[1]["started"]["when_date"] == "2026-08-31 18:00:00+03:00"

    parser_quality = {
        "iterations": [
            {
                "started_at": "2026-08-31T08:00:00+03:00",
                "parsers": {
                    "super_sapir_price_file": {
                        "task_id": "parse-a",
                        "global_status": [
                            {
                                "status": "started",
                                "system_timestamp": "2026-08-31 08:00:00+03:00",
                                "task_id": "parse-a",
                                "limit": None,
                                "scraper": "SUPER_SAPIR",
                                "files_types": "PRICE_FILE",
                            }
                        ],
                    }
                },
            }
        ]
    }
    parse_groups = collect_parse_run_parameters(parser_quality, "supersapir")
    assert len(parse_groups) == 1
    assert parse_groups[0]["started"]["files_types"] == "PRICE_FILE"
    assert parse_groups[0]["started"]["task_id"] == "parse-a"
    assert parse_groups[0]["started"]["limit"] is None
    assert parse_groups[0]["parser_key"] == "super_sapir_price_file"


def test_write_quality_indicators_creates_files(status_dirs):
    bareket_file = DumpFolderNames["BAREKET"].value.lower()
    started = datetime(2026, 1, 1, 10, 0, 0)
    _write_json(
        os.path.join(status_dirs["scraping"], f"{bareket_file}.json"),
        _scraper_status("task-1", started, ["Price1.xml"], ["Price1.xml"]),
    )
    _write_json(
        os.path.join(status_dirs["converting"], "bareket_price_file.json"),
        _parser_status("parse-1", started, [("Price1.xml", 5)]),
    )

    write_quality_indicators(
        status_dirs["quality"],
        status_dirs["scraping"],
        status_dirs["converting"],
        ["BAREKET"],
        FileTypesFilters.all_types(),
    )

    scraper_path = os.path.join(status_dirs["quality"], SCRAPER_QUALITY_FILENAME)
    parser_path = os.path.join(status_dirs["quality"], PARSER_QUALITY_FILENAME)
    health_path = os.path.join(status_dirs["quality"], PIPELINE_HEALTH_FILENAME)
    assert os.path.isfile(scraper_path)
    assert os.path.isfile(parser_path)
    assert os.path.isfile(health_path)

    with open(scraper_path, encoding="utf-8") as handle:
        scraper_payload = json.load(handle)
    with open(parser_path, encoding="utf-8") as handle:
        parser_payload = json.load(handle)
    with open(health_path, encoding="utf-8") as handle:
        health_payload = json.load(handle)

    assert "computed_at" in scraper_payload
    assert "iterations" in parser_payload
    assert len(scraper_payload["iterations"]) >= 1
    assert health_payload["unparsed_downloads"]["total_files"] == 0
    assert "overall_healthy" in health_payload
    assert "scraper" in health_payload
    assert "parser" in health_payload
    assert "improvements" in health_payload
    assert "scraping" in health_payload["improvements"]
    assert "parsing" in health_payload["improvements"]


def test_write_quality_indicators_writes_metrics_for_the_dashboard(
    status_dirs, tmp_path
):
    bareket_file = DumpFolderNames["BAREKET"].value.lower()
    started = datetime(2026, 1, 1, 10, 0, 0)
    _write_json(
        os.path.join(status_dirs["scraping"], f"{bareket_file}.json"),
        _scraper_status("task-1", started, ["Price1.xml"], ["Price1.xml"]),
    )
    metrics = tmp_path / "metrics"

    write_quality_indicators(
        status_dirs["quality"],
        status_dirs["scraping"],
        status_dirs["converting"],
        ["BAREKET"],
        FileTypesFilters.all_types(),
        metrics_folder=str(metrics),
    )

    text = (metrics / "fetcher_quality.prom").read_text(encoding="utf-8")
    assert 'fetcher_quality_files_downloaded{chain="BAREKET"} 1' in text
    assert "fetcher_quality_computed_timestamp_seconds " in text


def test_write_quality_indicators_skips_missing_scraping_folder(tmp_path):
    quality = tmp_path / "quality"
    write_quality_indicators(
        str(quality),
        str(tmp_path / "missing_scraping"),
        str(tmp_path / "missing_converting"),
        ["BAREKET"],
        ["PRICE_FILE"],
    )
    assert not quality.exists()


def test_no_data_counts_scrapers_empty_for_the_whole_window():
    def scraper(downloaded):
        return {"saw": downloaded, "downloaded": downloaded, "saw_not_downloaded": []}

    scraper_quality = {
        "iterations": [
            {
                "scrapers_with_no_data": 0,
                "scrapers": {"BAREKET": scraper(86), "WOLT": scraper(0)},
            },
            {
                "scrapers_with_no_data": 2,
                "scrapers": {"BAREKET": scraper(0), "WOLT": scraper(0)},
            },
        ]
    }

    health = compute_pipeline_health(
        scraper_quality,
        {"iterations": []},
        thresholds={
            "scraper_download_success_rate_min": 0.95,
            "parser_parse_success_rate_min": 0.98,
            "scraper_no_data_scrapers_max": 0,
        },
    )

    # BAREKET downloaded files earlier in the day, so only WOLT has no data.
    assert health["scraper"]["scrapers_with_no_data"] == 1


def test_unparsed_downloads_skips_files_whose_download_failed(status_dirs):
    morning = datetime(2026, 10, 26, 8, 13, 0)
    evening = datetime(2026, 10, 26, 15, 6, 0)
    bareket_file = DumpFolderNames["BAREKET"].value.lower()
    gone = "PriceGone.xml"
    retried = "PriceRetried.xml"
    morning_status = _scraper_status(
        "scrape-morning",
        morning,
        saw_files=[gone, retried],
        downloaded_files=[],
        failed_downloads=[(gone, "404"), (retried, "timeout")],
        collected_files=[gone, retried],
    )
    evening_status = _scraper_status(
        "scrape-evening",
        evening,
        saw_files=[retried],
        downloaded_files=[retried],
        collected_files=[retried],
    )
    morning_status["events"].extend(evening_status["events"])
    morning_status["global_status"].extend(evening_status["global_status"])
    _write_json(
        os.path.join(status_dirs["scraping"], f"{bareket_file}.json"),
        morning_status,
    )
    _write_json(
        os.path.join(status_dirs["converting"], "bareket_price_file.json"),
        _parser_status("parse-1", morning, processed=[]),
    )

    result = compute_unparsed_downloads(
        status_dirs["scraping"],
        status_dirs["converting"],
        ["BAREKET"],
        ["PRICE_FILE"],
    )

    # The 404 never downloaded, so it is not a parse gap. The retried file did
    # download in the evening and the parser has no record of it.
    assert result["total_files"] == 1
    assert result["by_chain"][0]["files"] == ["PriceRetried"]


# --- repeated downloads (issue #188) -------------------------------------


def _scraper_iteration(**per_scraper):
    """scraper_quality with one iteration: name -> (downloads, repeated)."""
    return {
        "iterations": [
            {
                "scrapers_with_no_data": 0,
                "scrapers": {
                    name: {
                        "saw": downloads,
                        "downloaded": downloads,
                        "verified_downloads": downloads,
                        "repeated_downloads": repeated,
                        "saw_not_downloaded": [],
                    }
                    for name, (downloads, repeated) in per_scraper.items()
                },
            }
        ]
    }


def test_compute_scraper_quality_counts_repeated_downloads(status_dirs):
    """rewrote_same rows are repeats; every verified row is a download."""
    started = datetime(2026, 11, 17, 10, 0, 0)
    first = _scraper_status(
        "task-1",
        started,
        saw_files=["Price123.xml", "Price456.xml"],
        downloaded_files=["Price123.xml", "Price456.xml"],
    )
    again = _scraper_status(
        "task-2",
        started,
        saw_files=["Price123.xml", "Price456.xml"],
        downloaded_files=["Price123.xml", "Price456.xml"],
        save_decisions={"Price123.xml": "rewrote_same", "Price456.xml": "rewrote_same"},
    )
    first["verified_downloads"].extend(again["verified_downloads"])
    first["global_status"].extend(again["global_status"])
    shufersal_file = DumpFolderNames["SHUFERSAL"].value.lower()
    _write_json(os.path.join(status_dirs["scraping"], f"{shufersal_file}.json"), first)

    result = compute_scraper_quality(status_dirs["scraping"], ["SHUFERSAL", "WOLT"])

    scrapers = result["iterations"][0]["scrapers"]
    assert scrapers["SHUFERSAL"]["verified_downloads"] == 4
    assert scrapers["SHUFERSAL"]["repeated_downloads"] == 2
    assert scrapers["SHUFERSAL"]["downloaded"] == 2
    assert scrapers["WOLT"]["verified_downloads"] == 0
    assert scrapers["WOLT"]["repeated_downloads"] == 0


def test_repeated_downloads_normal_run_has_no_warning():
    section = scraper_section(
        _scraper_iteration(BAREKET=(10, 0)), repeated_download_threshold=0.2
    )
    assert section["total_repeated_downloads"] == 0
    assert section["repeated_downloads_by_scraper"]["BAREKET"] == {
        "repeated": 0,
        "downloads": 10,
        "share": 0.0,
    }
    assert section["repeated_downloads_warnings"] == []


def test_repeated_downloads_all_repeat_run_warns_with_chain_and_count():
    section = scraper_section(
        _scraper_iteration(SHUFERSAL=(1500, 1500)), repeated_download_threshold=0.2
    )
    assert section["repeated_downloads_warnings"] == [
        {"scraper": "SHUFERSAL", "repeated": 1500, "downloads": 1500, "share": 1.0}
    ]


def test_repeated_downloads_threshold_is_exclusive_and_sorted_worst_first():
    section = scraper_section(
        _scraper_iteration(
            BAREKET=(10, 2),  # 0.2: at the threshold, no warning
            WOLT=(10, 3),  # 0.3
            SHUFERSAL=(10, 9),  # 0.9
        ),
        repeated_download_threshold=0.2,
    )
    assert [row["scraper"] for row in section["repeated_downloads_warnings"]] == [
        "SHUFERSAL",
        "WOLT",
    ]


def test_repeated_downloads_chain_without_downloads_is_zero_and_not_warned():
    section = scraper_section(
        _scraper_iteration(WOLT=(0, 0)), repeated_download_threshold=0.0
    )
    assert section["repeated_downloads_by_scraper"]["WOLT"]["share"] == 0.0
    assert section["repeated_downloads_warnings"] == []


def test_repeated_downloads_threshold_comes_from_env(monkeypatch):
    monkeypatch.setenv("QUALITY_SCRAPER_MAX_REPEATED_DOWNLOAD_SHARE", "0.5")
    section = scraper_section(_scraper_iteration(WOLT=(10, 3)))
    assert section["repeated_downloads_threshold"] == 0.5
    assert section["repeated_downloads_warnings"] == []
    monkeypatch.delenv("QUALITY_SCRAPER_MAX_REPEATED_DOWNLOAD_SHARE")
    section = scraper_section(_scraper_iteration(WOLT=(10, 3)))
    assert section["repeated_downloads_threshold"] == 0.2
    assert [row["scraper"] for row in section["repeated_downloads_warnings"]] == [
        "WOLT"
    ]


def test_repeated_downloads_are_not_part_of_the_gate():
    """Reported only: the gate rows and section health are unchanged."""
    health = compute_pipeline_health(
        _scraper_iteration(SHUFERSAL=(10, 10)),
        {"iterations": []},
        thresholds=GATE_THRESHOLDS,
    )
    assert health["scraper"]["repeated_downloads_warnings"]
    assert health["scraper"]["healthy"] is True


def test_listing_failures_from_raw_marks_a_site_offline_only_for_the_newest_run():
    from managers.indicators.scraper_quality import _listing_failures_from_raw

    morning_down = [
        {"task_id": "a", "status": "started"},
        {"task_id": "a", "status": "listing_failed", "stopped_reason": "temporary:unknown"},
        {"task_id": "a", "status": "estimated_size"},
    ]
    noon_up = [
        {"task_id": "b", "status": "started"},
        {"task_id": "b", "status": "estimated_size"},
    ]
    evening_down = [
        {"task_id": "c", "status": "started"},
        {"task_id": "c", "status": "listing_failed", "stopped_reason": "temporary:unknown"},
    ]
    assert _listing_failures_from_raw({"global_status": morning_down + noon_up}) == {
        "listing_failed": 1,
        "offline": False,
    }
    assert _listing_failures_from_raw(
        {"global_status": morning_down + noon_up + evening_down}
    ) == {"listing_failed": 2, "offline": True}
    assert _listing_failures_from_raw(None) == {"listing_failed": 0, "offline": False}
