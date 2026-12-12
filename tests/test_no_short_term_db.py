"""OUTPUT_DESTINATION=none: staging feeds only the Kaggle publish (#261)."""

import pytest

from main import (
    check_operations_match_destination,
    loop_operations_from_env,
    output_short_term_destination_from_env,
)


@pytest.fixture(autouse=True)
def clean_env(monkeypatch):
    for name in ("OUTPUT_DESTINATION", "OPERATION"):
        monkeypatch.delenv(name, raising=False)


def test_default_cycle_keeps_api_update():
    assert loop_operations_from_env() == (
        "scraping,converting,api_update,clean_dump_files"
    )


def test_none_cycle_has_no_api_update(monkeypatch):
    monkeypatch.setenv("OUTPUT_DESTINATION", "none")
    assert loop_operations_from_env() == "scraping,converting,clean_dump_files"


def test_none_builds_no_client():
    # No Mongo or Kafka client, so the fetcher starts without them
    assert output_short_term_destination_from_env("none") is None


@pytest.mark.parametrize("operation", ["api_update", "scraping,reload_complete_api"])
def test_none_refuses_api_operations(monkeypatch, operation):
    monkeypatch.setenv("OUTPUT_DESTINATION", "none")
    monkeypatch.setenv("OPERATION", operation)
    with pytest.raises(ValueError, match="OUTPUT_DESTINATION=none"):
        check_operations_match_destination()


def test_none_allows_other_operations(monkeypatch):
    monkeypatch.setenv("OUTPUT_DESTINATION", "none")
    monkeypatch.setenv("OPERATION", "publishing,clean_all_source_data")
    check_operations_match_destination()


def test_mongo_allows_api_operations(monkeypatch):
    monkeypatch.setenv("OPERATION", "api_update")
    check_operations_match_destination()
