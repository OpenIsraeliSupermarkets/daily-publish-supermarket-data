"""The checks before copying a dataset version into another dataset."""

from scripts.copy_dataset_version import copy_problems

FULL = [
    "index.json",
    "scraper_quality.json",
    "bareket.zip",
    "shufersal.zip",
    "wolt.zip",
]


def test_a_complete_version_can_be_copied():
    assert copy_problems(FULL, FULL) == []


def test_a_system_test_version_is_refused():
    # The system test publishes two chains to the test dataset.
    small = ["index.json", "bareket.zip", "wolt.zip"]
    problems = copy_problems(small, FULL)
    assert problems
    assert "shufersal.zip" in problems[0]


def test_a_version_without_archives_is_refused():
    assert copy_problems(["index.json"], [])
