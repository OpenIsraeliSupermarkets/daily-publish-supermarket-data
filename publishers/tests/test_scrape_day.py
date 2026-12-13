"""After the midnight publish, the scraper does not ask for the published day again (#246)."""

import datetime
from unittest.mock import Mock, patch

import pytz
import pytest

from publishers.base_publisher import BaseSupermarketDataPublisher
from utils.publish_state import CLEANED, PublishStateFile

TZ = pytz.timezone("Asia/Jerusalem")


def _at(day, hour, minute):
    """A time on December ``day`` 2026, Israel time."""
    return TZ.localize(datetime.datetime(2026, 12, day, hour, minute))


@pytest.fixture
def publisher(tmp_path):
    """A publisher with its own app folder."""
    return BaseSupermarketDataPublisher(
        long_term_db_target=Mock(),
        short_term_db_target=Mock(),
        app_folder=str(tmp_path / "app_data"),
    )


def _scrape_day_at(publisher, clock):
    """_scrape_day() as if the time were ``clock``."""

    def fake_now(backfill_hours=0):
        return clock - datetime.timedelta(hours=backfill_hours)

    with patch("publishers.base_publisher.now", fake_now):
        return publisher._scrape_day().date()


def _published_at(publisher, clock):
    """Record a finished publish at ``clock``."""
    PublishStateFile(publisher.app_folder).record(CLEANED, clock)


def test_just_after_midnight_with_no_publish_yet_asks_for_yesterday(publisher):
    # files a chain posted just before midnight are still picked up
    assert _scrape_day_at(publisher, _at(9, 0, 30)) == datetime.date(2026, 12, 8)


def test_just_after_the_midnight_publish_asks_for_today(publisher):
    # the case seen on staging: published 00:55, next cycle at 00:55
    _published_at(publisher, _at(9, 0, 55))
    assert _scrape_day_at(publisher, _at(9, 0, 55)) == datetime.date(2026, 12, 9)


def test_an_older_publish_does_not_change_the_backfill(publisher):
    # yesterday's publish: 00:30 today still asks for yesterday
    _published_at(publisher, _at(8, 0, 55))
    assert _scrape_day_at(publisher, _at(9, 0, 30)) == datetime.date(2026, 12, 8)


def test_during_the_day_asks_for_today(publisher):
    _published_at(publisher, _at(9, 0, 55))
    assert _scrape_day_at(publisher, _at(9, 14, 0)) == datetime.date(2026, 12, 9)


def test_a_day_given_by_hand_wins(tmp_path):
    given = datetime.datetime(2026, 12, 1, 12, 0)
    publisher = BaseSupermarketDataPublisher(
        long_term_db_target=Mock(),
        short_term_db_target=Mock(),
        app_folder=str(tmp_path / "app_data"),
        when_date=given,
    )
    _published_at(publisher, _at(9, 0, 55))
    assert publisher._scrape_day() == given
