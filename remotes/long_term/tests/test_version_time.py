"""Each new Kaggle version is stamped with its own upload time (#216)."""

import datetime
from unittest import mock

import pytz

from remotes.long_term.file_storage import DummyFileStorage

ISRAEL = pytz.timezone("Asia/Jerusalem")
NINE = ISRAEL.localize(datetime.datetime(2026, 12, 6, 21, 0, 0))
TEN = NINE + datetime.timedelta(hours=1)


def _two_versions(uploader, clock):
    """Add two versions to an empty index, the clock moving between them."""
    with mock.patch("remotes.long_term.base.now", side_effect=clock):
        index = uploader._increase_index(None)  # pylint: disable=protected-access
        index = uploader._increase_index(index)  # pylint: disable=protected-access
    return list(index.values())


def test_without_when_each_version_gets_its_upload_time(tmp_path):
    """Persist mode: one uploader, two uploads an hour apart, two times."""
    uploader = DummyFileStorage(str(tmp_path / "data"), str(tmp_path / "remote"))
    assert _two_versions(uploader, [NINE, TEN]) == [
        "2026-12-06 21:00:00",
        "2026-12-06 22:00:00",
    ]


def test_a_fixed_when_is_kept_for_every_version(tmp_path):
    """Backfill (WHEN set): both versions use it, whatever the clock says."""
    backfill = ISRAEL.localize(datetime.datetime(2026, 11, 1, 8, 30, 0))
    uploader = DummyFileStorage(
        str(tmp_path / "data"), str(tmp_path / "remote"), when=backfill
    )
    assert _two_versions(uploader, [NINE, TEN]) == [
        "2026-11-01 08:30:00",
        "2026-11-01 08:30:00",
    ]
