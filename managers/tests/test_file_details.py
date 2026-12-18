"""Every Kafka data row carries the parser's DumpFile fields for its source
file, so downstream services never parse file names or import the
scraper/parser libraries."""

import os
from unittest.mock import MagicMock

from data_models.file_details import file_fields, read_file_name
from managers.cache_manager import CacheState
from managers.large_file_push_manager import LargeFilePushManager
from managers.stream_push_manager import row_to_item
from remotes import ShortTermDatabaseUploader

FOLDER = "dumps/Shufersal"
NAME = "PriceFull7290027600007-001-202512180300.xml"
FIELDS = {
    "extracted_chain_id": "7290027600007",
    "extracted_store_number": "001",
    "extracted_date": "2025-12-18T03:00:00",
    "detected_filetype": "PRICE_FULL_FILE",
}


def test_file_fields_come_from_the_dump_file():
    assert file_fields(FOLDER, NAME) == FIELDS


def test_a_name_the_parser_cant_read_adds_nothing_and_is_logged(caplog):
    read_file_name.cache_clear()
    assert file_fields(FOLDER, "weird.xml") == {}
    assert "Unreadable source file name: file_name=weird.xml" in caplog.text


def test_a_name_without_a_date_is_logged_and_left_empty(caplog):
    read_file_name.cache_clear()
    assert file_fields(FOLDER, "Stores7290027600007-000.gz") == {}
    assert "Unreadable source file name: file_name=Stores7290027600007-000.gz" in (
        caplog.text
    )


def test_streamed_row_carries_the_fields_at_the_top_level():
    row = {"found_folder": FOLDER, "file_name": NAME, "itemcode": "1"}
    assert row_to_item(row, 3) == {
        "row_index": 3,
        "found_folder": FOLDER,
        "file_name": NAME,
        "content": {"itemcode": "1"},
        **FIELDS,
    }


def test_csv_push_row_carries_the_fields(tmp_path):
    with open(os.path.join(tmp_path, "price_full_file_shufersal.csv"), "w") as f:
        f.write("found_folder,file_name,itemcode\n")
        f.write(f"{FOLDER},{NAME},1\n")
    db = MagicMock(spec=ShortTermDatabaseUploader)
    LargeFilePushManager(str(tmp_path), db).process_file(
        "price_full_file_shufersal.csv", CacheState({})
    )
    table, rows = db._insert_to_destinations.call_args_list[0].args
    assert table == "price_full_file_shufersal"
    assert rows == [
        {
            "row_index": 0,
            "found_folder": FOLDER,
            "file_name": NAME,
            "content": {"itemcode": "1"},
            **FIELDS,
        }
    ]
