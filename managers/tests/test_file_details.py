"""Every Kafka data row carries what its source file's name says,
so downstream services never parse file names or import the scraper/parser
libraries."""

import os
from unittest.mock import MagicMock

from data_models.raw_schema import file_name_to_file_type_and_chain
from data_models.file_details import (
    file_details,
    name_parts,
)
from managers.cache_manager import CacheState
from managers.large_file_push_manager import LargeFilePushManager
from managers.stream_push_manager import row_to_item
from remotes import ShortTermDatabaseUploader

NAME = "PriceFull7290027600007-001-202512180300.xml"
DETAILS = {
    "chain": "shufersal",
    "file_type": "PRICE_FULL_FILE",
    "chain_id": "7290027600007",
    "store_number": "001",
    "file_date": "2025-12-18T03:00:00",
}


def test_output_file_name_gives_file_type_and_chain():
    assert file_name_to_file_type_and_chain("price_full_file_shufersal.csv") == (
        "PRICE_FULL_FILE",
        "shufersal",
    )
    assert file_name_to_file_type_and_chain("price_file_shufersal.csv") == (
        "PRICE_FILE",
        "shufersal",
    )
    assert file_name_to_file_type_and_chain(
        "promo_full_file_mahsani_ashuk_new_source.csv"
    ) == ("PROMO_FULL_FILE", "mahsani_ashuk_new_source")
    assert file_name_to_file_type_and_chain("test_file.csv") == (None, None)


def test_file_details_reads_the_name_once():
    assert file_details("price_full_file", "SHUFERSAL", NAME).fields() == DETAILS


def test_a_name_the_parser_cant_read_keeps_chain_and_type(caplog):
    name_parts.cache_clear()
    assert file_details("STORE_FILE", "shufersal", "weird.xml").fields() == {
        "chain": "shufersal",
        "file_type": "STORE_FILE",
    }
    assert "Unreadable source file name: file_name=weird.xml" in caplog.text


def test_streamed_row_carries_the_details_at_the_top_level():
    row = {"found_folder": "dumps/Shufersal", "file_name": NAME, "itemcode": "1"}
    item = row_to_item(row, 3, file_details("PRICE_FULL_FILE", "SHUFERSAL", NAME))
    assert item == {
        "row_index": 3,
        "found_folder": "dumps/Shufersal",
        "file_name": NAME,
        "content": {"itemcode": "1"},
        **DETAILS,
    }


def test_csv_push_row_carries_the_details(tmp_path):
    with open(os.path.join(tmp_path, "price_full_file_shufersal.csv"), "w") as f:
        f.write("found_folder,file_name,itemcode\n")
        f.write(f"dumps/Shufersal,{NAME},1\n")
    db = MagicMock(spec=ShortTermDatabaseUploader)
    LargeFilePushManager(str(tmp_path), db).process_file(
        "price_full_file_shufersal.csv", CacheState({})
    )
    table, rows = db._insert_to_destinations.call_args_list[0].args
    assert table == "price_full_file_shufersal"
    assert rows == [
        {
            "row_index": 0,
            "found_folder": "dumps/Shufersal",
            "file_name": NAME,
            "content": {"itemcode": "1"},
            **DETAILS,
        }
    ]


def test_a_name_without_a_date_is_logged_and_left_empty(caplog):
    name_parts.cache_clear()
    assert name_parts("Stores7290027600007-000.gz").fields() == {}
    assert "Unreadable source file name: file_name=Stores7290027600007-000.gz" in (
        caplog.text
    )
