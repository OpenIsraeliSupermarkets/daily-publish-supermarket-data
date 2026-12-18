"""Every Kafka row and status row carries what its source file's name says,
so downstream services never parse file names or import the scraper/parser
libraries."""

import json
import os
from unittest.mock import MagicMock

from data_models.file_details import (
    file_details,
    is_file_details_name,
    name_parts,
    split_table_name,
)
from managers.long_term_database_manager import LongTermDatasetManager
from remotes.long_term.packer import StagedDatasetPacker
from managers.cache_manager import CacheState
from managers.large_file_push_manager import LargeFilePushManager
from managers.short_term_database_manager import ShortTermDBDatasetManager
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


def test_table_name_splits_on_the_longest_file_type():
    assert split_table_name("price_full_file_shufersal") == (
        "PRICE_FULL_FILE",
        "shufersal",
    )
    assert split_table_name("price_file_shufersal") == ("PRICE_FILE", "shufersal")
    # a chain name may hold underscores
    assert split_table_name("promo_full_file_mahsani_ashuk_new_source") == (
        "PROMO_FULL_FILE",
        "mahsani_ashuk_new_source",
    )
    assert split_table_name("test_file") == (None, None)


def test_file_details_reads_the_name_once():
    assert file_details("price_full_file", "SHUFERSAL", NAME) == DETAILS


def test_a_name_the_parser_cant_read_keeps_chain_and_type():
    assert file_details("STORE_FILE", "shufersal", "weird.xml") == {
        "chain": "shufersal",
        "file_type": "STORE_FILE",
    }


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


def test_a_name_without_a_date_still_gives_type_and_chain_id():
    assert name_parts("Stores7290027600007-000.gz") == {
        "file_type": "STORE_FILE",
        "chain_id": "7290027600007",
    }


def test_status_row_carries_the_name_parts_next_to_its_envelope():
    db = MagicMock(spec=ShortTermDatabaseUploader)
    manager = ShortTermDBDatasetManager(
        app_folder="unused",
        outputs_folder="unused",
        status_folder="unused",
        short_term_db_target=db,
        enabled_scrapers=["SHUFERSAL"],
        enabled_file_types=["PRICE_FULL_FILE"],
        scraping_status_folder="unused",
        converting_status_folder="unused",
    )
    envelope = {
        "chain": "shufersal",
        "stage": "scraper",
        "section": "events",
        "source_status_file": "shufersal.json",
    }
    with_name = MagicMock()
    with_name.model_dump_json.return_value = f'{{"file_name": "{NAME}"}}'
    without_name = MagicMock()
    without_name.model_dump_json.return_value = '{"status": "started"}'

    manager._push_status_rows([with_name, without_name], envelope, set(), [])

    _, rows = db._insert_to_destinations.call_args.args
    assert {k: rows[0][k] for k in DETAILS} == DETAILS
    assert rows[0]["data"] == {"file_name": NAME}
    assert not (set(DETAILS) - {"chain"}) & set(rows[1])


def test_kaggle_side_file_lists_each_source_file_once(tmp_path):
    outputs = tmp_path / "outputs"
    outputs.mkdir()
    other = "PriceFull7290027600007-002-202512180300.xml"
    # delta-encoded: an empty cell repeats the row above
    (outputs / "price_full_file_shufersal.csv").write_text(
        "found_folder,file_name,itemcode\n"
        f"dumps/Shufersal,{NAME},1\n"
        ",,2\n"
        f"dumps/Shufersal,{other},3\n"
    )
    (outputs / "not_a_table.csv").write_text("something\n1\n")
    manager = LongTermDatasetManager(
        outputs_folder=str(outputs),
        long_term_db_target=MagicMock(),
        scraping_status_folder=str(tmp_path / "s"),
        converting_status_folder=str(tmp_path / "c"),
    )
    target = tmp_path / "details"
    target.mkdir()

    assert manager._write_file_details(str(target)) == 1
    assert os.listdir(target) == ["file_details_price_full_file_shufersal.json"]
    details = json.loads(
        (target / "file_details_price_full_file_shufersal.json").read_text()
    )
    assert details == {
        NAME: DETAILS,
        other: {**DETAILS, "store_number": "002"},
    }


def test_side_file_packs_into_its_chain_zip():
    groups = StagedDatasetPacker().group_files_by_scraper(
        [
            "price_full_file_shufersal.csv",
            "file_details_price_full_file_shufersal.json",
        ]
    )
    assert len(groups) == 1 and "misc" not in groups
    assert is_file_details_name("file_details_price_full_file_shufersal.json")
    assert not is_file_details_name("price_full_file_shufersal.csv")
