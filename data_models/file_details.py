"""What a source file's name says, written once by the fetcher.

The fetcher is the only service that knows the scraper and parser libraries.
So it reads each source file's name and writes the parts into everything it
sends about that file: Kafka data rows, status rows and the Kaggle CSVs. The
fields are chain, file_type, chain_id, store_number and file_date. Downstream
services read these fields and never parse a file name or import the
libraries themselves.

A part the name doesn't hold is left out of the row, never sent as null. On a
data row, chain and file_type come from the table, so they are always there.
"""

from functools import lru_cache
from typing import Dict, Optional, Tuple

from il_supermarket_scarper import FileTypesFilters

FILE_DETAIL_FIELDS = ("chain", "file_type", "chain_id", "store_number", "file_date")


def _file_type_names() -> Tuple[str, ...]:
    # Longest first, so "price_full_file_" wins over "price_file_".
    return tuple(sorted((f.name for f in FileTypesFilters), key=len, reverse=True))


def split_table_name(table: str) -> Tuple[Optional[str], Optional[str]]:
    """(file type, chain) of a table named by raw_schema.get_table_name.

    The chain may hold underscores, so the file type is matched as a prefix.
    Returns (None, None) when no known file type starts the name.
    """
    lower = table.lower()
    for name in _file_type_names():
        prefix = name.lower() + "_"
        if lower.startswith(prefix) and len(lower) > len(prefix):
            return name, lower[len(prefix) :]
    return None, None


@lru_cache(maxsize=4096)
def name_parts(file_name: str) -> Dict[str, str]:
    """What a source file's name says: file_type, chain_id, store_number and
    file_date (the time written in the name, Israel time, no offset).

    A part the name doesn't hold is left out. The file type and chain id come
    from the name's prefix, so a name without a store or a date still gives
    them.
    """
    # Imported here so the scraper-only code paths don't need the parser.
    from il_supermarket_parsers.utils.loading_utils import (  # pylint: disable=import-outside-toplevel
        file_name_to_components,
        filename_to_file_type_and_chain_id,
    )

    parts: Dict[str, Optional[str]] = {}
    prefix = file_name.split(".")[0].split("-")[0]
    try:
        file_type, chain_id = filename_to_file_type_and_chain_id(prefix)
        parts["file_type"] = file_type.name
        parts["chain_id"] = str(chain_id)
    except Exception:  # pylint: disable=broad-except
        pass
    try:
        dump = file_name_to_components("", file_name)
        parts["store_number"] = str(dump.extracted_store_number)
        parts["file_date"] = dump.extracted_date.isoformat()
    except Exception:  # pylint: disable=broad-except
        pass
    return {k: v for k, v in parts.items() if v}


def file_details(file_type: str, chain: str, file_name: str) -> Dict[str, str]:
    """The file fields every Kafka row of this source file carries; a field
    that isn't known is left out."""
    details = dict(name_parts(file_name)) if file_name else {}
    # The table (Kafka topic) names the file type the parser read the file
    # as, so it wins over the name's prefix.
    if file_type:
        details["file_type"] = file_type.upper()
    if chain:
        details["chain"] = chain.lower()
    return {k: details[k] for k in FILE_DETAIL_FIELDS if k in details}


def table_file_details(table: str, file_name: str) -> Dict[str, str]:
    """file_details for a row of the given table (the Kafka topic)."""
    file_type, chain = split_table_name(table)
    return file_details(file_type, chain, file_name)


FILE_DETAILS_PREFIX = "file_details_"


def file_details_name(table: str) -> str:
    """Name of a table's side file in the Kaggle dataset. It ends with the
    table name, so the packer puts it in the same chain zip as the table's
    CSV, and it is JSON, so nothing reads it as a data table."""
    return f"{FILE_DETAILS_PREFIX}{table}.json"


def is_file_details_name(file_name: str) -> bool:
    return file_name.startswith(FILE_DETAILS_PREFIX) and file_name.endswith(".json")
