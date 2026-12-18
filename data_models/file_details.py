"""The source file fields each Kafka data row carries: chain, file_type,
chain_id, store_number and file_date.

The parts come from the parser's own file_name_to_components, so downstream
services never read a file name or import the libraries. A part that isn't
known is left out, never sent as null.
"""

from functools import lru_cache
from typing import Optional, Tuple

from il_supermarket_scarper import FileTypesFilters

from data_models.raw_schema import FileDetails
from utils import Logger

# Logged when a source file's name can't be read; Grafana counts these lines.
UNREADABLE_NAME = "Unreadable source file name:"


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
def name_parts(file_name: str) -> FileDetails:
    """What a source file's name says: file_type, chain_id, store_number and
    file_date (the time written in the name, Israel time, no offset).

    The parser skips any file whose name it can't read, so every row it
    writes has a readable name. A name that still can't be read is logged as
    an error (once per name) and the parts it doesn't hold stay None.
    """
    # Imported here so the scraper-only code paths don't need the parser.
    from il_supermarket_parsers.utils.loading_utils import (  # pylint: disable=import-outside-toplevel
        file_name_to_components,
        filename_to_file_type_and_chain_id,
    )

    parts = FileDetails()
    prefix = file_name.split(".")[0].split("-")[0]
    try:
        file_type, chain_id = filename_to_file_type_and_chain_id(prefix)
        parts.file_type = file_type.name
        parts.chain_id = str(chain_id)
        dump = file_name_to_components("", file_name)
        parts.store_number = str(dump.extracted_store_number)
        parts.file_date = dump.extracted_date.isoformat()
    except Exception as err:  # pylint: disable=broad-except
        Logger.error(f"{UNREADABLE_NAME} file_name={file_name} error={err}")
    return parts


def file_details(file_type: str, chain: str, file_name: str) -> FileDetails:
    """The file fields every Kafka row of this source file carries. The
    table (Kafka topic) names the file type the parser read the file as and
    the chain, so they win over the name."""
    details = name_parts(file_name).model_copy()
    if file_type:
        details.file_type = file_type.upper()
    if chain:
        details.chain = chain.lower()
    return details
