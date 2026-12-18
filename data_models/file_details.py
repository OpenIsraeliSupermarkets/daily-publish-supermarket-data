"""The source file fields each Kafka data row carries: chain, file_type,
chain_id, store_number and file_date.

The parts come from the parser's own file_name_to_components, so downstream
services never read a file name or import the libraries. A part that isn't
known is left out, never sent as null.
"""

from functools import lru_cache

from data_models.raw_schema import FileDetails
from utils import Logger

# Logged when a source file's name can't be read; Grafana counts these lines.
UNREADABLE_NAME = "Unreadable source file name:"


@lru_cache(maxsize=4096)
def name_parts(file_name: str) -> FileDetails:
    """What a source file's name says: file_type, chain_id, store_number and
    file_date (the time written in the name, Israel time, no offset).

    Read by the parser's own file_name_to_components, the same call the
    parser makes before it parses a file, so every row it writes has a
    readable name. A name that still can't be read is logged as an error
    (once per name) and its parts stay None.
    """
    # Imported here so the scraper-only code paths don't need the parser.
    from il_supermarket_parsers.utils.loading_utils import (  # pylint: disable=import-outside-toplevel
        file_name_to_components,
    )

    try:
        dump = file_name_to_components("", file_name)
    except Exception as err:  # pylint: disable=broad-except
        Logger.error(f"{UNREADABLE_NAME} file_name={file_name} error={err}")
        return FileDetails()
    return FileDetails(
        file_type=dump.detected_filetype.name,
        chain_id=str(dump.extracted_chain_id),
        store_number=str(dump.extracted_store_number),
        file_date=dump.extracted_date.isoformat(),
    )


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
