"""The source file fields each Kafka data row carries, read by the parser's
own DumpFile: extracted_chain_id, extracted_store_number, extracted_date and
detected_filetype. Downstream services never read a file name or import the
libraries. A name that can't be read adds no fields.
"""

from functools import lru_cache
from typing import Dict

from utils import Logger

# Logged when a source file's name can't be read; Grafana counts these lines.
UNREADABLE_NAME = "Unreadable source file name:"


@lru_cache(maxsize=4096)
def read_file_name(found_folder: str, file_name: str):
    """The parser's DumpFile for a source file (file_name_to_components, the
    same call the parser makes before it parses a file), or None, logged as
    an error once per name, when the name can't be read."""
    # Imported here so the scraper-only code paths don't need the parser.
    from il_supermarket_parsers.utils.loading_utils import (  # pylint: disable=import-outside-toplevel
        file_name_to_components,
    )

    try:
        return file_name_to_components(found_folder, file_name)
    except Exception as err:  # pylint: disable=broad-except
        Logger.error(f"{UNREADABLE_NAME} file_name={file_name} error={err}")
        return None


def file_fields(found_folder: str, file_name: str) -> Dict[str, str]:
    """The DumpFile fields every Kafka row of this source file carries."""
    dump = read_file_name(found_folder, file_name)
    if dump is None:
        return {}
    return {
        "extracted_chain_id": dump.extracted_chain_id,
        "extracted_store_number": dump.extracted_store_number,
        "extracted_date": dump.extracted_date.isoformat(),
        "detected_filetype": dump.detected_filetype.name,
    }
