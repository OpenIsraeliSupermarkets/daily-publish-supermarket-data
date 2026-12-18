import os
from utils import Logger
import pandas as pd
from remotes import ShortTermDatabaseUploader
from managers.cache_manager import CacheState
from data_models.raw_schema import (
    DataTable,
    file_name_to_file_type_and_chain,
    file_name_to_table,
)
from data_models.file_details import file_details
from utils.mongo_bson import sanitize_for_mongo


class LargeFilePushManager:

    def __init__(
        self,
        outputs_folder: str,
        database_manager: ShortTermDatabaseUploader,
        chunk_size: int = 10000,
    ):
        """Initialize the LargeFilePushManager.
        The manager is responsible for pushing large files on a limited RAM machine.
        It does so by reading the file in chunks and uploading to the database.
        Args:
            outputs_folder (str): Path to the folder containing files to process
            database_manager (ShortTermDatabaseManager): Database manager for data insertion
            chunk_size (int): Number of rows to process in each chunk
        """
        self.outputs_folder = outputs_folder
        self.database_manager = database_manager
        self.chunk_size = chunk_size

    def _get_header(self, file: str):
        file_path = os.path.join(self.outputs_folder, file)
        return pd.read_csv(file_path, nrows=0).columns

    def process_file(self, file: str, local_cache: CacheState) -> None:
        """Process a large file in chunks and upload to database.

        Args:
            file (str): Name of the file to process
            local_cache (CacheState): Cache object to track processed rows
        """
        file_path = os.path.join(self.outputs_folder, file)
        target_table_name = file_name_to_table(file)
        # the file names the file type and chain of every row in it
        file_type, chain = file_name_to_file_type_and_chain(file)
        Logger.info(f"Pushing {file} to {target_table_name}")

        # Get last processed row from cache
        last_row = local_cache.get_last_processed_row(file, default=-1)
        Logger.info(f"Last row: {last_row}")
        # source files the streaming push already delivered in full (#114)
        streamed = set(local_cache.get_streamed_files())

        # Read header for column names
        header = self._get_header(file)
        Logger.info(f"Header: {header}")

        last_row_saw = None
        open_file = None
        total_expected_records = 0
        # Process file in chunks.
        # Every cell is read as text, exactly as the parser wrote it: pandas
        # must not guess types per chunk, which turns "00123" into 123 and an
        # integer column with an empty cell into 123.0 (#256).
        # Only an empty cell is "missing": the CSV is delta-encoded, so an
        # empty cell repeats the row above and is filled by ffill() below.
        # Any text, including "NA", "N/A", "null" or "None", is chain data
        # and is kept as is (#255).
        for chunk in pd.read_csv(
            file_path,
            skiprows=lambda x: x <= last_row + 1,  # skip header and rows up to last_row
            names=header,
            chunksize=self.chunk_size,
            dtype=str,
            keep_default_na=False,
            na_values=[""],
        ):

            if chunk.empty:
                Logger.warning(f"Chunk is empty,exiting... ")
                break

            if last_row_saw is None:
                if pd.isna(chunk.iloc[0]['file_name']) or pd.isna(chunk.iloc[0]['found_folder']):
                    Logger.critical(f"First row is empty, critical error,exiting... ")
                    break


            # Set index releative to the 'last_row'
            stop_index = last_row + 1 + chunk.shape[0]
            chunk.index = range(last_row + 1, stop_index)
            # update for next itreation
            last_row = stop_index - 1
            # log the batch
            Logger.info(
                f"Batch start: {chunk.iloc[0].name}, end: {chunk.iloc[-1].name}"
            )

            # Handle overlap with previous chunk if exists
            if last_row_saw is not None:
                chunk = pd.concat([last_row_saw, chunk])

            # Process and upload chunk
            eof_to_send = []
            last_completed_row = None
            try:
                chunk = chunk.reset_index(names=["row_index"]).ffill()
                records = chunk.to_dict(orient="records")
                # The first record is the previous chunk's last row, prepended
                # only as the ffill source. It was already sent and counted
                # with the previous chunk, so skip it here (#110).
                if last_row_saw is not None:
                    records = records[1:]
                items = []
                for record in records:
                    if open_file is None:
                        open_file = record["file_name"]
                        total_expected_records = 0

                    if open_file == record["file_name"]:
                        total_expected_records += 1
                    else:
                        if open_file not in streamed:
                            eof_to_send.append(
                                {
                                    "file_complete": "true",
                                    "file_name": open_file,
                                    "total_expected_records": total_expected_records,
                                }
                            )
                        open_file = record["file_name"]
                        total_expected_records = 1
                        last_completed_row = record["row_index"] - 1

                    if record["file_name"] in streamed:
                        continue
                    items.append(
                        DataTable(
                            row_index=record["row_index"],
                            found_folder=record["found_folder"],
                            file_name=record["file_name"],
                            content={
                                k: v
                                for k, v in record.items()
                                if k not in ["row_index", "found_folder", "file_name"]
                            },
                            **file_details(
                                file_type, chain, record["file_name"]
                            ).fields(),
                        ).to_dict()
                    )
            except Exception as e:
                Logger.error(f"Error processing chunk: {e}")
                Logger.error(f"Chunk: {chunk}")
                raise e

            if items:
                self.database_manager._insert_to_destinations(
                    target_table_name, [sanitize_for_mongo(item) for item in items]
                )
            if eof_to_send:
                self.database_manager._insert_to_destinations(
                    target_table_name,
                    [sanitize_for_mongo(e) for e in eof_to_send],
                )
            if last_completed_row is not None:
                # Track progress at the last completed source file, whose next
                # row is a full (unmasked) row. CacheManager saves it right away
                # (and on exit), so a restart resumes there instead of from
                # row 0. The rows of the source file that was still
                # open are sent again, so consumers must tolerate re-sent
                # records (#108).
                local_cache.update_last_processed_row(file, last_completed_row)
            # Save last row for next iteration
            last_row_saw = chunk.tail(1).set_index("row_index")

        if open_file is not None and open_file not in streamed:
            self.database_manager._insert_to_destinations(
                target_table_name,
                [
                    sanitize_for_mongo(
                        {
                            "file_complete": "true",
                            "file_name": open_file,
                            "total_expected_records": total_expected_records,
                        }
                    )
                ],
            )
        # Update cache with last processed row
        local_cache.update_last_processed_row(file, last_row)
        Logger.info(f"Completed pushing {file}")
