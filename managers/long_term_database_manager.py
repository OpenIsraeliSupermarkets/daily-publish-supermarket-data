import os
import json
from utils import Logger
import shutil
from remotes import LongTermDatabaseUploader
from utils import now
from managers.quality_indicators import (
    PARSER_QUALITY_FILENAME,
    PIPELINE_HEALTH_FILENAME,
    SCRAPER_QUALITY_FILENAME,
)


class LongTermDatasetManager:
    """
    Manages the long-term storage and organization of supermarket data.

    This class provides an abstraction layer for handling both local and remote storage
    of supermarket data, including parser outputs and scraper status files. It manages
    the staging, uploading, and versioning of datasets to remote storage platforms.

    Attributes:
        when (datetime): Timestamp of the current operation
        enabled_scrapers (str): Comma-separated list of enabled scrapers or "ALL"
        enabled_file_types (str): Comma-separated list of enabled file types or "ALL"
        remote_database_manager: Instance of the remote database uploader
        outputs_folder (str): Path to the outputs directory
        status_folder (str): Path to the status directory
    """

    def __init__(
        self,
        outputs_folder,
        long_term_db_target: LongTermDatabaseUploader,
        scraping_status_folder,
        converting_status_folder,
        quality_folder=None,
        enabled_scrapers=None,
        enabled_file_types=None,
        run_id=None,
    ):
        """
        Initialize the LongTermDatasetManager.

        Args:
            outputs_folder (str): Path to the outputs directory
            status_folder (str): Path to the status directory
            long_term_db_target (class): Class to use for remote database management
            enabled_scrapers (list, optional): List of enabled scrapers
            enabled_file_types (list, optional): List of enabled file types
            run_id (str, optional): Put in the version message, so the version
                can be matched to the publish that made it (#211, #220)
        """
        self.when = now()
        self.run_id = run_id
        self.enabled_scrapers = (
            "ALL" if not enabled_scrapers else ",".join(enabled_scrapers)
        )
        self.enabled_file_types = (
            "ALL" if not enabled_file_types else ",".join(enabled_file_types)
        )
        self.remote_database_manager = long_term_db_target
        self.outputs_folder = outputs_folder
        self.scraping_status_folder = scraping_status_folder
        self.converting_status_folder = converting_status_folder
        self.quality_folder = quality_folder

    def _read_parser_status(self):
        """
        Read and parse the parser status file.

        Returns:
            list: List of dictionaries containing file paths and descriptions
                  for successfully created files
        """
        descriptions = []
        for file in os.listdir(self.converting_status_folder):
            if file.endswith(".json"):
                descriptions.append(
                    {
                        "path": file,
                        "description": f"Parser status file for '{file}' execution.",
                    }
                )
        return descriptions

    def _read_scraper_status_files(self):
        """
        Read all scraper status files from the status directory.

        Returns:
            list: List of dictionaries containing file paths and descriptions
                  for each scraper status file
        """
        descriptions = []
        for file in os.listdir(self.scraping_status_folder):
            if file.endswith(".json"):
                descriptions.append(
                    {
                        "path": file,
                        "description": f"Scraper status file for '{file}' execution.",
                    }
                )
        return descriptions

    def compose(self):
        """
        Stage data for upload to the remote database.

        This method stages both the outputs folder and status folder,
        increments the dataset version index, and packs staged files into
        one zip per scraper.
        """
        self.remote_database_manager.stage(self.outputs_folder)
        self.remote_database_manager.stage(self.scraping_status_folder)
        self.remote_database_manager.stage(self.converting_status_folder)
        if self.quality_folder and os.path.isdir(self.quality_folder):
            self.remote_database_manager.stage(self.quality_folder)
        self.remote_database_manager.increase_index()
        self.remote_database_manager.pack_staged_files()

    def upload(self):
        """
        Upload staged data to the remote dataset.

        Creates a new version of the dataset with updated files and metadata.
        Includes parser status, scraper status, and processed files.

        Raises:
            ValueError: If the upload fails
        """
        resources = {
            "title": "Israeli Supermarkets 2024",
            "resources": [
                {
                    "path": "index.json",
                    "description": "Index mapping between Kaggle versions and dataset creation times",
                },
                {
                    "path": "parser-status.json",
                    "description": "Parser status file",
                },
                {
                    "path": SCRAPER_QUALITY_FILENAME,
                    "description": "Scraper quality indicators across the full status window",
                },
                {
                    "path": PARSER_QUALITY_FILENAME,
                    "description": "Parser quality indicators across the full status window",
                },
                {
                    "path": PIPELINE_HEALTH_FILENAME,
                    "description": "Overall scrape/parse pipeline health indicators",
                },
            ]
            + self._read_parser_status()
            + self._read_scraper_status_files(),
        }
        try:
            self.remote_database_manager.upload_to_dataset(
                message=self._version_message(),
                **resources,
            )
        except Exception as e:
            Logger.critical(f"Error uploading file: {e}")
            raise ValueError(f"Error uploading file: {e}")

    def _version_message(self):
        """The Kaggle version notes; they start with the run id when there is one."""
        message = f"Update-Time: {self.when}, Scrapers:{self.enabled_scrapers}, Files:{self.enabled_file_types}"
        if self.run_id:
            message = f"Run: {self.run_id}, {message}"
        return message

    def clean(self):
        """
        Clean up temporary files and resources used during the upload process.
        """
        shutil.rmtree(self.outputs_folder, ignore_errors=True)
        shutil.rmtree(self.scraping_status_folder, ignore_errors=True)
        shutil.rmtree(self.converting_status_folder, ignore_errors=True)
        if self.quality_folder:
            shutil.rmtree(self.quality_folder, ignore_errors=True)
        self.remote_database_manager.clean()

    def reverse(self, dataset_path):
        """
        Reverse the staging operations by unstaging folders from the remote database.

        This method unstages both the outputs folder and status folder that were
        previously staged via the compose() method.
        """
        shutil.rmtree(self.outputs_folder, ignore_errors=True)
        shutil.rmtree(self.status_folder, ignore_errors=True)
        os.makedirs(self.outputs_folder, exist_ok=True)
        os.makedirs(self.status_folder, exist_ok=True)
        if os.path.isdir(dataset_path):
            # Determine subfolder based on file type
            for file in os.listdir(dataset_path):
                # if not in enabled scrapers or index.json, skip
                if (
                    not any(
                        scraper.lower() in file.lower()
                        for scraper in self.enabled_scrapers.split(",")
                    )
                    and file != "parser-status.json"
                ):
                    continue

                if file.endswith(".csv") or file == "parser-status.json":
                    self.remote_database_manager.unstage(file, self.outputs_folder)
                else:
                    self.remote_database_manager.unstage(file, self.status_folder)

    def download(self):
        """
        Download the data from the long-term database.
        """
        dataset_path = self.remote_database_manager.download()
        self.reverse(dataset_path)
        return dataset_path
