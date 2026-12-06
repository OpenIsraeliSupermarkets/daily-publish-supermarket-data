"""Base module for remote database uploaders.

This module defines the abstract base class for all remote database uploaders,
ensuring consistent interface across different implementations.
"""

from abc import ABC, abstractmethod
import datetime
import os
import shutil

from utils.datetime_utils import now

from .packer import StagedDatasetPacker


class LongTermDatabaseUploader(ABC):
    """Abstract base class for uploading data to remote databases.

    This class defines the interface that all remote database uploaders must implement.
    It provides methods for managing dataset versions, uploading data, and checking
    update status.
    """

    NO_INDEX = -1

    def __init__(self, dataset_path: str, when: datetime.datetime | None = None):
        self.dataset_path = dataset_path
        # A fixed time (WHEN, for a backfill), or None: then each new version
        # is stamped with the time it is uploaded. In persist mode one process
        # uploads for days, so a time taken at start would repeat (#216).
        self.when = when
        self._packer = StagedDatasetPacker()

    @abstractmethod
    def increase_index(self):
        """Increment the dataset version index.

        This method should handle the logic for managing dataset versions
        and incrementing the version index as needed.
        """

    @abstractmethod
    def get_current_index(self):
        """Get the current index of the dataset.

        Returns:
            int: The current index of the dataset
        """

    @abstractmethod
    def upload_to_dataset(self, message):
        """Upload data to the remote dataset.

        Args:
            message (str): A message describing the upload/version
        """

    def clean(self):
        """Clean up any temporary files or resources.

        This method should handle cleanup of any temporary files, resources
        created during the upload process and the data that was uploaded.
        """
        shutil.rmtree(self.dataset_path, ignore_errors=True)

    def download(self):
        """Download the data from the remote dataset."""
        pass

    @abstractmethod
    def was_updated_in_last(self, seconds: int = 24 * 60 * 60) -> bool:
        """Check if the remote dataset was updated within specified hours.

        Args:
            seconds (int, optional): Number of seconds to look back. Defaults to 24*60*60.

        Returns:
            bool: True if the dataset was updated within specified hours,
                 False otherwise
        """

    @abstractmethod
    def list_files(self, chain=None, extension=None):
        """List all files in the remote dataset.

        Args:
            chain (str, optional): Filter files by chain name. Defaults to None.
            extension (str, optional): Filter files by extension. Defaults to None.
        Returns:
            list: List of file paths in the dataset
        """

    @abstractmethod
    def get_file_content(self, file_name):
        """Get the content of a specific file from the dataset.

        Args:
            file_name (str): Name of the file to retrieve

        Returns:
            pandas.DataFrame: Content of the file as a DataFrame
        """

    def stage(self, folder_or_file):
        """Stage a folder for upload to Kaggle.

        Args:
            folder_or_file (str): Path to the folder or file to stage
        """
        if os.path.isdir(folder_or_file):
            shutil.copytree(folder_or_file, self.dataset_path, dirs_exist_ok=True)
        else:
            shutil.copy2(folder_or_file, self.dataset_path)

    def pack_staged_files(self):
        """Pack staged files into one zip per scraper during compose."""
        self._packer.pack(self.dataset_path)

    def unpack_files(self, zip_names, dest_dir):
        """Fetch remote zips into dest_dir, extract them, and return member names."""
        os.makedirs(dest_dir, exist_ok=True)
        unpacked = []
        for zip_name in zip_names:
            local_zip = self.fetch_file(zip_name, dest_dir)
            unpacked.extend(self._packer.unpack_zip(local_zip, dest_dir))
        return unpacked

    def fetch_file(self, file_name, dest_dir):
        """Fetch a remote dataset file into dest_dir and return its local path.

        Args:
            file_name (str): Remote file name
            dest_dir (str): Local directory to place the file in

        Returns:
            str: Absolute path to the fetched file
        """
        raise NotImplementedError

    def unstage(self, folder_or_file, target_path):
        """Unstage a folder or file from the staged dataset path.

        Args:
            folder_or_file (str): Path to the original folder or file that was staged
        """
        if os.path.isdir(os.path.join(self.dataset_path, folder_or_file)):
            shutil.copytree(
                os.path.join(self.dataset_path, folder_or_file),
                os.path.join(target_path, folder_or_file),
                dirs_exist_ok=True,
            )
        else:
            shutil.copy2(
                os.path.join(self.dataset_path, folder_or_file),
                os.path.join(target_path, folder_or_file),
            )

    def _read_index(self, index):
        if index is None:
            return self.NO_INDEX
        return max(map(int, index.keys()))

    def _version_time(self):
        """The time a new version is stamped with: the fixed `when`, else now."""
        return self.when if self.when else now()

    def _increase_index(self, index):
        """Increase the index of the dataset."""
        stamp = self._version_time().strftime("%Y-%m-%d %H:%M:%S")
        if index is None or index == -1:
            index = {self.NO_INDEX + 1: stamp}
        else:
            index[str(max(map(int, index.keys())) + 1)] = stamp
        return index

    def _build_pattern(self, chain=None, extension=None):
        pattern = "*"
        if chain:
            pattern = f"*{chain.lower()}"
        if extension:
            pattern = f"{pattern}.{extension}"
        return pattern
