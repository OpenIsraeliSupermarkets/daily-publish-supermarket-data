"""
Integration tests for the BaseSupermarketDataPublisher class.
Tests the various operations of the publisher including scraping, converting, and uploading data.
"""

import os
import shutil
import pytest
import tempfile
from remotes import DummyFileStorage, DummyDocumentDbUploader
from utils import now
from tests.validation_utils import (
    validate_scraper_output,
    validate_converting_output,
    validate_state_after_api_update,
    validate_long_term_structure,
    validate_local_structure_deleted,
    scrapers_to_test,
)
from publishers import base_publisher
from publishers.base_publisher import BaseSupermarketDataPublisher


def test_execute_scraping_integration():
    """
    Integration test for the scraping execution.

    Note: This test is marked as integration because it would actually invoke
    the ScarpingTask which might do external API calls or other side effects.
    In a CI/CD pipeline, you might want to skip this test with --skip-integration.
    """
    # Create a temporary directory for testing
    temp_dir = tempfile.mkdtemp(prefix="test_scraping_")

    try:
        # Create a publisher with minimum scraping processes
        enabled_scrapers = scrapers_to_test()
        publisher = BaseSupermarketDataPublisher(
            app_folder=temp_dir,
            number_of_scraping_processes=5,
            enabled_scrapers=enabled_scrapers,
            limit=1,  # Limit to just 1 item for faster tests
        )

        # Execute scraping
        publisher._execute_scraping()

        # Check if the data folder was created
        validate_scraper_output(
            publisher.data_folder, publisher.scraping_status_folder, enabled_scrapers
        )

    except Exception as e:
        pytest.fail(f"Scraping function raised an exception: {e}")
    finally:
        # Clean up
        shutil.rmtree(temp_dir)


def test_execute_converting_integration():
    """
    Integration test for the converting execution.

    This test depends on data from scraping, so it would normally be run
    after test_execute_scraping_integration.
    """
    # Create a temporary directory for testing
    temp_dir = tempfile.mkdtemp(prefix="test_converting_")

    try:
        # Create a publisher with minimum processing
        enabled_scrapers = scrapers_to_test()
        publisher = BaseSupermarketDataPublisher(
            app_folder=temp_dir,
            number_of_scraping_processes=5,
            number_of_parseing_processs=5,
            limit=1,
            enabled_scrapers=enabled_scrapers,
        )

        # We need to run scraping first to get data to convert
        publisher._execute_scraping()

        # Execute converting
        publisher._execute_converting()

        # the csv file was created and the parser states
        validate_converting_output(
            publisher.data_folder,
            publisher.converting_status_folder,
            publisher.outputs_folder,
            enabled_scrapers,
        )

        # status didn't changed
        validate_scraper_output(
            publisher.data_folder, publisher.scraping_status_folder, enabled_scrapers
        )

    except Exception as e:
        pytest.fail(f"Converting function raised an exception: {e}")
    finally:
        # Clean up
        shutil.rmtree(temp_dir)


def test_dump_files_clean_integration():
    """
    Integration test for updating the API database.

    This test depends on data from converting, so it would normally be run
    after test_execute_converting_integration.
    """
    # Create a temporary directory for testing
    temp_dir = tempfile.mkdtemp(prefix="test_api_db_")

    try:
        # Create a publisher with minimum processing
        enabled_scrapers = scrapers_to_test()
        publisher = BaseSupermarketDataPublisher(
            app_folder=temp_dir,
            number_of_scraping_processes=5,
            number_of_parseing_processs=5,
            limit=1,
            enabled_scrapers=enabled_scrapers,
        )

        # We need to run scraping and converting first
        publisher._execute_scraping()
        publisher._execute_converting()
        publisher._clean_all_dump_files()

        validate_converting_output(
            publisher.data_folder,
            publisher.converting_status_folder,
            publisher.outputs_folder,
            enabled_scrapers,
            dump_files_deleted=True,
        )

        # status didn't changed
        validate_scraper_output(
            publisher.data_folder,
            publisher.scraping_status_folder,
            enabled_scrapers,
            dump_files_deleted=True,
        )

        # Check if the DummyDocumentDbUploader was updated
        # In a real implementation, we would need to check the actual database state
    except Exception as e:
        pytest.fail(f"API database update function raised an exception: {e}")
    finally:
        # Clean up
        shutil.rmtree(temp_dir)


def test_update_api_database_integration():
    """
    Integration test for updating the API database.

    This test depends on data from converting, so it would normally be run
    after test_execute_converting_integration.
    """
    # Create a temporary directory for testing
    temp_dir = tempfile.mkdtemp(prefix="test_api_db_")

    try:
        # Create a publisher with minimum processing
        enabled_scrapers = scrapers_to_test()
        short_term_db_target = DummyDocumentDbUploader(db_path=temp_dir)
        publisher = BaseSupermarketDataPublisher(
            app_folder=temp_dir,
            number_of_scraping_processes=5,
            number_of_parseing_processs=5,
            limit=1,
            enabled_scrapers=enabled_scrapers,
            short_term_db_target=short_term_db_target,
        )

        # We need to run scraping and converting first
        publisher._execute_scraping()
        publisher._execute_converting()
        publisher._clean_all_dump_files()
        publisher._update_api_database()
        validate_converting_output(
            publisher.data_folder,
            publisher.converting_status_folder,
            publisher.outputs_folder,
            enabled_scrapers,
            dump_files_deleted=True,
        )

        # status didn't changed
        validate_scraper_output(
            publisher.data_folder,
            publisher.scraping_status_folder,
            enabled_scrapers,
            dump_files_deleted=True,
        )
        validate_state_after_api_update(
            publisher.app_folder,
            publisher.outputs_folder,
            enabled_scrapers,
            short_term_db_target,
        )

    finally:
        # Clean up
        shutil.rmtree(temp_dir)


def test_upload_to_kaggle_integration():
    """
    Integration test for uploading to Kaggle.

    This test depends on data from converting, so it would normally be run
    after test_execute_converting_integration.
    """
    # Create a temporary directory for testing
    temp_dir = tempfile.mkdtemp(prefix="test_kaggle_")

    try:
        # Create a publisher with minimum processing
        remote_dataset_path = os.path.join(temp_dir, "remote_test_dataset")
        stage_folder = os.path.join(temp_dir, "stage")

        long_term_db_target = DummyFileStorage(
            dataset_remote_path=remote_dataset_path,
            dataset_path=stage_folder,
            when=now(),
        )
        enabled_scrapers = scrapers_to_test()

        publisher = BaseSupermarketDataPublisher(
            app_folder=temp_dir,
            number_of_scraping_processes=5,
            number_of_parseing_processs=5,
            limit=1,
            enabled_scrapers=enabled_scrapers,
            long_term_db_target=long_term_db_target,
        )

        # We need to run scraping and converting first
        publisher._execute_scraping()
        publisher._execute_converting()

        # the csv file was created and the parser states
        validate_converting_output(
            publisher.data_folder,
            publisher.converting_status_folder,
            publisher.outputs_folder,
            enabled_scrapers,
        )

        # status didn't changed
        validate_scraper_output(
            publisher.data_folder, publisher.scraping_status_folder, enabled_scrapers
        )
        # Upload to Kaggle
        publisher._upload_to_kaggle()

        validate_long_term_structure(
            long_term_db_target, stage_folder, enabled_scrapers
        )

        # Check if the DummyFileStorage was updated
        # In a real implementation, we would need to check the actual Kaggle dataset
    except Exception as e:
        pytest.fail(f"Kaggle upload function raised an exception: {e}")
    finally:
        # Clean up
        shutil.rmtree(temp_dir)


def test_clean_all_source_data_integration():
    """
    Integration test for uploading to Kaggle and cleaning up.

    This test depends on data from converting, so it would normally be run
    after test_execute_converting_integration.
    """
    # Create a temporary directory for testing
    temp_dir = tempfile.mkdtemp(prefix="test_upload_clean_")

    try:
        # Create a publisher with minimum processing
        enabled_scrapers = scrapers_to_test()
        publisher = BaseSupermarketDataPublisher(
            app_folder=temp_dir,
            number_of_scraping_processes=5,
            number_of_parseing_processs=5,
            limit=1,
            enabled_scrapers=enabled_scrapers,
        )

        # We need to run scraping and converting first
        publisher._execute_scraping()
        publisher._execute_converting()

        # Upload to Kaggle and clean
        publisher._clean_all_source_data()

        # Verify that directories are cleaned
        validate_local_structure_deleted(
            publisher.app_folder,
            publisher.data_folder,
            publisher.outputs_folder,
            publisher.scraping_status_folder,
            publisher.converting_status_folder,
        )
    except Exception as e:
        pytest.fail(f"Upload and clean function raised an exception: {e}")
    finally:
        # Clean up anything that might remain
        if os.path.exists(temp_dir):
            shutil.rmtree(temp_dir)


def test_upload_to_kaggle_recomputes_quality_before_compose(monkeypatch):
    """Publishing rewrites the quality indicators before composing the dataset.

    The prod scrape job runs a pinned older image (decision 142), so the
    indicators it wrote must not be published as they are.
    """
    calls = []

    class FakeLongTermDatasetManager:
        """Records the order of the long-term manager calls."""

        def __init__(self, **kwargs):
            calls.append(("manager", kwargs["quality_folder"]))

        def compose(self):
            """Record the call."""
            calls.append(("compose",))

        def upload(self):
            """Record the call."""
            calls.append(("upload",))

        def clean(self):
            """Record the call."""
            calls.append(("clean",))

    def fake_write_quality_indicators(**kwargs):
        """Record the folders the indicators are written with."""
        calls.append(("quality", kwargs["quality_folder"], kwargs["outputs_folder"]))

    monkeypatch.setattr(
        base_publisher, "LongTermDatasetManager", FakeLongTermDatasetManager
    )
    monkeypatch.setattr(
        base_publisher, "write_quality_indicators", fake_write_quality_indicators
    )

    temp_dir = tempfile.mkdtemp(prefix="test_kaggle_quality_")
    try:
        publisher = BaseSupermarketDataPublisher(
            app_folder=temp_dir,
            enabled_scrapers=["BAREKET"],
            long_term_db_target=DummyFileStorage(
                dataset_remote_path=os.path.join(temp_dir, "remote"),
                dataset_path=os.path.join(temp_dir, "stage"),
                when=now(),
            ),
        )
        publisher._upload_to_kaggle()  # pylint: disable=protected-access

        assert calls[0] == (
            "quality",
            publisher.quality_folder,
            publisher.outputs_folder,
        )
        assert [call[0] for call in calls[1:]] == [
            "manager",
            "compose",
            "upload",
            "clean",
        ]
    finally:
        shutil.rmtree(temp_dir)


def _publisher_with_source_data(temp_dir):
    """Build a publisher whose source folders exist and hold a file each."""
    publisher = BaseSupermarketDataPublisher(
        app_folder=temp_dir,
        enabled_scrapers=["BAREKET"],
        long_term_db_target=DummyFileStorage(
            dataset_remote_path=os.path.join(temp_dir, "remote"),
            dataset_path=os.path.join(temp_dir, "stage"),
            when=now(),
        ),
    )
    folders = [
        publisher.data_folder,
        publisher.outputs_folder,
        publisher.converting_status_folder,
        publisher.scraping_status_folder,
        publisher.quality_folder,
    ]
    for folder in folders:
        os.makedirs(folder, exist_ok=True)
        with open(os.path.join(folder, "marker.txt"), "w", encoding="utf-8") as f:
            f.write("data")
    return publisher, folders


@pytest.mark.parametrize("error", [RuntimeError("upload failed"), SystemExit(143)])
def test_upload_and_clean_keeps_source_data_when_upload_fails(monkeypatch, error):
    """A failed or interrupted upload must not delete the scraped data.

    A SIGTERM during publishing becomes SystemExit (utils/signals.py); the
    data has to survive it so the next publish can retry.
    """
    temp_dir = tempfile.mkdtemp(prefix="test_upload_fail_")
    try:
        publisher, folders = _publisher_with_source_data(temp_dir)

        def failing_upload():
            raise error

        monkeypatch.setattr(publisher, "_upload_to_kaggle", failing_upload)

        with pytest.raises(type(error)):
            publisher._upload_and_clean()  # pylint: disable=protected-access

        for folder in folders:
            assert os.path.exists(os.path.join(folder, "marker.txt")), folder
    finally:
        shutil.rmtree(temp_dir)


def test_upload_and_clean_cleans_source_data_after_success(monkeypatch):
    """A successful upload cleans the source folders."""
    temp_dir = tempfile.mkdtemp(prefix="test_upload_ok_")
    try:
        publisher, folders = _publisher_with_source_data(temp_dir)
        monkeypatch.setattr(publisher, "_upload_to_kaggle", lambda: None)

        publisher._upload_and_clean()  # pylint: disable=protected-access

        for folder in folders:
            assert not os.path.exists(folder), folder
    finally:
        shutil.rmtree(temp_dir)
