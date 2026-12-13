import os
import sys
import asyncio

# Add parent directory to Python path so we can import modules from it
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from utils.logging_config import Logger
from utils.datetime_utils import now
from data_processing_validation import validate_data_processing
from static_validation import validate_data_storage
from il_supermarket_scarper import ScraperFactory


async def run_validations():

    # Run data processing validation
    # Run the validations concurrently
    tasks = []

    Logger.info("Starting data processing validation...")

    tasks.append(
        asyncio.create_task(
            asyncio.to_thread(validate_data_processing, uri=os.getenv("MONGODB_URI"))
        )
    )

    # Data kaggle validation task
    tasks.append(
        asyncio.create_task(
            asyncio.to_thread(
                validate_data_storage,
                os.getenv("KAGGLE_DATASET_REMOTE_NAME"),
                (
                    os.getenv("ENABLED_SCRAPERS")
                    or ",".join(ScraperFactory.all_scrapers_name())
                ).split(","),
                os.getenv("MONGODB_URI"),
                file_per_run=int(os.getenv("LIMIT")) if os.getenv("LIMIT") else None,
                num_of_occasions=(
                    int(os.getenv("NUM_OF_OCCASIONS"))
                    if os.getenv("NUM_OF_OCCASIONS")
                    else None
                ),
                upload_to_long_term_db=True,  # assume running after the publish
            )
        )
    )

    # Wait for every task to complete
    await asyncio.gather(*tasks)


if __name__ == "__main__":
    asyncio.run(run_validations())
