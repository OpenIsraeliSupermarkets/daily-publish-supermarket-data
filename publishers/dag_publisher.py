"""
Interface for executing DAG-like operations for supermarket data publishing.
This module provides a class that supports running a sequence of operations.
"""

import contextlib
import os
from utils import Logger, HeartbeatManager
from utils.signals import defer_sigterm
from utils.run_metrics import record_operation_result

from publishers.base_publisher import BaseSupermarketDataPublisher


# Operations a SIGTERM must not cut halfway (#211): a Kaggle upload and the
# cleanup after it. The process exits as soon as such an operation ends. Every
# other operation stops at once; they pick up where they left off on restart
# (the scraper and parser skip finished files, the push cache keeps progress).
UNINTERRUPTIBLE_OPERATIONS = frozenset(
    {"publishing", "upload_compose", "upload_no_compose", "clean_all_source_data"}
)


class SupermarketDataPublisherInterface(BaseSupermarketDataPublisher):
    """
    Interface for executing DAG-like operations for supermarket data publishing.

    Extends BaseSupermarketDataPublisher to provide a method for running
    a sequence of operations specified as a comma-separated string.
    """

    def __init__(self, **kwargs):
        super().__init__(**kwargs)
        # Initialize heartbeat manager
        heartbeat_path = os.path.join(self.app_folder, "heartbeat.json")
        self.heartbeat = HeartbeatManager(heartbeat_path)
        self.heartbeat.reset()

    def _execute_single_operation(self, operation):
        """
        Execute a single operation with heartbeat tracking.

        Args:
            operation: Name of the operation to execute
        """
        if operation == "scraping":
            self._execute_scraping()
        elif operation == "converting":
            self._execute_converting()
        elif operation == "download_from_long_term":
            self._download_from_long_term_database()
        elif operation == "clean_dump_files":
            self._clean_all_dump_files()
        elif operation == "publishing":
            self._upload_and_clean()
        elif operation == "api_update":
            self._update_api_database()
        elif operation == "reload_complete_api":
            self._update_api_database(reset_cache=True)
        elif operation == "upload_compose":
            self._upload_and_clean(compose=True)
        elif operation == "upload_no_compose":
            self._upload_and_clean(compose=False)
        elif operation == "clean_all_source_data":
            self._clean_all_source_data()
        else:
            raise ValueError(f"Invalid operation {operation}")

    def run(self, operations):
        """
        Run the specified operations in sequence.

        Args:
            operations: Comma-separated string of operations to execute

        Returns:
            list: The operations that raised, in order. A failed operation does
            not stop the DAG; the remaining operations still run (#122).
        """
        Logger.info("Starting executing DAG = %s", operations)
        self._check_tz()
        failed = []

        for operation in operations.split(","):
            Logger.info(f"DAG is {operations} starting the operation=%s", operation)

            # Mark operation as started in heartbeat
            self.heartbeat.start_operation(operation)

            # Hold a SIGTERM until an upload or its cleanup is done, and its
            # result is in the heartbeat (#211)
            guard = (
                defer_sigterm(operation)
                if operation in UNINTERRUPTIBLE_OPERATIONS
                else contextlib.nullcontext()
            )
            with guard:
                try:
                    # Execute the operation
                    self._execute_single_operation(operation)

                    # Mark operation as completed successfully
                    self.heartbeat.complete_operation(operation, success=True)
                    # For the missed-run alerts in Grafana (#213)
                    record_operation_result(self.app_folder, operation, success=True)
                    Logger.info("Done the operation=%s", operation)

                except Exception as e:
                    # Mark operation as failed
                    self.heartbeat.complete_operation(
                        operation,
                        success=False,
                        error=str(e),
                        error_type=type(e).__name__,
                    )
                    Logger.error(f"Operation {operation} failed: {e}")
                    record_operation_result(self.app_folder, operation, success=False)
                    failed.append(operation)

        if failed:
            Logger.error(
                "DAG %s finished with failed operations: %s",
                operations,
                ",".join(failed),
            )
        return failed
