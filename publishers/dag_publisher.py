"""
Interface for executing DAG-like operations for supermarket data publishing.
This module provides a class that supports running a sequence of operations.
"""

import os
from utils import Logger, HeartbeatManager
from utils.dag_state import DagState

from publishers.base_publisher import BaseSupermarketDataPublisher

# Operations that upload to Kaggle. When one fails, a later
# clean_all_source_data in the same DAG is skipped: that data is what the next
# try uploads (#211).
PUBLISH_OPERATIONS = frozenset({"publishing", "upload_compose", "upload_no_compose"})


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
        # Which operation of which DAG the loop was in, across restarts (#211).
        self.dag_state = DagState(self.app_folder)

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

        If this DAG was cut (a stop or a crash) it starts at the operation
        that was cut; that operation resumes from its own progress (#211).

        Args:
            operations: Comma-separated string of operations to execute

        Returns:
            list: The operations that raised, in order. A failed operation does
            not stop the DAG; the remaining operations still run (#122).
        """
        Logger.info("Starting executing DAG = %s", operations)
        self._check_tz()
        failed = []

        operations_left = self.dag_state.operations_left(operations)
        if len(operations_left) < len(operations.split(",")):
            Logger.info(
                "DAG %s was cut; resuming at the operation=%s",
                operations,
                operations_left[0],
            )

        for operation in operations_left:
            Logger.info(f"DAG is {operations} starting the operation=%s", operation)

            # Never clean the source data after a failed publish (#211).
            if operation == "clean_all_source_data" and PUBLISH_OPERATIONS & set(
                failed
            ):
                Logger.error(
                    "Skipping clean_all_source_data: the publish failed, so the "
                    "data is kept for the next try"
                )
                self.dag_state.operation_ended(operations, operation)
                continue

            # Mark operation as started in heartbeat
            self.heartbeat.start_operation(operation)

            try:
                # Execute the operation
                self._execute_single_operation(operation)

                # Mark operation as completed successfully
                self.heartbeat.complete_operation(operation, success=True)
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
                failed.append(operation)

            # Record that the operation ended, so a restart goes on after it.
            self.dag_state.operation_ended(operations, operation)

        if failed:
            Logger.error(
                "DAG %s finished with failed operations: %s",
                operations,
                ",".join(failed),
            )
        return failed
