"""
Module for simulating DAG-based execution of supermarket data publishing tasks.
Provides scheduling and execution of tasks at specified times.
"""

from utils import Logger
from utils.alerts import OperationStateAlerts
import json
import os
import signal
import subprocess
import time
import datetime
import schedule
from remotes import KaggleUploader, MongoDbUploader
from publishers.dag_publisher import SupermarketDataPublisherInterface


class SupermarketDataPublisher(SupermarketDataPublisherInterface):
    """
    Publisher that simulates DAG execution by scheduling tasks at specified intervals.

    Extends SupermarketDataPublisherInterface to provide functionality for scheduling
    and tracking execution of tasks.
    """

    def __init__(
        self,
        long_term_db_target=KaggleUploader,
        short_term_db_target=MongoDbUploader,
        number_of_scraping_processes=4,
        number_of_parseing_processs=None,
        app_folder="app_data",
        data_folder="dumps",
        outputs_folder="outputs",
        status_folder="status",
        enabled_scrapers=None,
        enabled_file_types=None,
        limit=None,
        when_date=None,
        re_download_unparsed=False,
        file_name_regex=None,
        iteration_command=None,
        alert_on_state_change=False,
    ):
        """
        iteration_command: when set (persist mode, #212), `run` starts this
            command once per iteration, with OPERATION set to that iteration's
            operations, instead of running them in this process. Each
            iteration then starts with a fresh process, and its memory is
            freed when it ends.
        alert_on_state_change: after each iteration of `run`, send a Discord
            alert when an operation starts failing or recovers (#212).
        """
        super().__init__(
            number_of_scraping_processes=number_of_scraping_processes,
            number_of_parseing_processs=number_of_parseing_processs,
            long_term_db_target=long_term_db_target,
            short_term_db_target=short_term_db_target,
            app_folder=app_folder,
            data_folder=data_folder,
            outputs_folder=outputs_folder,
            status_folder=status_folder,
            enabled_scrapers=enabled_scrapers,
            enabled_file_types=enabled_file_types,
            limit=limit,
            when_date=when_date,
            re_download_unparsed=re_download_unparsed,
            file_name_regex=file_name_regex,
        )
        self.executed_jobs = 0
        self.last_execution_time = None
        self.iteration_command = iteration_command
        self.alerts = (
            OperationStateAlerts(app_folder) if alert_on_state_change else None
        )

    def _now(self):
        return datetime.datetime.now()

    def _execute_operations(self, operations):
        try:
            self.last_execution_time = self._now()
            return super().run(operations)
        finally:
            self.executed_jobs += 1
            Logger.info(f"Done {operations}")

    def _execute_iteration(self, operations):
        """One iteration of `run`: in a fresh process when `iteration_command`
        is set, otherwise in this process. Then alert on state changes.

        Returns the operations that failed.
        """
        if self.iteration_command:
            failed, results = self._execute_in_subprocess(operations)
        else:
            failed = self._execute_operations(operations)
            results = None
            if self.alerts is not None:
                results = {op: None for op in operations.split(",")}
                results.update(self._failed_error_types(failed))
        if self.alerts is not None:
            self.alerts.record(results)
        return failed

    def _failed_error_types(self, failed):
        """Map each failed operation to its exception type, from the heartbeat."""
        operations = (
            self.heartbeat._read_heartbeat().get(  # pylint: disable=protected-access
                "operations", {}
            )
        )
        return {
            op: (operations.get(op, {}).get("error_type") or "Exception")
            for op in failed
        }

    def _execute_in_subprocess(self, operations):
        """Run `operations` in a child process and read the result back.

        The child is main.py in one-shot mode (OPERATION set), the same run
        the GitHub workflows did. It writes each operation's result to the
        shared heartbeat file. A SIGTERM to this process is passed on to the
        child, and this process waits for it to exit, then exits too.

        Returns (failed operations, {operation: None or error type}). When the
        child died before recording an operation (OOM kill, stall exit), that
        operation counts as failed with error type ExitCode<n>. After a
        SIGTERM, nothing is returned: the process is exiting.
        """
        # Step 1: start the child with this iteration's operations, from a
        # fresh heartbeat, so a child that dies at once can't leave the last
        # iteration's results to be read as its own.
        self.last_execution_time = self._now()
        self.heartbeat.reset()
        env = dict(os.environ, OPERATION=operations)
        Logger.info("Starting a child process for %s", operations)
        child = subprocess.Popen(
            self.iteration_command, env=env
        )  # pylint: disable=consider-using-with

        # Step 2: wait for it. On SIGTERM, stop the child and wait for it.
        try:
            exit_code = child.wait()
        except BaseException:
            if child.poll() is None:
                child.send_signal(signal.SIGTERM)
                child.wait()
            raise
        finally:
            self.executed_jobs += 1

        # Step 3: read each operation's result from the heartbeat.
        recorded = (
            self.heartbeat._read_heartbeat().get(  # pylint: disable=protected-access
                "operations", {}
            )
        )
        results = {}
        for operation in operations.split(","):
            entry = recorded.get(operation, {})
            if entry.get("status") == "success":
                results[operation] = None
            elif entry.get("status") == "failed":
                results[operation] = entry.get("error_type") or "Exception"
            else:
                # Never finished: the child was killed while running it, or
                # before it started.
                results[operation] = f"ExitCode{exit_code}"
        failed = [op for op, error in results.items() if error is not None]
        Logger.info(
            "Child process for %s exited with %s; failed: %s",
            operations,
            exit_code,
            ",".join(failed) or "none",
        )
        return failed, results

    def _execute_final_operations(self, final_operations):
        """Run the final operations; record the day when none failed (#211).

        A failed publish leaves the day unrecorded, so the next iteration
        tries again; the publishing step keeps its own progress.
        """
        failed = self._execute_iteration(final_operations)
        if not failed:
            self.dag_state.record_final_day(self.last_execution_time.date())

    def _should_execute_final_operations(self, should_execute_final_operations):
        """Return True if the repeat condition is met"""
        if should_execute_final_operations == "EOD":
            # Once the final operations finished on some day, run them on the
            # first iteration of any later day, even after a restart (#211).
            final_day = self.dag_state.final_day()
            if final_day is not None:
                return final_day < self._now().date()
            # Never finished (a fresh install): wait for the first iteration
            # that crosses midnight, so a deploy at noon doesn't publish half
            # a day.
            return (
                self.last_execution_time
                and self.last_execution_time.date() < self._now().date()
            )
        elif should_execute_final_operations == "ONCE":
            return self.last_execution_time is not None
        elif isinstance(should_execute_final_operations, int):
            return self.executed_jobs >= should_execute_final_operations
        else:
            raise ValueError(
                f"Invalid repeat condition: {should_execute_final_operations}"
            )

    def _should_stop_dag(self, should_stop_dag):
        """Return True if the stop condition is met"""
        if should_stop_dag == "NEVER":
            return False
        elif should_stop_dag == "ONCE":
            return self.last_execution_time is not None
        else:
            raise ValueError(f"Invalid stop condition: {should_stop_dag}")

    def run(
        self,
        operations,
        final_operations=None,
        second_to_wait_between_opreation=60,
        second_to_wait_after_final_operations=0,
        should_execute_final_operations="EOD",
        should_stop_dag="NEVER",
    ):
        """
        Run the scheduled operations and then the final operations.

        Args:
            operations: Operations to run on schedule
            final_operations: Operations to run after scheduled operations complete
            now: Whether to run the iterative operations immediately
            use_wait_time: Whether to use wait time between executions (True) or time-based scheduling (False)

        Note:
            This method overrides the parent class run method with different parameters.
        """
        Logger.info(
            f"Executing operations with second_to_wait_between_opreation={second_to_wait_between_opreation}s wait time between operations and second_to_wait_after_final_operations={second_to_wait_after_final_operations}s wait time after final operations"
        )

        # A stop cut the final operations (the publish): finish them first.
        # A cut of the other operations resumes on the loop's first run.
        if final_operations and self.dag_state.cut_dag() == final_operations:
            Logger.info("The final operations were cut; finishing them first")
            self._execute_final_operations(final_operations)

        while not self._should_stop_dag(should_stop_dag):
            # execute operations until final operations are executed
            while True:

                # execute operations
                Logger.info(f"Executing operations")
                self._execute_iteration(operations)

                # check if final operations should be executed
                if self._should_execute_final_operations(
                    should_execute_final_operations
                ):
                    break

                # if not, wait for next run
                Logger.info(
                    f"Waiting {second_to_wait_between_opreation} seconds before next run"
                )
                time.sleep(second_to_wait_between_opreation)

            Logger.info(f"Executing final operations")
            if final_operations:
                self._execute_final_operations(final_operations)
                Logger.info(
                    f"Waiting {second_to_wait_after_final_operations} seconds after final operations"
                )
                time.sleep(second_to_wait_after_final_operations)
