"""
Module for simulating DAG-based execution of supermarket data publishing tasks.
Provides scheduling and execution of tasks at specified times.
"""

from utils import Logger
import time
import datetime
import pytz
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
    ):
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

    def _now(self):
        return datetime.datetime.now()

    def _execute_operations(self, operations):
        try:
            self.last_execution_time = self._now()
            return super().run(operations)
        finally:
            self.executed_jobs += 1
            Logger.info(f"Done {operations}")

    def _catch_up_day(self):
        """The unpublished day still owed its catch-up scrape, or None.

        That is the stamped day (final_day) once the clock has moved past it,
        until one scrape of it has finished. A day given by hand (WHEN) has no
        catch-up.
        """
        if self.when_date:
            return None
        final_day = self.dag_state.final_day()
        cycle_day = (self.last_execution_time or self._now()).date()
        if final_day is None or final_day >= cycle_day:
            return None
        if self.dag_state.caught_up_day() == final_day:
            return None
        return final_day

    def _scrape_day(self):
        """The day the scraper asks for: the clock's, with one exception.

        Normally the usual rule (#246): the day one hour back, or a day given
        by hand. The exception: the first cycle after midnight, while the
        stamped day is unpublished and has not had its catch-up scrape, asks
        for that day, so its last files are in before the publish. After that
        scrape finishes, scraping follows the clock even if the publish fails
        and is retried.
        """
        day = self._catch_up_day()
        if day is None:
            return super()._scrape_day()
        Logger.info("Catch-up scrape of %s before its publish", day)
        return pytz.timezone("Asia/Jerusalem").localize(
            datetime.datetime.combine(day, datetime.time(12))
        )

    def _execute_scraping(self, *args, **kwargs):
        """Scrape; record the catch-up once its scrape has finished."""
        day = self._catch_up_day()
        result = super()._execute_scraping(*args, **kwargs)
        if day is not None:
            self.dag_state.record_caught_up_day(day)
        return result

    def _execute_final_operations(self, final_operations):
        """Run the final operations; record the day when none failed (#211).

        A failed publish leaves the day unrecorded, so the next iteration
        tries again; the publishing step keeps its own progress.
        """
        failed = self._execute_operations(final_operations)
        if not failed:
            self.dag_state.record_final_day(self.last_execution_time.date())

    def _should_execute_final_operations(self, should_execute_final_operations):
        """Return True if the repeat condition is met"""
        if should_execute_final_operations == "EOD":
            # Publish after the first cycle that STARTED on a day later than
            # the stamp, even after a restart (#211). A fresh install stamps
            # the day of its first cycle, so a deploy at noon waits for
            # midnight instead of publishing half a day. A publish that
            # finishes replaces the stamp; a failed one leaves it, so the next
            # cycle tries again.
            #
            # The cycle's start, not the clock: a cycle that runs across
            # midnight scraped before midnight and may have missed the day's
            # last files, and a publish after it would stamp the old day and
            # publish again on the next cycle. The next cycle starts after
            # midnight and still scrapes the old day (one hour back, #246).
            cycle_day = (self.last_execution_time or self._now()).date()
            final_day = self.dag_state.final_day()
            if final_day is None:
                final_day = cycle_day
                self.dag_state.record_final_day(final_day)
            return final_day < cycle_day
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
                self._execute_operations(operations)

                # check if final operations should be executed
                if self._should_execute_final_operations(
                    should_execute_final_operations
                ):
                    break

                # if not, wait for next run. The mark tells a deploy that no
                # operation runs now, so it can stop the fetcher cleanly.
                Logger.info(
                    f"Waiting {second_to_wait_between_opreation} seconds before next run"
                )
                self.heartbeat.start_waiting(second_to_wait_between_opreation)
                time.sleep(second_to_wait_between_opreation)

            Logger.info(f"Executing final operations")
            if final_operations:
                self._execute_final_operations(final_operations)
                Logger.info(
                    f"Waiting {second_to_wait_after_final_operations} seconds after final operations"
                )
                time.sleep(second_to_wait_after_final_operations)
