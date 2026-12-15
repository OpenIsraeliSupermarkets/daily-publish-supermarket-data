"""Each step keeps its own progress; the loop remembers only where it was (#211).

A stop is simulated with ``Killed``, a SystemExit the DAG does not catch, as
SIGTERM becomes SystemExit in the fetcher (utils/signals.py).
"""

import datetime
from unittest.mock import Mock, patch

import pytest

from publishers.dag_simulator import SupermarketDataPublisher
from utils.dag_state import DagStateFile
from utils.publish_state import CLEANED, UPLOADED, PublishStateFile

TODAY = datetime.datetime(2026, 12, 6, 10, 0)
YESTERDAY = TODAY - datetime.timedelta(days=1)


class Killed(SystemExit):
    """Stands in for SIGTERM / SIGKILL."""


@pytest.fixture
def publisher(tmp_path):
    """A publisher with its own app folder, tz check skipped."""
    instance = SupermarketDataPublisher(
        long_term_db_target=Mock(),
        short_term_db_target=Mock(),
        app_folder=str(tmp_path / "app_data"),
    )
    with patch.object(SupermarketDataPublisher, "_check_tz", lambda self: None):
        yield instance


def _stub_operations(publisher, failing=(), killed_on=None):
    """Replace the operations with stubs; returns the list of calls."""
    calls = []

    def execute(operation):
        calls.append(operation)
        if operation == killed_on:
            raise Killed()
        if operation in failing:
            raise RuntimeError(f"{operation} broke")

    publisher._execute_single_operation = execute
    return calls


# -- the loop: resume a cut DAG ----------------------------------------------


def test_cut_dag_resumes_at_the_cut_operation(publisher):
    _stub_operations(publisher, killed_on="converting")
    with pytest.raises(Killed):
        publisher._execute_operations("scraping,converting,api_update")

    calls = _stub_operations(publisher)
    publisher._execute_operations("scraping,converting,api_update")

    assert calls == ["converting", "api_update"]


def test_finished_dag_runs_in_full_next_time(publisher):
    _stub_operations(publisher)
    publisher._execute_operations("scraping,converting")

    calls = _stub_operations(publisher)
    publisher._execute_operations("scraping,converting")

    assert calls == ["scraping", "converting"]


def test_failed_operation_counts_as_ended(publisher):
    _stub_operations(publisher, failing={"scraping"}, killed_on="converting")
    with pytest.raises(Killed):
        publisher._execute_operations("scraping,converting")

    calls = _stub_operations(publisher)
    publisher._execute_operations("scraping,converting")

    assert calls == ["converting"]


def test_a_different_dag_is_not_resumed(publisher):
    _stub_operations(publisher, killed_on="converting")
    with pytest.raises(Killed):
        publisher._execute_operations("scraping,converting")

    calls = _stub_operations(publisher)
    publisher._execute_operations("scraping,converting,api_update")

    assert calls == ["scraping", "converting", "api_update"]


def test_cut_final_operations_run_first_on_start(publisher):
    _stub_operations(publisher, killed_on="clean_all_source_data")
    with pytest.raises(Killed):
        publisher._execute_operations("publishing,clean_all_source_data")

    calls = _stub_operations(publisher)
    publisher._now = lambda: TODAY
    # The loop's first wait ends the test.
    with patch("publishers.dag_simulator.time.sleep", side_effect=Killed()):
        with pytest.raises(Killed):
            publisher.run(
                operations="scraping,converting",
                final_operations="publishing,clean_all_source_data",
                should_execute_final_operations="EOD",
                should_stop_dag="NEVER",
            )

    assert calls == ["clean_all_source_data", "scraping", "converting"]


# -- the loop: the day of the last publish -------------------------------------


def _set_now(publisher, when):
    publisher._now = lambda: when


def test_restart_after_midnight_publishes(publisher):
    DagStateFile(publisher.app_folder).record_final_day(YESTERDAY.date())
    _set_now(publisher, TODAY)

    assert publisher._should_execute_final_operations("EOD")


def test_published_today_does_not_publish_again(publisher):
    DagStateFile(publisher.app_folder).record_final_day(TODAY.date())
    _set_now(publisher, TODAY)

    assert not publisher._should_execute_final_operations("EOD")


def test_fresh_install_waits_for_midnight(publisher):
    _set_now(publisher, TODAY)
    publisher.last_execution_time = TODAY

    assert not publisher._should_execute_final_operations("EOD")


def test_fresh_install_stamps_the_first_cycle_day(publisher):
    _set_now(publisher, TODAY)
    publisher.last_execution_time = TODAY
    publisher._should_execute_final_operations("EOD")

    assert DagStateFile(publisher.app_folder).final_day() == TODAY.date()


def test_fresh_install_publishes_on_the_first_cycle_of_the_next_day(publisher):
    # Last cycle of the first day ends before midnight: no publish
    _set_now(publisher, TODAY.replace(hour=23, minute=46))
    publisher.last_execution_time = TODAY.replace(hour=23, minute=20)
    assert not publisher._should_execute_final_operations("EOD")

    # The next cycle runs wholly after midnight: publish (it used to wait
    # for a cycle that ran across midnight)
    tomorrow = TODAY + datetime.timedelta(days=1)
    _set_now(publisher, tomorrow.replace(hour=0, minute=32))
    publisher.last_execution_time = tomorrow.replace(hour=0, minute=16)
    assert publisher._should_execute_final_operations("EOD")


def test_fresh_install_keeps_its_stamp_across_a_restart(publisher):
    _set_now(publisher, TODAY)
    publisher.last_execution_time = TODAY
    assert not publisher._should_execute_final_operations("EOD")

    # A restart after midnight: a new publisher on the same app folder
    restarted = SupermarketDataPublisher(
        long_term_db_target=Mock(),
        short_term_db_target=Mock(),
        app_folder=publisher.app_folder,
    )
    tomorrow = TODAY + datetime.timedelta(days=1)
    _set_now(restarted, tomorrow.replace(hour=0, minute=40))
    restarted.last_execution_time = tomorrow.replace(hour=0, minute=10)
    assert restarted._should_execute_final_operations("EOD")


def test_failed_final_operations_leave_the_day_unrecorded(publisher):
    DagStateFile(publisher.app_folder).record_final_day(YESTERDAY.date())
    _stub_operations(publisher, failing={"publishing"})
    _set_now(publisher, TODAY)

    publisher._execute_final_operations("publishing,clean_all_source_data")

    assert DagStateFile(publisher.app_folder).final_day() == YESTERDAY.date()
    assert publisher._should_execute_final_operations("EOD")


def test_finished_final_operations_record_the_day(publisher):
    _stub_operations(publisher)
    _set_now(publisher, TODAY)

    publisher._execute_final_operations("publishing,clean_all_source_data")

    assert DagStateFile(publisher.app_folder).final_day() == TODAY.date()


def test_clean_is_skipped_after_a_failed_publish(publisher):
    calls = _stub_operations(publisher, failing={"publishing"})

    failed = publisher._execute_operations("publishing,clean_all_source_data")

    assert failed == ["publishing"]
    assert calls == ["publishing"]


# -- the publishing step: its own progress -------------------------------------


@pytest.fixture
def publish(publisher):
    """The real publishing step, with the upload and the clean stubbed."""
    publisher._upload_to_kaggle = Mock()
    publisher._clean_all_source_data = Mock()
    return publisher


def test_publish_uploads_then_cleans(publish):
    publish._upload_and_clean()

    publish._upload_to_kaggle.assert_called_once()
    publish._clean_all_source_data.assert_called_once()
    assert PublishStateFile(publish.app_folder).status() == CLEANED


def test_failed_upload_keeps_the_source_data(publish):
    publish._upload_to_kaggle.side_effect = ValueError("kaggle is down")

    with pytest.raises(ValueError):
        publish._upload_and_clean()

    publish._clean_all_source_data.assert_not_called()
    assert PublishStateFile(publish.app_folder).status() is None


def test_publish_cut_before_clean_only_cleans_next_time(publish):
    publish._clean_all_source_data.side_effect = Killed()
    with pytest.raises(Killed):
        publish._upload_and_clean()
    assert PublishStateFile(publish.app_folder).status() == UPLOADED

    publish._upload_to_kaggle.reset_mock()
    publish._clean_all_source_data.side_effect = None
    publish._upload_and_clean()

    publish._upload_to_kaggle.assert_not_called()
    assert PublishStateFile(publish.app_folder).status() == CLEANED


def test_publish_cut_during_upload_uploads_again(publish):
    publish._upload_to_kaggle.side_effect = Killed()
    with pytest.raises(Killed):
        publish._upload_and_clean()

    publish._upload_to_kaggle.side_effect = None
    publish._upload_and_clean()

    assert publish._upload_to_kaggle.call_count == 2
    assert PublishStateFile(publish.app_folder).status() == CLEANED


def test_next_days_publish_uploads_again(publish):
    publish._upload_and_clean()
    publish._upload_and_clean()

    assert publish._upload_to_kaggle.call_count == 2


def test_a_cycle_across_midnight_waits_for_the_next_cycle(publisher):
    DagStateFile(publisher.app_folder).record_final_day(TODAY.date())
    tomorrow = TODAY + datetime.timedelta(days=1)

    # Started 23:50, ended 00:15: it scraped before midnight, so no publish
    _set_now(publisher, tomorrow.replace(hour=0, minute=15))
    publisher.last_execution_time = TODAY.replace(hour=23, minute=50)
    assert not publisher._should_execute_final_operations("EOD")

    # The next cycle starts after midnight: publish
    _set_now(publisher, tomorrow.replace(hour=1, minute=10))
    publisher.last_execution_time = tomorrow.replace(hour=0, minute=45)
    assert publisher._should_execute_final_operations("EOD")


def test_one_publish_per_day(publisher):
    tomorrow = TODAY + datetime.timedelta(days=1)
    _set_now(publisher, tomorrow.replace(hour=1, minute=10))
    publisher.last_execution_time = tomorrow.replace(hour=0, minute=45)
    DagStateFile(publisher.app_folder).record_final_day(tomorrow.date())

    # The day's publish is done: the next cycle does not publish again
    _set_now(publisher, tomorrow.replace(hour=2, minute=5))
    publisher.last_execution_time = tomorrow.replace(hour=1, minute=40)
    assert not publisher._should_execute_final_operations("EOD")


# -- the scrape day: the stamped day while its publish waits -------------------


USUAL = datetime.datetime(2026, 12, 6, 9, 0)


def _usual_scrape_day():
    return patch(
        "publishers.dag_publisher.SupermarketDataPublisherInterface._scrape_day",
        return_value=USUAL,
    )


def test_first_cycle_after_midnight_catches_up_the_stamped_day(publisher):
    # Started at 01:30: one hour back is already today, but yesterday is
    # unpublished and not caught up, so the scraper asks for yesterday
    DagStateFile(publisher.app_folder).record_final_day(YESTERDAY.date())
    publisher.last_execution_time = TODAY.replace(hour=1, minute=30)

    assert publisher._scrape_day().date() == YESTERDAY.date()


def test_catch_up_scrape_happens_once_then_follows_the_clock(publisher):
    # The catch-up scrape finished, the publish failed: the next cycles
    # scrape today while the publish of yesterday is retried
    state = DagStateFile(publisher.app_folder)
    state.record_final_day(YESTERDAY.date())
    publisher.last_execution_time = TODAY.replace(hour=1, minute=30)

    with patch(
        "publishers.dag_publisher.SupermarketDataPublisherInterface._execute_scraping"
    ):
        publisher._execute_scraping()

    assert state.caught_up_day() == YESTERDAY.date()
    assert state.final_day() == YESTERDAY.date()
    publisher.last_execution_time = TODAY.replace(hour=2, minute=30)
    with _usual_scrape_day():
        assert publisher._scrape_day() == USUAL


def test_a_failed_catch_up_scrape_is_tried_again(publisher):
    state = DagStateFile(publisher.app_folder)
    state.record_final_day(YESTERDAY.date())
    publisher.last_execution_time = TODAY.replace(hour=1, minute=30)

    with patch(
        "publishers.dag_publisher.SupermarketDataPublisherInterface._execute_scraping",
        side_effect=RuntimeError("scrape failed"),
    ):
        with pytest.raises(RuntimeError):
            publisher._execute_scraping()

    assert state.caught_up_day() is None
    assert publisher._scrape_day().date() == YESTERDAY.date()


def test_the_next_unpublished_day_gets_its_own_catch_up(publisher):
    # Yesterday was caught up and published today; tomorrow, today is owed
    # its own catch-up
    state = DagStateFile(publisher.app_folder)
    state.record_caught_up_day(YESTERDAY.date())
    state.record_final_day(TODAY.date())
    publisher.last_execution_time = TODAY + datetime.timedelta(days=1)

    assert publisher._scrape_day().date() == TODAY.date()


def test_published_day_scrapes_as_before(publisher):
    DagStateFile(publisher.app_folder).record_final_day(TODAY.date())
    publisher.last_execution_time = TODAY

    with _usual_scrape_day():
        assert publisher._scrape_day() == USUAL


def test_given_day_wins_over_the_stamp(publisher):
    DagStateFile(publisher.app_folder).record_final_day(YESTERDAY.date())
    publisher.last_execution_time = TODAY
    publisher.when_date = datetime.datetime(2026, 11, 1, 12, 0)

    assert publisher._scrape_day() == publisher.when_date


# -- the wait between cycles is marked, for a deploy that waits for it -------


def test_the_loop_marks_the_wait_between_cycles(publisher):
    import json
    import os
    import time

    _stub_operations(publisher)
    publisher._now = lambda: TODAY
    DagStateFile(publisher.app_folder).record_final_day(TODAY.date())
    seen = []

    def sleep(seconds):
        with open(
            os.path.join(publisher.app_folder, "heartbeat.json"), encoding="utf-8"
        ) as f:
            seen.append(json.load(f))
        raise Killed()

    with patch("publishers.dag_simulator.time.sleep", side_effect=sleep):
        with pytest.raises(Killed):
            publisher.run(
                operations="scraping,converting",
                final_operations="publishing",
                second_to_wait_between_opreation=600,
                should_execute_final_operations="EOD",
                should_stop_dag="NEVER",
            )

    assert seen[0]["current_operation"] is None
    assert seen[0]["waiting_until"] > time.time() + 590
