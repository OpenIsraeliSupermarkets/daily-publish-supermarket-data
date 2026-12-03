"""What the fetcher hands to Grafana (#213): operation results and run tags."""

import logging
from unittest.mock import Mock, patch

import pytest

from publishers.dag_simulator import SupermarketDataPublisher
from utils import logging_config


@pytest.fixture
def publisher(tmp_path):
    instance = SupermarketDataPublisher(
        long_term_db_target=Mock(),
        short_term_db_target=Mock(),
        app_folder=str(tmp_path),
    )
    with patch.object(SupermarketDataPublisher, "_check_tz", lambda self: None):
        yield instance


def test_operation_results_reach_the_metrics_file(publisher, tmp_path):
    publisher._execute_single_operation = lambda operation: None
    publisher._execute_operations("scraping")
    text = (tmp_path / "metrics" / "fetcher.prom").read_text(encoding="utf-8")
    assert 'last_success_timestamp_seconds{operation="scraping"}' in text


def _tag_of_next_line():
    record = logging.LogRecord("x", logging.INFO, __file__, 1, "msg", None, None)
    logging_config._RunTagFilter().filter(record)
    return record.run_tag


def test_each_dag_run_tags_its_log_lines(publisher):
    seen = []
    publisher._execute_single_operation = lambda operation: seen.append(
        _tag_of_next_line()
    )
    publisher._execute_operations("scraping,converting")

    assert seen[0] == seen[1]
    assert seen[0].startswith("[run=") and seen[0].endswith(
        " ops=scraping,converting] "
    )
