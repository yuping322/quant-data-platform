"""Coverage reporting.

The defect these lock down: asking for 2025-01-02..2025-01-10 when only two days
were published returned status COMPLETE with an empty Coverage, so a caller had
no way to tell a full answer from a gap-ridden one.
"""
from __future__ import annotations

import pytest

from kernel_fixtures import TRADING_DAYS, calendar_frame, daily_frame, publish_daily, service_with

from qdata.api import DataQuery, ResultStatus, open_client


def test_gap_against_the_calendar_is_reported_and_downgrades_status(tmp_path):
    # Calendar knows four trading days; only the first two get published.
    cal = service_with(tmp_path, {"trading_calendar::fixture.calendar": {"2025-01-08": calendar_frame()}})
    cal.run(cal.plan(["trading_calendar"], start="2025-01-08", end="2025-01-08", mode="full"))
    daily = service_with(
        tmp_path, {"stock_daily::fixture.daily": {d: daily_frame(d) for d in TRADING_DAYS[:2]}}
    )
    daily.run(daily.plan(["stock_daily"], start=TRADING_DAYS[0], end=TRADING_DAYS[1], mode="full"))

    result = open_client(tmp_path).query(
        DataQuery("stock_daily", start=TRADING_DAYS[0], end=TRADING_DAYS[-1], columns=("symbol", "close"))
    )
    assert result.status is ResultStatus.PARTIAL
    assert result.coverage.method == "calendar"
    assert result.coverage.missing_partitions == ("2025-01-06", "2025-01-07")
    assert result.coverage.expected_partitions == 4
    assert result.coverage.present_partitions == 2


def test_a_fully_covered_range_is_complete(tmp_path):
    publish_daily(tmp_path)
    result = open_client(tmp_path).query(
        DataQuery("stock_daily", start=TRADING_DAYS[0], end=TRADING_DAYS[-1], columns=("symbol", "close"))
    )
    assert result.status is ResultStatus.COMPLETE
    assert result.coverage.method == "calendar"
    assert result.coverage.missing_partitions == ()
    assert result.coverage.returned_rows == len(TRADING_DAYS) * 2


def test_weekends_are_not_counted_as_gaps(tmp_path):
    """2025-01-04 and 01-05 are a weekend; the calendar, not the date range, decides."""
    publish_daily(tmp_path)
    result = open_client(tmp_path).query(
        DataQuery("stock_daily", start="2025-01-02", end="2025-01-07", columns=("symbol",))
    )
    assert result.status is ResultStatus.COMPLETE
    assert result.coverage.missing_partitions == ()


def test_without_a_calendar_the_edges_are_still_provable(tmp_path):
    publish_daily(tmp_path, days=TRADING_DAYS[:2], with_calendar=False)
    result = open_client(tmp_path).query(
        DataQuery("stock_daily", start="2025-01-02", end="2025-01-31", columns=("symbol",))
    )
    assert result.status is ResultStatus.PARTIAL
    assert result.coverage.method == "boundary"
    assert result.coverage.missing_partitions == (">2025-01-03",)


def test_unverifiable_coverage_says_so_instead_of_claiming_completeness(tmp_path):
    publish_daily(tmp_path, days=TRADING_DAYS[:2], with_calendar=False)
    result = open_client(tmp_path).query(
        DataQuery("stock_daily", start=TRADING_DAYS[0], end=TRADING_DAYS[1], columns=("symbol",))
    )
    assert result.coverage.method == "unverified"
    assert "COVERAGE_UNVERIFIED" in {w.code for w in result.warnings}


def test_requested_instrument_with_no_rows_is_a_gap_not_an_empty_answer(tmp_path):
    publish_daily(tmp_path)
    result = open_client(tmp_path).query(
        DataQuery("stock_daily", instruments=("999999",), columns=("symbol", "close"))
    )
    assert result.status is ResultStatus.PARTIAL
    assert result.coverage.missing_instruments == ("999999",)


def test_a_genuinely_empty_range_is_empty_not_partial(tmp_path):
    publish_daily(tmp_path)
    result = open_client(tmp_path).query(
        DataQuery("stock_daily", start="2030-01-01", end="2030-01-02", columns=("symbol",))
    )
    # Nothing is expected in 2030 -- the calendar has no such trading days -- so
    # the empty answer is authoritative rather than a gap.
    assert result.status is ResultStatus.EMPTY
    assert result.coverage.missing_partitions == ()


def test_unpublished_dataset_is_missing_not_empty(tmp_path):
    publish_daily(tmp_path)
    result = open_client(tmp_path).query(DataQuery("money_flow", columns=("symbol",)))
    assert result.status is ResultStatus.MISSING
    assert "DATASET_NOT_PUBLISHED" in {w.code for w in result.warnings}


def test_missing_fields_are_named(tmp_path):
    publish_daily(tmp_path)
    result = open_client(tmp_path).query(
        DataQuery("stock_daily", columns=("symbol", "close", "turnover_rate"))
    )
    # The fixture never supplies turnover_rate; the column is all-null and said so.
    assert "turnover_rate" in result.coverage.missing_fields


def test_require_complete_raises_on_a_partial_result(tmp_path):
    from qdata.api import IncompleteDataError

    publish_daily(tmp_path, days=TRADING_DAYS[:2], with_calendar=False)
    result = open_client(tmp_path).query(
        DataQuery("stock_daily", start="2025-01-02", end="2025-01-31", columns=("symbol",))
    )
    with pytest.raises(IncompleteDataError):
        result.require_complete()
