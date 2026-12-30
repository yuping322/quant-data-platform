"""Regression tests for mixed factor identities, snapshot pins and local sessions."""

from datetime import date, datetime

import numpy as np
import pandas as pd
import pytest
from kernel_fixtures import adj_factor_frame, daily_frame, publish_daily, service_with

from qdata.api import DataClient, DataQuery, ResultStatus, open_client
from qdata.api.coverage import _as_day, missing_instruments
from qdata.transforms import apply_adjustment


def test_etf_inline_factor_is_snapshot_wide_even_for_narrow_projection(tmp_path):
    first, last = "2025-01-02", "2025-01-03"
    service = service_with(
        tmp_path,
        {
            "etf_hist::fixture.etf": {
                day: pd.DataFrame(
                    {"etf_code": ["510300.SH"], "date": [day], "close": [10.0], "adj_factor": [value]}
                )
                for day, value in [(first, 1.0), (last, 2.0)]
            }
        },
    )
    assert service.run(service.plan(["etf_hist"], start=first, end=last)).snapshot_id
    client = open_client(tmp_path)
    for mode, day, price in [("qfq", first, 5.0), ("hfq", last, 20.0)]:
        result = client.query(DataQuery("etf_hist", start=day, end=day, columns=("close",), adjustment=mode))
        assert result.require_complete().data.close.tolist() == [price]


def test_etf_factor_key_matching_and_missing_pre_history():
    prices = pd.DataFrame(
        {"etf_code": ["A", "B", "A"], "date": [20250102, 20250102, 20250101], "close": 10.0}
    )
    factors = pd.DataFrame({"symbol": ["A", "A"], "date": [20250102, 20250103], "adj_factor": [1.0, 2.0]})
    result, anchor = apply_adjustment(prices, factors, "qfq")
    assert anchor == "2025-01-03"
    assert result.close.iloc[0] == 5.0 and result.close.iloc[1:].isna().all()
    assert result.columns.tolist() == prices.columns.tolist()


def test_uncovered_instrument_is_named_and_partial(tmp_path):
    day = "2025-01-02"
    service = service_with(
        tmp_path,
        {
            "stock_daily::fixture.daily": {day: daily_frame(day)},
            "adj_factor::fixture.factor": {day: adj_factor_frame(day, symbols=["000001"])},
        },
    )
    assert service.run(service.plan(["stock_daily", "adj_factor"], start=day, end=day)).snapshot_id
    result = open_client(tmp_path).query(
        DataQuery("stock_daily", adjustment="qfq", columns=("symbol", "close"))
    )
    assert result.status == ResultStatus.PARTIAL
    assert result.warnings[0].details["instruments"] == ("600000",)
    assert pd.isna(result.data.set_index("symbol").at["600000", "close"])


def test_local_date_end_and_explicit_timestamp():
    assert _as_day(np.int64(20250102)) == "2025-01-02"
    DataQuery("stock_daily", start="2025-01-02T02:00:00Z", end="2025-01-02")
    DataQuery("stock_daily", start="2025-01-02 09:00:00", end="2025-01-02T01:01:00Z")
    with pytest.raises(ValueError):
        DataQuery("stock_daily", start="2025-01-02T01:01:00Z", end="2025-01-02 09:00:00")
    values = pd.DataFrame(
        {"ts": pd.to_datetime(["2025-01-02 15:59:59.999999999", "2025-01-02 16:00:00.000000000"], utc=True)}
    )
    for end in ("2025-01-02", date(2025, 1, 2), np.int64(20250102)):
        assert len(DataClient._filter_business_time(values, "ts", None, end)) == 1
    assert DataClient._filter_business_time(values, "ts", None, datetime(2025, 1, 2)).empty


def test_snapshot_pin_and_instrument_alias(tmp_path, monkeypatch):
    first = publish_daily(tmp_path, days=["2025-01-02"], with_calendar=False).snapshot_id
    last = publish_daily(tmp_path, days=["2025-01-03"], with_calendar=False).snapshot_id
    assert first and last and first != last
    monkeypatch.setenv("QDATA_SNAPSHOT_ID", first)
    assert open_client(tmp_path).resolved_snapshot_id == first
    assert open_client(tmp_path, snapshot=last).resolved_snapshot_id == last
    monkeypatch.setenv("QDATA_SNAPSHOT_ID", "../bad")
    with pytest.raises(ValueError):
        open_client(tmp_path)
    assert missing_instruments(
        pd.DataFrame({"instrument_id": ["A"]}), ("a1", "b2"), ("instrument_id",), {"a1": "A", "b2": "B"}
    ) == ("b2",)
