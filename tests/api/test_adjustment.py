"""qfq/hfq adjustment."""
from __future__ import annotations

import pandas as pd

from kernel_fixtures import TRADING_DAYS, adj_factor_frame, daily_frame, service_with

from qdata.api import DataQuery, ResultStatus, open_client
from qdata.transforms import apply_adjustment

FACTORS = {"2025-01-02": 1.0, "2025-01-03": 2.0}


def _publish(tmp_path, with_factors: bool = True):
    frames = {"stock_daily::fixture.daily": {d: daily_frame(d, close=10.0) for d in FACTORS}}
    if with_factors:
        frames["adj_factor::fixture.adj"] = {
            d: adj_factor_frame(d, factor=f) for d, f in FACTORS.items()
        }
    service = service_with(tmp_path, frames)
    datasets = ["stock_daily"] + (["adj_factor"] if with_factors else [])
    service.run(service.plan(datasets, start="2025-01-02", end="2025-01-03", mode="full"))


def test_qfq_anchors_on_the_snapshot_not_the_query_window(tmp_path):
    _publish(tmp_path)
    client = open_client(tmp_path)
    wide = client.query(
        DataQuery("stock_daily", start="2025-01-02", end="2025-01-03",
                  columns=("symbol", "date", "close"), adjustment="qfq")
    )
    narrow = client.query(
        DataQuery("stock_daily", start="2025-01-02", end="2025-01-02",
                  columns=("symbol", "date", "close"), adjustment="qfq")
    )
    first_wide = wide.data.loc[wide.data["date"].astype(str) == "2025-01-02", "close"].tolist()
    first_narrow = narrow.data["close"].tolist()
    # Narrowing the window must not change what a given day is worth.
    assert first_wide == first_narrow
    assert wide.provenance.algorithm_version.endswith("anchor=2025-01-03")


def test_qfq_scales_by_the_factor_ratio(tmp_path):
    _publish(tmp_path)
    result = open_client(tmp_path).query(
        DataQuery("stock_daily", instruments=("000001",), columns=("symbol", "date", "close"),
                  adjustment="qfq")
    )
    by_day = dict(zip(result.data["date"].astype(str), result.data["close"]))
    # factor 1.0 anchored on 2.0 halves the earlier day; the anchor day is unchanged.
    assert by_day["2025-01-02"] == 5.0
    assert by_day["2025-01-03"] == 10.0


def test_missing_factor_dataset_downgrades_instead_of_lying(tmp_path):
    _publish(tmp_path, with_factors=False)
    result = open_client(tmp_path).query(
        DataQuery("stock_daily", columns=("symbol", "close"), adjustment="qfq")
    )
    assert result.status is ResultStatus.PARTIAL
    assert "ADJ_FACTOR_MISSING" in {w.code for w in result.warnings}
    assert result.provenance.algorithm_version is None


def test_unsupported_adjustment_is_refused(tmp_path):
    import pytest

    from qdata.api import InvalidQueryError

    _publish(tmp_path)
    with pytest.raises(InvalidQueryError):
        open_client(tmp_path).query(DataQuery("stock_valuation", adjustment="qfq"))


def test_adjustment_is_a_pure_function_of_prices_and_factors():
    prices = pd.DataFrame({
        "symbol": ["A", "A"], "date": ["2025-01-02", "2025-01-03"], "close": [10.0, 10.0],
    })
    factors = pd.DataFrame({
        "symbol": ["A", "A"], "date": ["2025-01-02", "2025-01-03"], "adj_factor": [1.0, 2.0],
    })
    first, anchor = apply_adjustment(prices, factors, "qfq")
    second, anchor2 = apply_adjustment(prices, factors, "qfq")
    pd.testing.assert_frame_equal(first, second)
    assert anchor == anchor2 == "2025-01-03"


def test_hfq_is_strictly_causal_and_unaffected_by_future_splits(tmp_path):
    _publish(tmp_path)
    result = open_client(tmp_path).query(
        DataQuery(
            "stock_daily",
            instruments=("000001",),
            start="2025-01-02",
            end="2025-01-02",
            columns=("symbol", "date", "close"),
            adjustment="hfq",
        )
    )
    assert result.status is ResultStatus.COMPLETE
    assert result.data["close"].tolist() == [10.0]
    assert result.provenance.algorithm_version.endswith("anchor=2025-01-02")
    assert "QFQ_SNAPSHOT_ANCHOR_AHEAD_OF_END" not in {w.code for w in result.warnings}


def test_qfq_without_knowledge_time_warns_when_snapshot_anchor_ahead_of_end(tmp_path):
    _publish(tmp_path)
    result = open_client(tmp_path).query(
        DataQuery(
            "stock_daily",
            instruments=("000001",),
            start="2025-01-02",
            end="2025-01-02",
            columns=("symbol", "date", "close"),
            adjustment="qfq",
        )
    )
    assert result.status is ResultStatus.COMPLETE
    assert result.data["close"].tolist() == [5.0]
    assert result.provenance.algorithm_version.endswith("anchor=2025-01-03")
    assert "QFQ_SNAPSHOT_ANCHOR_AHEAD_OF_END" in {w.code for w in result.warnings}


def test_qfq_tz_aware_query_end_does_not_raise_type_error(tmp_path):
    _publish(tmp_path)
    result = open_client(tmp_path).query(
        DataQuery(
            "stock_daily",
            instruments=("000001",),
            start="2025-01-02",
            end=pd.Timestamp("2025-01-02", tz="Asia/Shanghai"),
            columns=("symbol", "date", "close"),
            adjustment="qfq",
        )
    )
    assert result.status is ResultStatus.COMPLETE
    assert "QFQ_SNAPSHOT_ANCHOR_AHEAD_OF_END" in {w.code for w in result.warnings}
