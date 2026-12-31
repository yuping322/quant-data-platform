from datetime import date
from types import SimpleNamespace

import pandas as pd
import pytest

from scripts import fulla_gaps as gaps

FIRST = date(2026, 12, 24)
LAST = date(2026, 12, 25)


def test_whole_missing_sessions_and_repeat(tmp_path, monkeypatch):
    (tmp_path / "meta").mkdir()
    cal = pd.DataFrame({"date": [FIRST, LAST], "is_trading_day": [True, True]})
    cal.to_parquet(tmp_path / "meta/trading_calendar.parquet")
    folder = tmp_path / "daily/stock_daily"
    folder.mkdir(parents=True)
    pd.DataFrame(
        {"symbol": ["000001.SZ"], "date": [FIRST], "close": [5.0], "volume": [100], "amount": [500.0]}
    ).to_parquet(folder / "base.parquet")
    with pytest.raises(ValueError, match="Missing reference"):
        gaps.check_reference(tmp_path, FIRST, LAST)
    calls = []

    def pages(api, trade_date, **kwargs):
        calls.append(api)
        assert trade_date == "20261225"
        return pd.DataFrame(
            {
                "ts_code": ["000001.SZ"],
                "trade_date": trade_date,
                "high": 5,
                "low": 4,
                "pre_close": 4,
                "close": 5,
                "vol": 1,
                "amount": 0.5,
                "adj_factor": 1,
                "turnover_rate": 5,
            }
        )

    monkeypatch.setitem(gaps.sessions.MIN_ROWS, "stock_daily", 1)
    client = SimpleNamespace(pages=pages)
    for count in (1, 0):
        (result,) = gaps.backfill_primary(tmp_path, client, FIRST, LAST, ["stock_daily"])
        assert result["added_rows"] == count and result["rows_after"] == 2
    assert calls == ["daily", "daily_basic", "adj_factor"]
    assert gaps.check_reference(tmp_path, FIRST, LAST) == 2
    frame = pd.read_parquet(folder / "2026_12_25.parquet")
    assert frame.volume.iloc[0] == 100 and frame.amount.iloc[0] == 500
    pd.concat([cal, cal.assign(is_trading_day=False)]).to_parquet(tmp_path / "meta/trading_calendar.parquet")
    with pytest.raises(ValueError, match="Ambiguous"):
        gaps.calendar(tmp_path, FIRST, LAST)


@pytest.mark.parametrize("complete", [True, False])
def test_only_absent_positive_factors_are_appended(tmp_path, complete):
    (tmp_path / "meta").mkdir()
    pd.DataFrame({"date": [LAST], "is_trading_day": True}).to_parquet(
        tmp_path / "meta/trading_calendar.parquet"
    )
    for name, codes in (("stock_daily", ["A", "B"]), ("adj_factor", ["A", "C"])):
        folder = tmp_path / "daily" / name
        folder.mkdir(parents=True)
        pd.DataFrame({"date": LAST, "symbol": codes, "adj_factor": 1.0}).to_parquet(folder / "base.parquet")
    calls = []

    def pages(api, trade_date, **kwargs):
        calls.append(trade_date)
        return pd.DataFrame(
            {
                "ts_code": ["A", "B", "D"],
                "trade_date": trade_date,
                "adj_factor": [7.0, 2.0 if complete else 0.0, 3.0],
            }
        )

    def run():
        return gaps.backfill_primary(tmp_path, SimpleNamespace(pages=pages), LAST, LAST, ["adj_factor"])[0]

    result = run()
    assert result["missing_symbols_before"] == 1
    expected = {"A": 1.0, "C": 1.0}
    if complete:
        assert result["added_symbols"] == 1 and result["status"] == "ok"
        expected["B"] = 2.0
        assert run()["added_rows"] == 0
    else:
        assert result["status"] == "partial" and result["unresolved_by_day"] == {str(LAST): 1}
    assert calls == ["20261225"]
    assert gaps.read(tmp_path, "adj_factor").set_index("symbol").adj_factor.to_dict() == expected


def test_valuation_gap_preserves_fractional_unit(tmp_path):
    name = "stock_valuation"
    folder = tmp_path / "daily" / name
    folder.mkdir(parents=True)
    legacy = folder / "base.parquet"
    pd.DataFrame({"date": [LAST], "pub_date": [LAST], "symbol": ["A"], "turnover_ratio": [5.0]}).to_parquet(
        legacy
    )

    def fetch(api, day):
        assert api == "daily_basic" and day == str(LAST)
        return pd.DataFrame(
            {
                "ts_code": ["A", "B"],
                "total_mv": 100,
                "circ_mv": 50,
                "total_share": 10,
                "float_share": 5,
                "turnover_rate": [6.0, 5.0],
            }
        )

    assert gaps._patch_members(tmp_path, name, {str(LAST): {"B"}}, fetch) == (1, {})
    (patch,) = folder.glob("extra_*.parquet")
    row = pd.read_parquet(patch)
    assert row.symbol.tolist() == ["B"]
    assert row.turnover_ratio.tolist() == [0.05]
    assert row["_unit_version"].tolist() == [gaps.sessions.UNIT_VERSION]
    assert "_unit_version" not in pd.read_parquet(legacy)


def test_valuation_unit_label_alone_is_not_an_observation(tmp_path):
    frame = pd.DataFrame(
        {"date": [LAST], "pub_date": [LAST], "symbol": ["A"], "_unit_version": [gaps.sessions.UNIT_VERSION]}
    )
    with pytest.raises(ValueError, match="missing observation"):
        gaps.append(tmp_path, "stock_valuation", frame, "tushare")
