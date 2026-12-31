from datetime import date
from types import SimpleNamespace

import pandas as pd
import pytest

from scripts.fulla_cross_market import backfill_external
from scripts.fulla_share_history import dated_shares


def test_parallel_fund_pages_are_ordered_and_rechecked(tmp_path):
    calls = []

    def pages(api, *, trade_date, limit, max_pages):
        assert api == "fund_share" and limit == 1000 and max_pages == 12
        calls.append(trade_date)
        return pd.DataFrame({"trade_date": [trade_date], "ts_code": ["510300.SH"], "fd_share": 100.0})

    client = SimpleNamespace(pages=pages, parallel_pages=True, call=lambda *a: pytest.fail(str(a)))
    days = ["20251222", "20251223", "20251224"]
    assert dated_shares(client, days).trade_date.tolist() == days
    assert sorted(calls) == days
    (tmp_path / "meta").mkdir()
    pd.DataFrame({"date": pd.to_datetime(days), "is_trading_day": True}).to_parquet(
        tmp_path / "meta/trading_calendar.parquet"
    )
    (result,) = backfill_external(
        tmp_path, client, date(2025, 12, 22), date(2025, 12, 24), date(2026, 1, 2), ["etf_share_flow"]
    )
    assert result["added_rows"] == result["observation_only"] == 3
    assert result["observed_sessions"] == 3 and result["missing_days"] == []


@pytest.mark.parametrize(
    "dates,codes",
    [
        (["20251223"], ["F"]),
        ([None], ["F"]),
        (["20251222"] * 2, ["F", "F "]),
        (["20251222"], [" "]),
    ],
)
def test_dated_share_reads_reject_unverifiable_pages(dates, codes):
    frame = pd.DataFrame({"trade_date": dates, "ts_code": codes, "fd_share": 100})
    with pytest.raises(ValueError):
        dated_shares(SimpleNamespace(pages=lambda *a, **kw: frame), ["20251222"])
