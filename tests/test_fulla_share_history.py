from datetime import date
from types import SimpleNamespace

import pandas as pd
import pytest

from scripts.fulla_cross_market import backfill_external
from scripts.fulla_share_history import dated_shares


def test_parallel_fund_pages_are_ordered_and_rechecked(tmp_path):
    calls = []

    def pages(api, *, trade_date, limit, max_pages):
        assert api == "fund_share" and limit == 1000 and max_pages == 60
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


def test_batch_finishing_after_midnight_keeps_first_actual_receipt(tmp_path):
    from datetime import datetime

    import duckdb

    from scripts.fulla_coverage import files_for, read
    from scripts.fulla_evidence_audit import inspect_evidence

    (tmp_path / "meta").mkdir()
    day = date(2025, 12, 22)
    pd.DataFrame({"date": [day], "is_trading_day": True}).to_parquet(
        tmp_path / "meta/trading_calendar.parquet"
    )

    def query(api, **params):
        return pd.DataFrame({"trade_date": [params["trade_date"]], "ts_code": ["510300.SH"], "fd_share": 9})

    def ingest(stamp):
        client = SimpleNamespace(call=query, share_clock=lambda: datetime.fromisoformat(stamp))
        return backfill_external(tmp_path, client, day, day, day, ["etf_share_flow"])[0]

    with pytest.raises(ValueError, match="receipt"):
        ingest("2025-12-22T20:00")
    data = ingest("2025-12-22T16:01:00+00:00")
    assert data["observation_day"] == "2025-12-23" and data["added_rows"] == 1
    replay = ingest("2025-12-23T18:12:00+00:00")
    assert replay["status"] == "ok" and replay["added_rows"] == 0
    name = "etf_share_flow"
    shares = read(tmp_path, name)
    assert shares.available_at.item() == date(2025, 12, 24) and shares.ann_date.isna().all()
    assert shares["_share_receipt_time"].item() == "2025-12-23T00:01:00+08:00"
    tables = {name: {}}
    with duckdb.connect() as db:
        inspect_evidence(db, tables, {name: True}, lambda n: files_for(tmp_path, n))
    info = tables[name]["evidence"]
    assert info["evidence_types"]["observed_plus_one_day"] == 1
    assert not info["issues"]


@pytest.mark.parametrize("count", [12000, 12019, 27000])
def test_history_and_routine_require_the_terminal_share_page(tmp_path, count):
    from scripts.fulla_backfill import TushareBackfillClient
    from scripts.fulla_supplement import Refresh

    day = date(2026, 9, 30)
    (tmp_path / "meta").mkdir()
    pd.DataFrame({"date": [day], "is_trading_day": True}).to_parquet(
        tmp_path / "meta/trading_calendar.parquet"
    )
    rows = pd.DataFrame(
        {
            "trade_date": "20260930",
            "ts_code": [f"{i:06}.SH" for i in range(count)],
            "fd_share": 25.5,
        }
    )
    offsets = []

    def call(*, trade_date, limit=2000, offset=0):
        assert trade_date == "20260930"
        offsets.append(offset)
        return rows.iloc[offset : offset + limit]

    client = TushareBackfillClient(pro=SimpleNamespace(fund_share=call), min_interval_sec=0)
    data = dated_shares(client, ["20260930"])
    assert len(data) == count and offsets == list(range(0, count + 1, 1000))
    offsets.clear()
    batch = Refresh(tmp_path, day, day, 0, client.call).etf("etf_share_flow")[0]
    assert len(batch) == count and offsets == [0, *range(0, count + 1, 1000)]
    rows.loc[count - 1, "ts_code"] = rows.loc[0, "ts_code"]
    with pytest.raises(ValueError, match=r"Ambiguous.*20260930"):
        dated_shares(client, ["20260930"])


def test_share_page_budget_does_not_publish_a_prefix():
    from scripts.fulla_backfill import TushareBackfillClient

    def endless(*, trade_date, limit, offset):
        return pd.DataFrame(
            {"trade_date": trade_date, "ts_code": range(offset, offset + limit), "fd_share": 1}
        )

    client = TushareBackfillClient(pro=SimpleNamespace(fund_share=endless), min_interval_sec=0)
    with pytest.raises(RuntimeError, match="exceeded max_pages"):
        dated_shares(client, ["20260930"])


@pytest.mark.parametrize("code", ["invalid", None, "000001.XX", "159915.SZ "])
def test_unknown_or_duplicate_exchange_identities_stop_shares(code):
    from scripts.fulla_share_history import exchange_shares

    with pytest.raises(ValueError):
        exchange_shares(pd.DataFrame({"etf_code": ["159915.SZ", code], "date": "20260930"}))
