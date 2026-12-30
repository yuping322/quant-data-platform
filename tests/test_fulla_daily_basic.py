"""Offline tests of the incremental historical daily_basic fill."""

import json
from datetime import date
from types import SimpleNamespace

import pandas as pd
import pytest

from qdata import DataQuery, ResultStatus, open_client
from scripts import fulla_backfill, fulla_coverage, fulla_snapshot
from scripts.fulla_backfill import TushareBackfillClient
from scripts.fulla_daily_basic import backfill_daily_basic
from scripts.fulla_supplement import normalize_daily_basic

SYMBOLS = ("000001.SZ", "600000.SH", "920001.BJ")
OBSERVED = date(2026, 1, 6)


def _bars(root, *days):
    path = root / "daily/stock_daily"
    path.mkdir(parents=True)
    keys = pd.MultiIndex.from_product([pd.to_datetime(days), SYMBOLS], names=["date", "symbol"])
    keys.to_frame(index=False).assign(adjust="none", close=10.0).to_parquet(path / "prices.parquet")


def _raw(day):
    return pd.DataFrame(
        {
            "trade_date": day,
            "ts_code": SYMBOLS,
            "circ_mv": [100.0, 200.0, 300.0],
            "pb": [1.25, None, 2.5],
            "turnover_rate": [0.5, 5.0, 1.0],
            "turnover_rate_f": [1.5, 7.0, 2.5],
            "float_share": 80,
        }
    )


def _run(root, get_page):
    client = TushareBackfillClient(
        pro=SimpleNamespace(daily_basic=get_page), min_interval_sec=0, max_retries=1
    )
    return backfill_daily_basic(root, client, start_year=2025, end_year=2026, observed=OBSERVED)


def test_backfill_preserves_old_keys_and_skips_satisfied_sessions(tmp_path):
    source = tmp_path / "market_data"
    _bars(source, "2024-12-31", "2025-12-30", "2025-12-31", "2026-01-05", "2026-01-07")
    old = pd.DataFrame(
        {
            "date": [date(2025, 12, 30)] * 3 + [date(2025, 12, 31)],
            "symbol": [*SYMBOLS, SYMBOLS[0]],
            "turnover_rate": 0.8,
            "turnover_rate_f": 0.9,
            "circ_mv": 101,
            "pb": 10,
        }
    )
    fulla_coverage.append(source, "daily_basic", old, "fixture")
    (previous,) = fulla_coverage.files_for(source, "daily_basic")
    content = previous.read_bytes()
    baseline = fulla_snapshot.build(tmp_path, source, minimum=2)
    calls = []

    def fetch(trade_date, limit, offset):
        assert limit == 5000 and offset == 0
        calls.append(trade_date)
        return _raw(trade_date)

    result = _run(source, fetch)
    assert calls == ["20251231", "20260105"]
    assert (result["rows_before"], result["added_rows"], result["rows_after"]) == (4, 5, 9)
    assert result["sessions"] == 3 and result["latest"] == "2026-01-05"
    assert result["non_null_pct"]["pb"] == 77.78
    assert result["replaced_files"] == [] and previous.read_bytes() == content
    assert len(fulla_coverage.files_for(source, "daily_basic")) == 3
    revised = fulla_snapshot.build(tmp_path, source, minimum=2)
    query = DataQuery("daily_basic", order_by=("date", "symbol"))
    assert len(open_client(tmp_path, snapshot=baseline).query(query).data) == 4
    data = open_client(tmp_path, snapshot=revised).query(query).data
    assert len(data) == 9 and not data.duplicated(["symbol", "date"]).any()
    assert data.turnover_rate.tolist() == [0.8] * 4 + [0.05, 0.01, 0.005, 0.05, 0.01]
    assert data.turnover_rate_f.tolist() == [0.9] * 4 + [0.07, 0.025, 0.015, 0.07, 0.025]
    assert data.circ_mv.tolist() == [101] * 4 + [200, 300, 100, 200, 300]
    assert data.circulating_shares_10k.dropna().tolist() == [80] * 5
    calls.clear()
    repeat = _run(source, fetch)
    assert calls == [] and repeat["added_rows"] == 0
    assert fulla_snapshot.build(tmp_path, source, minimum=2) == revised

    # The next routine append must exclude historical keys even when its window overlaps the fill.
    overlap = normalize_daily_basic(pd.concat([_raw("20260105"), _raw("20260107")], ignore_index=True))
    assert fulla_coverage.append(source, "daily_basic", overlap, "daily_basic")["added"] == 3
    assert len(fulla_coverage.read(source, "daily_basic")) == 12


@pytest.mark.parametrize(
    "break_data",
    [
        lambda raw: raw.iloc[:0],
        lambda raw: raw.iloc[:2],
        lambda raw: raw.assign(trade_date="20260106"),
        lambda raw: raw.assign(ts_code=SYMBOLS[0]),
        lambda raw: raw.assign(ts_code=["A", "B", "C"]),
        lambda raw: raw.assign(turnover_rate_f=None),
        lambda raw: raw.assign(circ_mv=float("inf")),
        lambda raw: raw.drop(columns="turnover_rate_f"),
    ],
)
def test_bad_cross_section_does_not_expose_staged_month(tmp_path, break_data):
    _bars(tmp_path, "2025-12-31", "2026-01-05")

    def fetch(trade_date, **kwargs):
        raw = _raw(trade_date)
        return break_data(raw) if trade_date == "20260105" else raw

    with pytest.raises(ValueError, match="daily_basic"):
        _run(tmp_path, fetch)
    assert not fulla_coverage.files_for(tmp_path, "daily_basic")


def test_repeated_provider_page_is_rejected(tmp_path):
    _bars(tmp_path, "2026-01-05")
    calls = []

    def fetch(trade_date, limit, offset):
        calls.append(offset)
        return _raw(trade_date).iloc[[0] * limit]

    with pytest.raises(RuntimeError, match="pagination ignored"):
        _run(tmp_path, fetch)
    assert calls == [0, 5000]
    assert not fulla_coverage.files_for(tmp_path, "daily_basic")


def test_requires_reference_sessions(tmp_path):
    _bars(tmp_path, "2024-12-31", "2026-01-07")
    with pytest.raises(ValueError, match="no stock_daily sessions"):
        _run(tmp_path, None)


def test_run_backfill_appends_daily_basic_only_when_requested(tmp_path):
    source = tmp_path / "market_data"
    _bars(source, "2025-12-31", "2026-01-05")
    baseline = fulla_snapshot.build(tmp_path, source, minimum=1)
    manifest = tmp_path / "manifest.json"
    manifest.write_text(json.dumps({"v2_snapshot_id": baseline, "routine": {"snapshot": baseline}}))
    calls = []

    def fetch(trade_date, **kwargs):
        calls.append(trade_date)
        return _raw(trade_date)

    client = TushareBackfillClient(pro=SimpleNamespace(daily_basic=fetch), min_interval_sec=0, max_retries=1)
    assert "daily_basic" not in fulla_backfill._parse_tables("all")

    def run():
        return fulla_backfill.run_backfill(
            tmp_path,
            client,
            tables=fulla_backfill._parse_tables("daily_basic"),
            start_year=2025,
            end_year=2026,
            observed=OBSERVED,
            minimum_tables=1,
        )

    report = run()
    assert report["base_snapshot"] == baseline and report["new_snapshot"] != baseline
    assert report["appended_table_paths"] == ["daily/daily_basic"]
    assert report["replaced_tables"] == report["replaced_table_paths"] == report["replaced_files"] == []
    assert report["verification"]["rows"] == 12
    query = DataQuery(
        "daily_basic", columns=("symbol", "date", "turnover_rate_f"), order_by=("date", "symbol")
    )
    assert open_client(tmp_path, snapshot=baseline).query(query).status is ResultStatus.MISSING
    result = open_client(tmp_path, snapshot=report["new_snapshot"]).query(query)
    assert (
        result.status is ResultStatus.COMPLETE
        and result.data.turnover_rate_f.tolist() == [0.015, 0.07, 0.025] * 2
    )
    repeat = run()
    assert repeat["new_snapshot"] == report["new_snapshot"]
    assert repeat["results"][0]["added_rows"] == 0
    assert calls == ["20251231", "20260105"]
    receipt = json.loads(manifest.read_text())
    assert receipt["v2_snapshot_id"] == receipt["routine"]["snapshot"] == report["new_snapshot"]
    coverage = receipt["routine"]["coverage"]["daily_basic"]
    assert coverage["latest"] == "2026-01-05" and coverage["rows"] == 6


def test_explicit_sh_sz_checks_every_key_keeps_bj_shortfall_and_does_not_relax_default(tmp_path):
    source = tmp_path / "market_data"
    day = "2021-01-04"
    _bars(source, day)
    (source / "meta").mkdir()
    pd.DataFrame({"date": [date.fromisoformat(day)], "is_trading_day": True}).to_parquet(
        source / "meta/trading_calendar.parquet"
    )
    base = fulla_snapshot.build(tmp_path, source, minimum=2)
    receipt = tmp_path / "manifest.json"
    receipt.write_text(json.dumps({"routine": {"snapshot": base}}))
    params = {
        "tables": ["daily_basic"],
        "start_year": 2021,
        "end_year": 2021,
        "observed": OBSERVED,
        "minimum_tables": 2,
        "start_date": date.fromisoformat(day),
        "end_date": date.fromisoformat(day),
    }
    fresh = _raw("20210104").assign(pb=1.1)

    def client(rows):
        return SimpleNamespace(pages=lambda *a, **k: rows)

    for frame in [fresh.iloc[[0, 2]], fresh.iloc[[1, 2]], fresh.assign(turnover_rate_f=[None, 1.2, 3.3])]:
        with pytest.raises(ValueError, match="coverage"):
            fulla_backfill.run_backfill(tmp_path, client(frame), require_sh_sz=True, **params)
    with pytest.raises(ValueError, match="coverage"):
        fulla_backfill.run_backfill(tmp_path, client(fresh.iloc[:2]), **params)
    result = fulla_backfill.run_backfill(tmp_path, client(fresh.iloc[:2]), require_sh_sz=True, **params)
    assert result["publishable"] and result["results"][0]["added_rows"] == 2
    scope = json.loads(receipt.read_text())["routine"]["historical_scopes"]["daily_basic"][day + "/" + day]
    assert scope["scope"] == "SH_SZ_complete" and scope["unverified_bj_by_day"] == {day: 1}
    again = fulla_backfill.run_backfill(tmp_path, client(None), require_sh_sz=True, **params)
    assert again["new_snapshot"] == result["new_snapshot"]
    assert again["results"][0]["unverified_bj_by_day"] == {day: 1}
