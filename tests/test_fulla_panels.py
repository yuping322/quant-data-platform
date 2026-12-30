"""Offline replay and safety tests for long-window historical batches."""

import sys
from datetime import date
from types import SimpleNamespace

import pandas as pd
import pytest

from scripts import fulla_backfill as bf
from scripts.fulla_coverage import read
from scripts.fulla_panels import backfill_money_flow, backfill_options, backfill_shareholder
from scripts.fulla_views import aggregate_options

DAY = date(2024, 3, 29)
OBSERVED = date(2026, 5, 4)


def _stock(source):
    (source / "daily").mkdir()
    pd.DataFrame({"symbol": ["000001.SZ", "000002.SZ"], "date": DAY}).to_parquet(
        source / "daily/stock_daily.parquet"
    )


def test_client_checkpoint_resume_and_credential_redaction(tmp_path, capsys, monkeypatch):
    calls = []

    def pages(offset, **kwargs):
        calls.append(offset)
        if len(calls) == 2:
            raise RuntimeError("sensitive message and token abc123")
        return pd.DataFrame({"value": [1, 2] if offset == 0 else [3]})

    sdk = SimpleNamespace(daily_basic=pages)

    def connect(token, timeout):
        assert timeout == 25
        return sdk

    monkeypatch.setitem(sys.modules, "tushare", SimpleNamespace(pro_api=connect))

    def new():
        return bf.TushareBackfillClient(token="abc123", checkpoint_dir=tmp_path, min_interval_sec=0)

    with pytest.raises(PermissionError) as error:
        new().pages("daily_basic", trade_date="20240329", limit=2)
    assert "sensitive" not in str(error.value) + capsys.readouterr().out
    assert sdk._DataApi__http_url.startswith("https://")
    client = new()
    assert client.pages("daily_basic", trade_date="20240329", limit=2).value.tolist() == [1, 2, 3]
    assert calls == [0, 2, 2] and client.hits == 1
    client.pages("daily_basic", trade_date="20240328", limit=2)
    assert calls[-2:] == [0, 2]
    for file in tmp_path.rglob("*.parquet"):
        file.write_bytes(b"broken")
    with pytest.raises(ValueError, match="corrupt"):
        client.pages("daily_basic", trade_date="20240329", limit=2)


def test_backfill_money_flow_reuses_keys_signed_units_and_preserves_legacy(tmp_path):
    _stock(tmp_path)
    old = tmp_path / "daily/money_flow.parquet"
    pd.DataFrame({"symbol": ["000001.SZ"], "date": [DAY], "net_inflow": [2.0], "legacy": [65]}).to_parquet(
        old
    )

    def pages(api, trade_date, **kwargs):
        assert api == "moneyflow"
        return pd.DataFrame(
            {
                "trade_date": trade_date,
                "ts_code": ["000001.SZ", "000002.SZ"],
                "net_mf_vol": [-34, 11],
                "net_mf_amount": [5, 3],
            }
        )

    client = SimpleNamespace(pages=pages)
    result = backfill_money_flow(tmp_path, client, DAY, DAY)
    assert result["filled_rows"] == result["added_rows"] == 1
    data = read(tmp_path, "money_flow").sort_values("symbol")
    assert data.net_mf_volume_shares.tolist() == [-3400, 1100]
    assert data.net_inflow.tolist() == [2, 30000] and data.legacy.iloc[0] == 65
    result = backfill_money_flow(tmp_path, client, DAY, DAY)
    assert result["filled_rows"] == result["added_rows"] == 0


def test_reject_short_money_flow_day(tmp_path):
    _stock(tmp_path)
    raw = pd.DataFrame({"trade_date": ["20240329"], "ts_code": ["000001.SZ"], "net_mf_vol": [1]})
    client = SimpleNamespace(pages=lambda *args, **kwargs: raw)
    assert backfill_money_flow(tmp_path, client, DAY, DAY)["status"] == "partial"
    assert read(tmp_path, "money_flow").empty


def test_shareholder_only_real_announcement_window(tmp_path):
    raw = pd.DataFrame(
        {
            "ts_code": "000001.SZ",
            "end_date": "20231231",
            "ann_date": ["20240329", "20240330"],
            "holder_num": [100, 200],
        }
    )
    client = SimpleNamespace(pages=lambda *args, **kwargs: raw)
    assert backfill_shareholder(tmp_path, client, DAY, DAY)["added_rows"] == 1
    assert backfill_shareholder(tmp_path, client, DAY, DAY)["added_rows"] == 0
    assert read(tmp_path, "shareholder").num_shareholders.tolist() == [100]


def test_option_history_reconciles_expired_contracts_and_quarantines_unmatched(tmp_path):
    _stock(tmp_path)

    def pages(api, exchange, **kwargs):
        if api == "opt_basic":
            return pd.DataFrame(
                {
                    "ts_code": [exchange + "1", exchange + "2"],
                    "name": "300ETF",
                    "call_put": ["C", "P"],
                    "list_date": "20240101",
                    "maturity_date": "20240430",
                }
            )
        return pd.DataFrame(
            {
                "ts_code": [exchange + "1", exchange + "2"],
                "trade_date": "20240329",
                "amount": [5, 10],
                "vol": [10, 20],
                "oi": [1, 2],
            }
        )

    results = backfill_options(tmp_path, SimpleNamespace(pages=pages), DAY, DAY, OBSERVED, ["option_stats"])
    assert [r["added_rows"] for r in results] == [4, 4, 2]
    assert read(tmp_path, "option_stats").pcr_volume.tolist() == [2, 2]
    master = read(tmp_path, "option_list")
    assert set(master.fetch_date) == {OBSERVED}
    bars = read(tmp_path, "option_daily")
    matched = aggregate_options(master.iloc[1:], bars)
    assert matched.empty and matched.attrs["coverage"]["unmatched_rows"] == 1
    missing = aggregate_options(master, bars.iloc[:-1])
    assert missing.empty and missing.attrs["coverage"]["absent_bars_by_day"] == {"2024-03-29": 1}
    future = aggregate_options(master, bars.assign(date=OBSERVED))
    assert future.empty and future.attrs["coverage"]["unmatched_rows"] == 4


@pytest.mark.parametrize(
    ("name", "raw_field", "metric"),
    [
        ("financial_cashflow", "n_cashflow_act", "operating_cf"),
        ("financial_income", "revenue", "operating_revenue"),
    ],
)
def test_statement_multiple_revisions(tmp_path, name, raw_field, metric):
    raw = pd.DataFrame(
        {
            "ts_code": "000001.SZ",
            "report_type": "1",
            "end_date": "20231231",
            "ann_date": ["20240329", "20240430"],
            raw_field: [10, 20],
        }
    )
    report = bf.backfill_financial_balance(
        tmp_path,
        SimpleNamespace(pages=lambda *a, **kw: raw),
        start_year=2023,
        end_year=2023,
        observed=OBSERVED,
        name=name,
    )
    assert report["rows_after"] == 2
    assert read(tmp_path, name)[metric].tolist() == [10, 20]


def test_audit_report_year_bounds_and_revisions(tmp_path):
    raw = pd.DataFrame(
        {
            "ts_code": "000001.SZ",
            "end_date": ["20231231", "20231231", "20241231"],
            "ann_date": ["20240329", "20240430", "20250420"],
            "audit_result": ["A", "B", "C"],
        }
    )
    report = bf.backfill_audit_opinion(
        tmp_path,
        SimpleNamespace(pages=lambda *a, **kw: raw),
        start_year=2023,
        end_year=2023,
        observed=OBSERVED,
        max_audit_symbols=1,
    )
    assert report["status"] == "sample"
    assert read(tmp_path, "audit_opinion").opinion_type.tolist() == ["A", "B"]


def test_ambiguous_events_never_coarsely_collapsed(tmp_path):
    raw = pd.DataFrame(
        {
            "ts_code": "000001.SZ",
            "ann_date": "20240329",
            "holder_name": "A",
            "in_de": "IN",
            "change_vol": [100, 100],
            "change_ratio": [0.01, 0.02],
        }
    )
    res = bf.backfill_shareholder_changes(
        tmp_path / "market_data",
        SimpleNamespace(pages=lambda *a, **kw: raw),
        start_year=2024,
        end_year=2024,
        observed=OBSERVED,
    )
    assert res["conflicting_rows_held"] == 2
    assert read(tmp_path / "market_data", "shareholder_changes").empty
    assert list((tmp_path / "disclosure_review/shareholder_changes").glob("*.parquet"))

    mixed = pd.concat(
        [
            raw,
            pd.DataFrame(
                {
                    "ts_code": ["000002.SZ"],
                    "ann_date": ["20240329"],
                    "holder_name": ["B"],
                    "in_de": ["DE"],
                    "change_vol": [50],
                }
            ),
        ],
        ignore_index=True,
    )
    res2 = bf.backfill_shareholder_changes(
        tmp_path / "market_data",
        SimpleNamespace(pages=lambda *a, **kw: mixed),
        start_year=2024,
        end_year=2024,
        observed=OBSERVED,
    )
    assert res2["conflicting_rows_held"] == 2
    saved = read(tmp_path / "market_data", "shareholder_changes")
    assert saved["symbol"].tolist() == ["000002.SZ"]
    assert saved["change_shares"].tolist() == [-50.0]


def test_rank_shareholders_by_disclosure(tmp_path):
    raw = pd.DataFrame(
        {
            "ts_code": "000001.SZ",
            "ann_date": "20240329",
            "end_date": "20231231",
            "holder_name": ["A", "B"],
            "hold_amount": [20, 50],
        }
    )
    client = SimpleNamespace(pages=lambda *args, **kwargs: raw)
    result = backfill_shareholder(tmp_path, client, DAY, DAY, name="top_shareholders")
    assert result["added_rows"] == 2
    data = read(tmp_path, "top_shareholders").sort_values("rank")
    assert data.shareholder_name.tolist() == ["B", "A"]
    assert set(data.pub_date) == {DAY}


def test_option_master_underlying_beats_ambiguous_name():
    raw = pd.DataFrame(
        {
            "name": ["科创50ETF"],
            "exchange": "SSE",
            "ts_code": "C",
            "call_put": "C",
            "list_date": "20240101",
            "maturity_date": "20240401",
            "underlying": "OP588000.SH",
        }
    )
    bars = pd.DataFrame({"ts_code": ["C"], "date": DAY, "volume": 10, "amount": 20, "open_interest": 5})
    assert aggregate_options(raw, bars).underlying_code.tolist() == ["588000.SH"]


def test_multi_panel_run_rebuild_and_bj_gap_accounting(tmp_path):
    source = tmp_path / "market_data"
    source.mkdir()
    _stock(source)
    frame = read(source, "stock_daily")
    pd.concat([frame, pd.DataFrame({"symbol": ["000003.BJ"], "date": [DAY]})]).assign(
        adjust="none", close=10.0
    ).to_parquet(source / "daily/stock_daily.parquet", index=False)
    (source / "meta").mkdir()
    pd.DataFrame({"date": [DAY], "is_trading_day": [True]}).to_parquet(
        source / "meta/trading_calendar.parquet"
    )
    bf.fulla_snapshot.build(tmp_path, source, minimum=1)

    def pages(api, **kwargs):
        if api == "stk_holdernumber":
            assert kwargs["start_date"] == kwargs["end_date"] == "20240329"
            return pd.DataFrame(
                {"ts_code": ["000001.SZ"], "end_date": "20231231", "ann_date": "20240329", "holder_num": 1000}
            )
        assert api == "moneyflow"
        return pd.DataFrame(
            {
                "trade_date": "20240329",
                "ts_code": ["000001.SZ", "000002.SZ"],
                "net_mf_vol": [-34, 11],
                "net_mf_amount": [5, 3],
            }
        )

    def run():
        return bf.run_backfill(
            tmp_path,
            SimpleNamespace(pages=pages),
            tables=["money_flow", "shareholder"],
            start_year=2024,
            end_year=2024,
            start_date=DAY,
            end_date=DAY,
            observed=OBSERVED,
            minimum_tables=1,
        )

    report = run()
    assert report["publishable"] and report["results"][0]["missing_bj_rows"] == 1
    assert report["verification"]["rows"] == 7 and report["reference_sessions"] == 1
    assert run()["new_snapshot"] == report["new_snapshot"]


@pytest.mark.parametrize("response", ["missing", "correct", "unrelated"])
def test_contract_retry_only_accepts_verified_missing_option_keys(tmp_path, response):
    _stock(tmp_path)
    calls = []

    def pages(api, exchange, **kwargs):
        if api == "opt_basic":
            return pd.DataFrame(
                {
                    "ts_code": [exchange + "1", exchange + "2"],
                    "name": "300ETF",
                    "call_put": ["C", "P"],
                    "list_date": "20240101",
                    "maturity_date": "20240430",
                }
            )
        if "ts_code" in kwargs:
            calls.append(kwargs["ts_code"])
            assert exchange == "SSE" and kwargs["start_date"] == kwargs["end_date"] == "20240329"
            if response == "missing":
                return pd.DataFrame()
            codes = ["SSE2" if response == "correct" else "SSE1"]
        else:
            codes = ["SSE1"] if exchange == "SSE" else ["SZSE1", "SZSE2"]
        return pd.DataFrame({"ts_code": codes, "trade_date": "20240329", "amount": 2, "vol": 3, "oi": 4})

    def run():
        return backfill_options(tmp_path, SimpleNamespace(pages=pages), DAY, DAY, OBSERVED, ["option_stats"])

    if response == "unrelated":
        with pytest.raises(ValueError, match="Unexpected option"):
            run()
        return
    _, daily, stats = run()
    assert calls == ["SSE2"]
    assert daily["recovered_rows"] == int(response == "correct")
    if response == "correct":
        assert daily["status"] == stats["status"] == "ok"
        assert read(tmp_path, "option_stats").pcr_volume.tolist() == [1, 1]
    else:
        assert daily["status"] == stats["status"] == "partial"
        assert read(tmp_path, "option_stats").empty


def test_separate_option_windows_do_not_claim_the_gap(tmp_path):
    import json

    from scripts import fulla_snapshot
    from scripts.fulla_panels import option_windows

    src = tmp_path / "market_data"
    (src / "daily").mkdir(parents=True)
    (src / "meta").mkdir()
    dates = [DAY, date(2024, 4, 1), date(2024, 4, 2)]
    pd.DataFrame({"date": dates, "symbol": "000001.SZ", "close": 1.2, "adjust": "none"}).to_parquet(
        src / "daily/stock_daily.parquet"
    )
    pd.DataFrame({"date": dates, "is_trading_day": True}).to_parquet(src / "meta/trading_calendar.parquet")
    base = fulla_snapshot.build(tmp_path, src, minimum=2)
    receipt = tmp_path / "manifest.json"
    receipt.write_text(json.dumps({"routine": {"snapshot": base}}))
    calls = []

    def pages(api, exchange, **kw):
        codes = [exchange + "1", exchange + "2"]
        if api == "opt_basic":
            return pd.DataFrame(
                {
                    "ts_code": codes,
                    "name": "300ETF",
                    "call_put": ["C", "P"],
                    "list_date": "20240101",
                    "maturity_date": "20240430",
                }
            )
        calls.append(kw["trade_date"])
        return pd.DataFrame(
            {"ts_code": codes, "trade_date": kw["trade_date"], "amount": 2, "vol": 3, "oi": 4}
        )

    intervals = "2024-03-29/2024-03-29,2024-04-02/2024-04-02"
    result = bf.run_backfill(
        tmp_path,
        SimpleNamespace(pages=pages),
        tables=["option_stats"],
        start_year=2024,
        end_year=2024,
        observed=OBSERVED,
        minimum_tables=2,
        start_date=DAY,
        end_date=dates[-1],
        option_ranges=intervals,
    )
    assert result["publishable"] and result["reference_sessions"] == 2
    assert calls == ["20240329", "20240329", "20240402", "20240402"]
    assert set(json.loads(receipt.read_text())["routine"]["historical_scopes"]["option_stats"]) == set(
        intervals.split(",")
    )
    assert len(read(src, "option_stats")) == 4
    for invalid in [
        intervals + "," + intervals,
        intervals.split(",")[0],
        "2024-03-29/2024-04-02,2024-04-01/2024-04-02",
    ]:
        with pytest.raises(ValueError):
            option_windows(invalid, DAY, dates[-1])


def test_checkpoint_observation_is_frozen_during_run(tmp_path, monkeypatch):
    pro = SimpleNamespace(opt_basic=lambda **kw: pd.DataFrame({"symbol": ["test"]}))
    client = bf.TushareBackfillClient(pro=pro, checkpoint_dir=tmp_path, min_interval_sec=0, observed=DAY)
    client.call("opt_basic", exchange="SSE")
    monkeypatch.setattr(bf, "datetime", None)
    client.call("opt_basic", exchange="SSE")
    assert (client.hits, client.requests) == (1, 1)
    tomorrow = bf.TushareBackfillClient(
        pro=pro, checkpoint_dir=tmp_path, min_interval_sec=0, observed=OBSERVED
    )
    tomorrow.call("opt_basic", exchange="SSE")
    assert tomorrow.requests == 1
