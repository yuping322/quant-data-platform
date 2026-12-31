from datetime import date
from hashlib import sha256

import pandas as pd
import pytest

from scripts.fulla_backfill import run_backfill
from scripts.fulla_coverage import read
from scripts.fulla_member_repair import run_aliases
from scripts.fulla_snapshot import build, digest

DAY = date(2020, 7, 27)
OLD, NEW = "838163.BJ", "920163.BJ"
PAIR = (OLD, NEW, "20200727")


class Provider:
    def __init__(self, pairs=(PAIR,), mode=""):
        self.pairs = pairs
        self.mode = mode
        self.calls = []

    def call(self, api):
        assert api == "bse_mapping"
        return pd.DataFrame(self.pairs, columns=["o_code", "n_code", "list_date"])

    def pages(self, api, ts_code, start_date, end_date, **kwargs):
        self.calls.append((api, ts_code))
        assert start_date == end_date == "20200727"
        if self.mode == "empty":
            return pd.DataFrame()
        raw = pd.DataFrame({"ts_code": [ts_code], "trade_date": start_date})
        if api == "daily_basic":
            if self.mode == "wrong_code" and ts_code == NEW:
                raw["ts_code"] = OLD
            if self.mode == "wrong_date" and ts_code == NEW:
                raw["trade_date"] = "20200726"
            raw = raw.assign(
                close=12.0 if self.mode == "bad_price" else 10.0,
                turnover_rate=1.0,
                turnover_rate_f=1.5 if self.mode != "no_free" else None,
                total_mv=12000.0,
                circ_mv=10000.0,
                float_share=1000.0,
                total_share=1200.0,
            )
            return pd.concat([raw, raw]) if self.mode == "duplicate" and ts_code == NEW else raw
        assert api == "moneyflow"
        if self.mode == "ignored_money" and ts_code == NEW:
            raw = pd.concat([raw, raw.assign(ts_code=OLD)])
        for side in ("buy", "sell"):
            for size in ("sm", "md", "lg", "elg"):
                raw[f"{side}_{size}_amount"] = 2.0 if side == "buy" else 1.0
        return raw.assign(net_mf_amount=4.0, net_mf_vol=25.0)


def market(root, symbols=(OLD,), known=(), *, rate=None):
    daily = root / "daily"
    daily.mkdir(parents=True)
    meta = root / "meta"
    meta.mkdir()
    pd.DataFrame({"date": [DAY], "is_trading_day": True}).to_parquet(meta / "trading_calendar.parquet")
    bars = pd.DataFrame(
        {"symbol": list(symbols), "date": DAY, "close": 10.0, "adjust": "none", "volume": 20000.0}
    )
    bars["turnover_rate"] = pd.Series(rate, index=bars.index, dtype=float)
    bars.loc[bars.symbol.isin(known), "turnover_rate"] = 0.01
    bars.to_parquet(daily / "stock_daily.parquet")
    other = pd.DataFrame({"symbol": ["600001.SH", *known], "date": DAY})
    other.assign(circ_mv=10000.0, turnover_rate=0.01, turnover_rate_f=0.015).to_parquet(
        daily / "daily_basic.parquet"
    )
    other.assign(pub_date=DAY, market_cap=1e8).to_parquet(daily / "stock_valuation.parquet")
    other.assign(net_inflow=200.0).to_parquet(daily / "money_flow.parquet")
    return root


def hashes(source):
    return {p: digest(p) for p in source.rglob("*.parquet")}


@pytest.mark.parametrize(("key", "partner"), [(OLD, NEW), (NEW, OLD)])
def test_bidirectional_alias_evidence_units_and_replay(tmp_path, key, partner):
    source = market(tmp_path, [key])
    client = Provider()
    reports = run_aliases(source, DAY, DAY, client)
    expected = sha256(b"o_code,n_code,list_date\n838163.BJ,920163.BJ,20200727\n").hexdigest()
    assert client.calls == [("daily_basic", partner), ("moneyflow", partner)]
    for report in reports:
        assert report["mapping_sha256"] == expected
        assert report["missing_market"] == {"BJ": 1}
        assert report["complete"] and report["post_listing"] == report["alias_filled"] == 1
        data = read(source, report["table"]).set_index("symbol")
        assert partner not in data.index
        prefix = "_turnover_rate" if report["table"] == "stock_daily" else ""
        assert data.at[key, prefix + "_bse_source_code"] == partner
        assert data.at[key, prefix + "_bse_list_date"] == "2020-07-27"
        assert data.at[key, prefix + "_bse_mapping_sha256"] == expected
    assert reports[3]["replaced_files"] == ["daily/stock_daily.parquet"]
    assert read(source, "stock_daily").turnover_rate.item() == 0.01
    assert read(source, "daily_basic").set_index("symbol").at[key, "turnover_rate_f"] == 0.015
    assert read(source, "stock_valuation").set_index("symbol").at[key, "market_cap"] == 120000000
    assert read(source, "money_flow").set_index("symbol").at[key, "net_mf_volume_shares"] == 2500
    before = hashes(source)
    retry = Provider()
    assert all(not item["missing_before"] for item in run_aliases(source, DAY, DAY, retry))
    assert not retry.calls and hashes(source) == before


def test_missing_and_disputed_codes_counted_without_guessing(tmp_path):
    source = market(tmp_path, [NEW, "920222.BJ", "920333.BJ", "920444.BJ", "000002.SZ", "600002.SH"])
    rows = [
        (OLD, NEW, "20200728"),
        ("838222.BJ", "920222.BJ", "20190312"),
        ("838222.BJ", "920555.BJ", "20190312"),
        ("838333.BJ", "920333.BJ", "20200231"),
        ("838444.SH", "920444.BJ", "20190312"),
    ]
    before = hashes(source)
    client = Provider(rows)
    reports = run_aliases(source, DAY, DAY, client)
    assert not client.calls and hashes(source) == before
    for report in reports:
        assert report["mapping_valid"] == report["pre_listing"] == 1
        assert report["mapping_rejected"] == 4
        assert report["unmapped"] == 3 and report["non_bj"] == 2
        assert report["unresolved_market"] == {"BJ": 4, "SZ": 1, "SH": 1}
        assert report["post_listing"] == report["alias_filled"] == 0
    assert (
        run_aliases(source, DAY, DAY, Provider(rows[::-1]))[0]["mapping_sha256"]
        == reports[0]["mapping_sha256"]
    )


@pytest.mark.parametrize("both", [True, False])
def test_existing_other_code_never_duplicated_even_if_it_has_no_gaps(tmp_path, both):
    source = market(tmp_path, [OLD, NEW] if both else [OLD], [NEW], rate=0.01)
    client = Provider()
    before = hashes(source)
    reports = run_aliases(source, DAY, DAY, client)
    assert not client.calls and hashes(source) == before
    for report in reports[:3]:
        assert report["existing_alias_keys"] == report["unresolved"] == 1
        assert report["both_daily_codes"] == int(both)
        assert not report["complete"]


def test_disputed_daily_bars_alone_block_all_alias_queries(tmp_path):
    source = market(tmp_path, [OLD, NEW])
    client = Provider()
    reports = run_aliases(source, DAY, DAY, client)
    assert not client.calls
    assert all(report["both_daily_codes"] == report["unresolved"] == 2 for report in reports)


def test_free_float_is_independent_of_ordinary_rate(tmp_path):
    source = market(tmp_path, [OLD], [OLD])
    path = source / "daily/daily_basic.parquet"
    frame = pd.read_parquet(path)
    frame.loc[frame.symbol == OLD, "turnover_rate_f"] = float("nan")
    frame.to_parquet(path)
    client = Provider(mode="no_free")
    before = hashes(source)
    report = run_aliases(source, DAY, DAY, client)[0]
    assert report["free_float_unresolved"] == 1 and report["free_float_filled"] == 0
    assert not report["complete"] and hashes(source) == before
    assert client.calls == [("daily_basic", NEW)]
    report = run_aliases(source, DAY, DAY, Provider())[0]
    assert report["free_float_filled"] == report["free_float_counts"]["post_listing"] == 1
    assert report["replaced_files"] == ["daily/daily_basic.parquet"]
    data = pd.read_parquet(path).set_index("symbol")
    assert data.at[OLD, "turnover_rate_f"] == 0.015 and data.at[OLD, "turnover_rate"] == 0.01
    assert data.at[OLD, "_turnover_rate_f_bse_source_code"] == NEW


@pytest.mark.parametrize("mode", ["bad_price", "empty", "no_mapping"])
def test_no_verified_quote_is_not_an_imputed_observation(tmp_path, mode):
    source = market(tmp_path)
    before = hashes(source)
    client = Provider(pairs=[] if mode == "no_mapping" else [PAIR], mode=mode)
    reports = run_aliases(source, DAY, DAY, client)
    assert all(info["unresolved"] == 1 and info["confirmed_close"] == 0 for info in reports)
    assert reports[2]["money_without_confirmed_close"] == int(mode == "bad_price")
    assert hashes(source) == before


@pytest.mark.parametrize("mode", ["duplicate", "wrong_code", "wrong_date", "ignored_money"])
def test_rejects_whole_bad_query_without_losing_other_codes(tmp_path, mode):
    source = market(tmp_path, [OLD, "838222.BJ"])
    client = Provider([PAIR, ("838222.BJ", "920222.BJ", "20190312")], mode=mode)
    report = run_aliases(source, DAY, DAY, client)[2]
    assert report["alias_filled"] == report["unresolved"] == 1
    assert report["moneyflow_alias_queries"] == report["daily_basic_alias_queries"] == 2
    if mode == "ignored_money":
        assert report["moneyflow_rejected_queries"] == {"wrong_code": 1}
    else:
        assert report["daily_basic_rejected_queries"] == {mode: 1}
        assert report["money_without_confirmed_close"] == 1
    assert set(read(source, "money_flow").symbol) == {"600001.SH", "838222.BJ"}


def test_bse_aliases_backfill_snapshot_replay(tmp_path):
    source = market(tmp_path / "market_data", [OLD, "920888.BJ"])
    baseline = build(tmp_path, source, minimum=5)

    def replay():
        return run_backfill(
            tmp_path,
            Provider(),
            tables=["bse_aliases"],
            start_year=2020,
            end_year=2020,
            start_date=DAY,
            end_date=DAY,
            observed=DAY,
            minimum_tables=5,
        )

    result = replay()
    assert result["new_snapshot"] != baseline and result["publishable"]
    assert result["replaced_files"] == ["daily/stock_daily.parquet"]
    assert all(not item["complete"] and item["unresolved"] == 1 for item in result["results"])
    assert replay()["new_snapshot"] == result["new_snapshot"]
