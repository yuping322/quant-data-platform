from datetime import date

import pandas as pd
import pytest

from scripts.fulla_market_fields import INPUTS, TARGETS, MarketFields
from scripts.fulla_sessions import UNIT_VERSION

DAY = date(2026, 12, 31)


def save(root, name, rows):
    path = root / "daily" / f"{name}.parquet"
    path.parent.mkdir(parents=True, exist_ok=True)
    rows.to_parquet(path, index=False)


def reader(root):
    return MarketFields(root, date(2026, 1, 1), DAY, object())


def test_changes_need_an_unambiguous_same_day_close_and_price_move(tmp_path):
    bars = pd.DataFrame(
        {
            "symbol": ["A", "B", "B", "C", "D", "E", "F", "G", "H", "I"],
            "date": ["20261231"] * 5 + ["20261230"] + ["20261231"] * 4,
            "adjust": ["none"] * 4 + ["qfq"] + ["none"] * 5,
            "close": [10.1] * 9 + [10.0],
            "pre_close": 10.0,
            "change": [0.1] * 6 + [0.2, 0.1, 0.1, 0.0],
            "change_pct": [1.0] * 7 + [2.0, 1.0, 0.0],
        }
    )
    save(tmp_path, "stock_daily", pd.concat([bars, bars.iloc[:1].assign(adjust="hfq")]))
    data = pd.DataFrame(
        {
            "symbol": list("AABCDEFGHIA"),
            "date": [DAY.isoformat()] * 10 + ["2027-01-01"],
            "close": [10.1, 10.1, 10.1, 11.0, 10.1, 10.1, 10.1, 10.1, 10.1, 10.0, 10.1],
            "price": [10.1, 10.1, 10.1, 11.0, 10.1, 10.1, 10.1, 10.1, 10.1, 10.0, 10.1],
            "change_pct": [1.0] * 8 + [2.0, 0.0, 1.0],
        },
        index=range(4, 15),
    )
    original = data.copy()
    fields = reader(tmp_path)
    stock = fields.candidates("stock_hot_rank", data)["change"][0]
    blocks = fields.candidates("block_trade", data)["change_pct"][0]
    assert stock.index.equals(data.index) and blocks.index.equals(data.index)
    assert stock.dropna().to_dict() == {4: 0.1, 5: 0.1, 13: 0.0}
    assert blocks.dropna().to_dict() == {4: 1.0, 5: 1.0, 12: 1.0, 13: 0.0}
    pd.testing.assert_frame_equal(data, original)


@pytest.mark.parametrize("name", ["limit_up_pool", "limit_down_pool", "block_trade", "option_stats"])
def test_snapshot_names_are_point_in_time_unique_and_listed(tmp_path, name):
    etf = name == "option_stats"
    frame = pd.DataFrame(
        {
            "symbol": list("AABBCCDEF"),
            "name": ["before", "correct", "later", "after", "one", "two", "--", "early", "late"],
            "fetch_date": ["2026-12-30", "2026-12-31", "2027-01-01", "2027-01-02"] + ["2026-12-31"] * 5,
            "list_date": [None] * 7 + ["2027-01-01", None],
            "delist_date": [None] * 8 + ["2026-12-30"],
        }
    )
    if etf:
        frame = frame.rename(columns={"symbol": "etf_code", "list_date": "listing_date"})
    save(tmp_path, "etf_list" if etf else "stock_info", frame)
    data = pd.DataFrame({"underlying_code" if etf else "symbol": list("ABCDEFA"), "date": [DAY] * 6 + [None]})
    result = reader(tmp_path).candidates(name, data)
    values, label = result["underlying_name" if etf else "name"]
    assert values.dropna().to_dict() == {0: "correct"}
    assert "same_day" in label


def test_down_pool_uses_only_confirmed_first_down_limit_time(tmp_path):
    rows = pd.DataFrame(
        {
            "symbol": list("AABCCDEFGH"),
            "date": DAY,
            "limit_type": list("DUDDDDDDDU"),
            "first_time": [
                "092500",
                "100000",
                None,
                "093000",
                "093001",
                "120000",
                "135999",
                "14:15:20",
                "135959",
                "100100",
            ],
            "last_time": ["100000"] * 7 + ["150000", "133000", None],
        }
    )
    save(tmp_path, "limit_data", rows)
    data = pd.DataFrame({"symbol": list("ABCDEFGH"), "date": "20261231"})
    result = reader(tmp_path).candidates("limit_down_pool", data)
    assert result["limit_time"][0].dropna().to_dict() == {0: "092500", 5: "141520"}


def period(root, name, *, issue=None):
    start = "2026-12-07" if name == "stock_weekly" else "2026-12-01"
    stop = "2026-12-11" if name == "stock_weekly" else "2026-12-31"
    calendar = pd.DataFrame({"date": pd.bdate_range(start, stop), "is_trading_day": True})
    calendar.loc[1, "is_trading_day"] = False
    sessions = calendar.loc[calendar.is_trading_day, "date"]
    if issue == "calendar":
        calendar = calendar.drop(index=1)
    save(root, "trading_calendar", calendar)
    rows = pd.DataFrame(
        {
            "date": sessions,
            "symbol": "A",
            "adjust": "none",
            "open": 4.0,
            "high": 5.0,
            "low": 3.0,
            "close": 4.5,
            "amount": 400.0,
            "volume": 100.0,
            "turnover_rate": 0.02,
        }
    )
    n = len(rows)
    if issue == "missing":
        rows = rows.iloc[1:]
    elif issue == "null":
        rows.loc[0, "turnover_rate"] = None
    elif issue == "duplicate":
        rows = pd.concat([rows, rows.iloc[:1]])
    elif issue == "adjusted":
        rows.loc[0, "adjust"] = "qfq"
    save(root, "stock_daily", rows.iloc[::-1])
    data = pd.DataFrame(
        {
            "date": [stop] * 4 + [start],
            "symbol": ["A", "A", "A", "B", "A"],
            "adjust": ["none", "qfq", "none", "none", "none"],
            "open": 4.0,
            "high": 5.0,
            "low": 3.0,
            "close": 4.5,
            "amount": n * 400.0,
            "volume": n * 100.0,
        }
    )
    data.loc[2, "volume"] += 10.0
    return data, n


@pytest.mark.parametrize("name", ["stock_weekly", "stock_monthly"])
@pytest.mark.parametrize("issue", [None, "missing", "duplicate", "null", "adjusted", "calendar"])
def test_turnover_requires_every_open_day_and_a_matching_unadjusted_period(tmp_path, name, issue):
    data, n = period(tmp_path, name, issue=issue)
    values, method = reader(tmp_path).candidates(name, data)["turnover_rate"]
    assert "sum_daily_ratios" in method
    assert values.dropna().to_dict() == ({} if issue else {0: pytest.approx(n * 0.02)})


def test_no_parent_evidence_means_no_candidates(tmp_path):
    assert not TARGETS.intersection(INPUTS)
    fields = reader(tmp_path)
    data = pd.DataFrame({"date": [DAY], "symbol": "A", "underlying_code": "A"})
    for name in TARGETS:
        assert all(values.isna().all() for values, _ in fields.candidates(name, data).values())


def test_north_value_needs_one_same_day_unadjusted_close_and_actual_shares(tmp_path):
    codes = [f"{i:06d}.SZ" for i in range(1, 14)]
    bars = pd.DataFrame({"date": DAY, "symbol": codes, "close": 10.25, "adjust": "none"})
    bars.loc[2, "adjust"] = "qfq"
    bars.loc[3, "date"] = date(2026, 12, 30)
    bars.loc[4, "close"] = 0
    bars.loc[5, "close"] = float("inf")
    save(tmp_path, "stock_daily", pd.concat([bars, bars.iloc[[6]], bars.iloc[[0]].assign(adjust="hfq")]))
    holdings = pd.DataFrame({"symbol": codes, "date": DAY, "holding_shares": 200.0, "holding_ratio": 0.3})
    holdings.loc[1, "holding_shares"] = 0
    holdings.loc[7:10, "holding_shares"] = [-1.0, 1.2, float("nan"), float("inf")]
    holdings.loc[11, "holding_ratio"] = 102.0
    holdings = pd.concat([holdings, holdings.iloc[[-1]]], ignore_index=True)
    holdings.index += 10
    original = holdings.copy()
    values, method = reader(tmp_path).candidates("north_holdings", holdings)["hold_amount"]
    assert values.dropna().to_dict() == {10: 2050.0, 11: 0.0}
    assert method.endswith(".cny")
    pd.testing.assert_frame_equal(holdings, original)


def _block_inputs():
    bars = pd.DataFrame({"date": DAY, "symbol": ["600000.SH", "000001.SZ"], "close": 10.0, "adjust": "none"})
    trades = pd.DataFrame(
        {
            "date": DAY,
            "symbol": ["600000.SH", "600000.SH", "000001.SZ"],
            "rank": [1, 2, 1],
            "price": [12.0, 9.0, 10.0],
            "volume": 100.0,
            "amount": [1200.0, 900.0, 1000.0],
            "_unit_version": UNIT_VERSION,
        }
    )
    totals = pd.DataFrame({"date": [DAY], "total_amount": 3100.0, "_unit_version": UNIT_VERSION}, index=[8])
    return bars, trades, totals


def test_summary_splits_verified_amounts_and_counts_at_market_in_denominator(tmp_path):
    bars, trades, totals = _block_inputs()
    save(tmp_path, "stock_daily", bars)
    save(tmp_path, "block_trade", trades.iloc[::-1])
    evidence = reader(tmp_path).candidates("block_deal_summary", totals)
    assert {key: value.loc[8] for key, (value, _) in evidence.items()} == {
        "premium_amount": 1200.0,
        "discount_amount": 900.0,
        "premium_ratio": 12 / 31,
        "discount_ratio": 9 / 31,
    }


@pytest.mark.parametrize(
    "case",
    [
        "units",
        "missing",
        "duplicate",
        "rank",
        "price",
        "close",
        "adjusted",
        "bar",
        "aggregate",
        "scale",
        "different_total",
        "old_split",
        "duplicate_day",
    ],
)
def test_incomplete_or_disputed_day_cannot_contribute_any_split(tmp_path, case):
    bars, trades, totals = _block_inputs()
    if case == "units":
        trades.loc[2, "_unit_version"] = None
    elif case == "missing":
        trades = trades.iloc[:2]
    elif case == "duplicate":
        trades.loc[1, "rank"] = 1
    elif case == "rank":
        trades = trades.drop(columns="rank")
    elif case == "price":
        trades.loc[2, "price"] = float("inf")
    elif case == "close":
        trades["close"] = [10.0, 10.0, 9.0]
    elif case == "adjusted":
        bars.loc[1, "adjust"] = "qfq"
    elif case == "bar":
        bars = pd.concat([bars, bars.iloc[:1]])
    elif case == "aggregate":
        trades["trade_count"] = [1, 2, 1]
    elif case == "scale":
        totals["_unit_version"] = "unknown"
    elif case == "different_total":
        totals["total_amount"] = 3100.01
    elif case == "old_split":
        totals["discount_ratio"] = 0.8
    else:
        totals = pd.concat([totals, totals], ignore_index=True)
    save(tmp_path, "stock_daily", bars)
    save(tmp_path, "block_trade", trades)
    evidence = reader(tmp_path).candidates("block_deal_summary", totals)
    assert len(evidence) == 4 and all(values.isna().all() for values, _ in evidence.values())


def test_no_ambiguous_target_across_shards(tmp_path):
    bars, trades, totals = _block_inputs()
    save(tmp_path, "stock_daily", bars)
    save(tmp_path, "block_trade", trades)
    holdings = pd.DataFrame({"symbol": ["600000.SH"], "date": DAY, "holding_shares": 1.0})
    for name, frame in (("north_holdings", holdings), ("block_deal_summary", totals)):
        save(tmp_path, name, frame)
        shard = tmp_path / "daily" / name
        shard.mkdir()
        frame.to_parquet(shard / "duplicate.parquet", index=False)
        evidence = reader(tmp_path).candidates(name, frame)
        assert all(values.isna().all() for values, _ in evidence.values())


def test_verified_quotes_writes_new_values_once_with_sources(tmp_path):
    from scripts.fulla_verified_fields import run

    bars, trades, totals = _block_inputs()
    holdings = bars[["symbol", "date"]].assign(holding_shares=100.0, hold_amount=[None, 987.0])
    save(tmp_path, "stock_daily", bars)
    save(tmp_path, "block_trade", trades)
    save(tmp_path, "north_holdings", holdings)
    save(tmp_path, "block_deal_summary", totals)
    reports = {r["table"]: r for r in run(tmp_path, "verified_quotes", DAY, DAY, None)}
    assert reports["north_holdings"]["filled"] == {"hold_amount": 1}
    assert reports["block_deal_summary"]["filled_values"] == 4
    saved = pd.read_parquet(tmp_path / "daily" / "north_holdings.parquet")
    assert saved.hold_amount.tolist() == [1000.0, 987.0]
    assert saved["_hold_amount_source"].notna().tolist() == [True, False]
    assert all(not r["replaced_files"] for r in run(tmp_path, "verified_quotes", DAY, DAY, None))
