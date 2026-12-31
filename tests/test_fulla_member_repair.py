from datetime import date

import pandas as pd
import pytest

from scripts.fulla_backfill import run_backfill
from scripts.fulla_coverage import read
from scripts.fulla_maintenance import run_maintenance
from scripts.fulla_snapshot import build, digest

DAY = date(2025, 3, 3)


def data(root):
    src = root / "market_data"
    daily = src / "daily"
    daily.mkdir(parents=True)
    meta = src / "meta"
    meta.mkdir()
    pd.DataFrame({"date": [DAY], "is_trading_day": True}).to_parquet(meta / "trading_calendar.parquet")
    pd.DataFrame({"symbol": ["920003.BJ"], "list_date": [date(2025, 4, 1)]}).to_parquet(
        meta / "stock_info.parquet"
    )
    bars = pd.DataFrame(
        {
            "symbol": ["600001.SH", "920002.BJ", "920003.BJ"],
            "date": DAY,
            "adjust": "none",
            "close": 10.0,
            "volume": 20000,
            "turnover_rate": [0.01, None, None],
        }
    )
    bars.to_parquet(daily / "stock_daily.parquet")
    known = bars.iloc[:1][["symbol", "date", "turnover_rate"]]
    known.assign(circ_mv=10000.0, turnover_rate_f=float("nan")).to_parquet(daily / "daily_basic.parquet")
    known.assign(pub_date=DAY, market_cap=1e8).to_parquet(daily / "stock_valuation.parquet")
    known.assign(net_inflow=1000.0).to_parquet(daily / "money_flow.parquet")
    return src


class Member:
    def __init__(self, bad=None):
        self.bad = bad
        self.calls = []

    def pages(self, api, ts_code, start_date, end_date, **kwargs):
        assert start_date == end_date == "20250303"
        self.calls.append((api, ts_code))
        if ts_code == "920003.BJ":
            return pd.DataFrame()
        raw = {"ts_code": [ts_code], "trade_date": "20250303"}
        if api == "moneyflow":
            if self.bad == "date":
                raw["trade_date"] = "20250305"
            for side in ("buy", "sell"):
                for size in ("sm", "md", "lg", "elg"):
                    raw[f"{side}_{size}_amount"] = 2.0 if side == "buy" else 1.0
            return pd.DataFrame(raw, index=[0]).assign(net_mf_amount=4.0, net_mf_vol=25.0)
        assert api == "daily_basic"
        frame = pd.DataFrame(raw).assign(
            close=10.0 if self.bad != "price" else 20.0,
            turnover_rate=1.0,
            turnover_rate_f=1.5,
            total_mv=12000.0,
            circ_mv=10000.0,
            float_share=1000.0,
            total_share=1200.0,
        )
        return pd.concat([frame, frame]) if self.bad == "duplicate" else frame


def test_members_queried_by_instrument_accurate_scopes_and_replay(tmp_path):
    source = data(tmp_path)
    build(tmp_path, source, minimum=6)

    def run(client):
        return run_backfill(
            tmp_path,
            client,
            tables=["member_repair"],
            start_year=2025,
            end_year=2025,
            start_date=DAY,
            end_date=DAY,
            observed=DAY,
            minimum_tables=6,
        )

    result = run(Member())
    assert result["publishable"]
    basic = read(source, "daily_basic").sort_values("symbol")
    assert basic.turnover_rate.tolist() == [0.01, 0.01]
    assert basic.turnover_rate_f.tolist() == [0.015, 0.015]
    assert read(source, "stock_daily").turnover_rate.notna().sum() == 2
    assert read(source, "stock_valuation").market_cap.max() == 120000000
    assert read(source, "money_flow").net_mf_volume_shares.max() == 2500
    assert all(i["unresolved"] == i["before_known_listing"] == 1 for i in result["results"])
    client = Member()
    assert run(client)["new_snapshot"] == result["new_snapshot"]
    assert client.calls == [("daily_basic", "920003.BJ"), ("moneyflow", "920003.BJ")]


@pytest.mark.parametrize("bad", ["date", "duplicate"])
def test_bad_members_refuse_whole_batch(tmp_path, bad):
    source = data(tmp_path)

    def hashes():
        return {p: digest(p) for p in source.rglob("*.parquet")}

    before = hashes()
    with pytest.raises(ValueError, match=r"ignored filter|ambiguous"):
        run_maintenance(source, "member_repair", DAY, DAY, Member(bad))
    assert hashes() == before


def test_member_close_mismatch_is_not_inferred(tmp_path):
    source = data(tmp_path)
    reports = run_maintenance(source, "member_repair", DAY, DAY, Member("price"))
    assert reports[0]["unresolved"] == reports[1]["unresolved"] == 2
    assert reports[0]["free_float_filled"] == 0
    assert reports[2]["added_rows"] == 1
    assert reports[3]["turnover_filled"] == 0
