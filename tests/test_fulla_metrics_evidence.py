from datetime import date
from types import SimpleNamespace

import numpy as np
import pandas as pd
import pytest

from scripts.fulla_metrics import enrich_history
from scripts.fulla_sessions import UNIT_VERSION
from scripts.fulla_snapshot import digest

DAY = date(2025, 2, 3)
RAW = "20250203"


def shard(source, name, **data):
    path = source / "daily" / name / "2025.parquet"
    path.parent.mkdir(parents=True)
    pd.DataFrame({"date": DAY, **data}).to_parquet(path, index=False)
    return path


def hashes(source):
    return {path: digest(path) for path in source.rglob("*.parquet")}


def run(source, pages, stop=DAY):
    reports = enrich_history(source, DAY, stop, SimpleNamespace(pages=pages))
    for info in reports:
        assert sum(info["unit_unverified_reasons"].values()) == info["unverified_unit_rows"]
        assert sum(info["unit_unverified_by_year"].values()) == info["unverified_unit_rows"]
        assert sum(info["unit_evidence_counts"].values()) == info["unit_verified_rows"]
    return reports[-1]


def test_valuation_missing_source_only_rechecked_with_dated_price_and_capitalization(tmp_path):
    symbols = [f"60000{i}.SH" for i in range(8)]
    shard(tmp_path, "daily_basic", symbol=symbols[:2], turnover_rate=[0.05, 0.03])
    shard(tmp_path, "stock_daily", symbol=symbols, close=10.0, adjust=["none"] * 6 + ["qfq", "none"])
    path = shard(
        tmp_path,
        "stock_valuation",
        symbol=symbols,
        turnover_ratio=[5, 5, 5, 5, 5, 0.05, 5, 5],
        market_cap=[1e8] * 7 + [None],
        circulating_shares=8e6,
    )
    calls = []

    def pages(api, ts_code, start_date, end_date, **kwargs):
        assert api == "daily_basic" and start_date == end_date == RAW
        calls.append(ts_code)
        return pd.DataFrame(
            {
                "ts_code": [ts_code],
                "trade_date": RAW,
                "turnover_rate": 5.0,
                "close": 11.0 if ts_code == symbols[3] else 10.0,
                "total_mv": 10000.0,
                "float_share": 700 if ts_code == symbols[4] else 800,
            }
        )

    info = run(tmp_path, pages)
    assert calls == symbols[2:6]
    assert info["unit_evidence_counts"] == {"daily_basic": 1, "daily_basic_recheck": 2}
    assert info["converted_rows"] == 2
    assert info["unit_unverified_reasons"] == {
        "value_conflict": 1,
        "missing_unadjusted_close": 1,
        "missing_valuation_context": 1,
        "valuation_context_conflict": 2,
    }
    rows = pd.read_parquet(path)
    assert rows.turnover_ratio.tolist() == [0.05, 5, 0.05, 5, 5, 0.05, 5, 5]
    assert rows._unit_version.notna().tolist() == [True, False, True, False, False, True, False, False]
    before = hashes(tmp_path)
    calls.clear()
    assert run(tmp_path, pages)["unit_verified_rows"] == 0
    assert calls == symbols[3:5]
    assert hashes(tmp_path) == before


@pytest.mark.parametrize("bad", ["wrong_code", "wrong_date", "duplicate"])
def test_valuation_no_cross_key_repair(tmp_path, bad):
    code = "000001.SZ"
    shard(tmp_path, "stock_daily", symbol=[code], close=5.0, adjust="none")
    path = shard(tmp_path, "stock_valuation", symbol=[code], turnover_ratio=5.0, market_cap=1e8, pub_date=DAY)
    raw = pd.DataFrame(
        {
            "ts_code": ["600000.SH" if bad == "wrong_code" else code],
            "trade_date": "20250204" if bad == "wrong_date" else RAW,
            "close": 5.0,
            "turnover_rate": 5.0,
            "total_mv": 10000.0,
        }
    )
    if bad == "duplicate":
        raw = pd.concat([raw, raw])
    before = digest(path)
    info = run(tmp_path, lambda *_, **kw: raw)
    assert info["unit_unverified_reasons"] == {"invalid_security_response": 1}
    assert digest(path) == before


def test_block_directional_seats_units_and_conflicts(tmp_path):
    symbols = list("ABCDEFGHIJKL")
    buyer = "Institution (1)"
    path = shard(
        tmp_path,
        "block_trade",
        symbol=symbols,
        price=5.0,
        trade_count=[1] * 10 + [2, 1],
        buyer_broker=[
            "  " + buyer,
            "Institution \uff081\uff09",
            None,
            "S",
            buyer,
            buyer,
            "Institution (2)",
            buyer,
            buyer,
            buyer,
            buyer,
            " " + buyer,
        ],
        seller_broker=["S", "S", "S", buyer] + ["S"] * 8,
        buyer=[None, None, buyer, None, "other"] + [None] * 7,
        volume=[2, 2, 2, 2, 2, 20000, 2, 2, 2, 20000, 2, None],
        amount=[10.0] * 9 + [100000.0, 10.0, 10.0],
    )
    raw = pd.DataFrame(
        {
            "trade_date": RAW,
            "ts_code": list("ABCDEFGHJJIKL"),
            "price": 5.0,
            "vol": 2.0,
            "amount": 10.0,
            "buyer": buyer,
            "seller": "S",
        }
    )
    raw.loc[raw.ts_code.eq("H"), "price"] = 5.00000001
    raw.loc[raw.ts_code.eq("I"), "amount"] = 11.0
    raw.loc[9, ["vol", "amount"]] = [20000, 100000]
    info = run(tmp_path, lambda *_, **kw: raw)
    assert info["unit_evidence_counts"] == {"block_trade_exact_representation": 3}
    assert info["unit_unverified_reasons"] == {
        "seat_mismatch": 2,
        "conflicting_trade_identity": 2,
        "mixed_scales": 1,
        "price_mismatch": 1,
        "value_conflict": 1,
        "ambiguous_scale": 1,
        "missing_trade_context": 1,
    }
    data = pd.read_parquet(path)
    assert data.amount.tolist() == [100000] * 3 + [10] * 6 + [100000, 10, 10]
    assert data.volume.iloc[:3].eq(20000).all()
    assert data._unit_version.iloc[:3].eq(UNIT_VERSION).all() and data._unit_version.iloc[3:].isna().all()
    before = digest(path)
    run(tmp_path, lambda *_, **kw: raw.iloc[::-1])
    assert digest(path) == before


@pytest.mark.parametrize(("dtype", "verified"), [("float32", 1), ("float64", 0)])
def test_block_price_must_match_at_original_physical_precision(tmp_path, dtype, verified):
    path = shard(
        tmp_path,
        "block_trade",
        symbol=["A", "B"],
        price=np.array([np.float32(5.11)] * 2, dtype=dtype),
        volume=[2.0, 2.0],
        amount=[10.22, 10.22],
        buyer_broker="B",
        seller_broker="S",
    )
    raw = pd.DataFrame(
        {
            "trade_date": RAW,
            "ts_code": ["A", "B"],
            "price": [5.11, 5.11001],
            "vol": 2.0,
            "amount": 10.22,
            "buyer": "B",
            "seller": "S",
        }
    )
    info = run(tmp_path, lambda *_, **kw: raw)
    assert info["converted_rows"] == verified
    assert pd.read_parquet(path).volume.tolist() == [20000 if verified else 2, 2]


def test_connect_session_retry_avoids_withheld_fields_zeros_and_conflicts(tmp_path):
    dates = pd.date_range(DAY, periods=7)
    path = shard(
        tmp_path,
        "north_money",
        date=dates,
        net_inflow=[1.0, 2.0, 3.0, 4.0, 0.0, None, 7.0],
        north_net_inflow=[1.0, 2.0, 3.0, 5.0, 0.0, None, 7.0],
    )
    calls = []

    def pages(api, **params):
        assert api == "moneyflow_hsgt"
        if "trade_date" in params:
            calls.append(params["trade_date"])
            if params["trade_date"] == "20250204":
                return pd.DataFrame({"trade_date": ["20250204"], "north_money": 2.0})
            return pd.DataFrame()
        return pd.DataFrame(
            {"trade_date": [RAW, "20250205", "20250206", "20250207"], "north_money": [1.0, None, 4.0, 0.0]}
        )

    info = run(tmp_path, pages, dates[-1].date())
    assert calls == ["20250204", "20250209"]
    assert info["unit_evidence_counts"] == {"moneyflow_hsgt": 1, "moneyflow_hsgt_recheck": 1}
    assert info["unit_unverified_by_year"] == {"2025": 4}
    assert info["unit_unverified_reasons"] == {
        "missing_source_session": 1,
        "missing_source_value": 1,
        "value_conflict": 1,
        "ambiguous_scale": 1,
    }
    result = pd.read_parquet(path)
    assert result.net_inflow.iloc[:5].tolist() == [1e6, 2e6, 3, 4, 0]
    assert pd.isna(result.net_inflow.iloc[5])
    assert result._unit_version.iloc[2:].isna().all()
    before = digest(path)
    calls.clear()
    assert run(tmp_path, pages, dates[-1].date())["unit_verified_rows"] == 0
    assert calls == ["20250209"] and digest(path) == before


def test_connect_retry_rejects_wrong_session_before_any_changes(tmp_path):
    shard(tmp_path, "stock_valuation", symbol=["A"], pub_date=None)
    shard(tmp_path, "north_money", net_inflow=[1.0])
    before = hashes(tmp_path)

    def pages(api, **kwargs):
        if "trade_date" in kwargs:
            return pd.DataFrame({"trade_date": ["20250204"], "north_money": 1.0})
        return pd.DataFrame()

    with pytest.raises(ValueError, match="Unexpected Connect session"):
        run(tmp_path, pages)
    assert hashes(tmp_path) == before


def test_recheck_does_not_override_daily_rate_or_inconsistent_trade(tmp_path):
    code = "600001.SH"
    shard(tmp_path, "stock_daily", symbol=[code], adjust="none", close=5.0, turnover_rate=0.02)
    shard(tmp_path, "stock_valuation", symbol=[code], pub_date=DAY, turnover_ratio=5.0, market_cap=1e8)
    shard(
        tmp_path,
        "block_trade",
        symbol=[code],
        buyer_broker=" Buyer ",
        seller_broker="Seller",
        price=5.0,
        volume=2.0,
        amount=1000.0,
        close=5.0,
        premium_rate=0.0,
    )

    def pages(api, **kwargs):
        raw = pd.DataFrame({"ts_code": [code], "trade_date": RAW})
        if api == "daily_basic":
            return raw.assign(total_mv=10000, close=5.0, turnover_rate=5.0)
        assert api == "block_trade"
        return raw.assign(buyer="Buyer", seller="Seller", price=5.0, vol=2.0, amount=1000.0)

    before = hashes(tmp_path)
    reports = enrich_history(tmp_path, DAY, DAY, SimpleNamespace(pages=pages))
    assert reports[1]["unit_unverified_reasons"] == {"valuation_context_conflict": 1}
    assert reports[2]["unit_unverified_reasons"] == {"trade_value_conflict": 1}
    assert hashes(tmp_path) == before
