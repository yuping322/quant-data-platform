from datetime import date
from types import SimpleNamespace

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from scripts import fulla_metrics, fulla_sessions
from scripts.fulla_coverage import read

DAY = date(2025, 2, 3)
RAW = "20250203"


def _file(source, name, **fields):
    folder = source / "daily" / name
    folder.mkdir(parents=True)
    path = folder / "2025.parquet"
    pd.DataFrame({"date": DAY, **fields}).to_parquet(path, index=False)
    return path


def test_metrics_enrich_idempotent_and_conservative(tmp_path):
    symbols = ["A", "B", "C"]
    _file(tmp_path, "daily_basic", symbol=symbols, turnover_rate=[0.05] * 3, turnover_rate_f=[0.01] * 3)
    _file(tmp_path, "stock_daily", symbol=symbols, close=[5, 2, 1], turnover_rate=[None, 0.02, None])
    _file(
        tmp_path,
        "stock_valuation",
        symbol=symbols,
        turnover_ratio=[5.0, 0.05, 99],
        pub_date=[None, date(2025, 2, 4), None],
        keep=["kept"] * 3,
    )
    _file(
        tmp_path, "block_trade", symbol=["A", "A"], price=[6.0, 5.5], volume=[10, 20000], amount=[60, 110000]
    )
    _file(tmp_path, "north_money", net_inflow=[5.0], north_net_inflow=[5.0])

    def raw(api, **kwargs):
        assert kwargs["start_date"] == kwargs["end_date"] == RAW
        if api == "block_trade":
            return pd.DataFrame(
                {"ts_code": "A", "trade_date": RAW, "vol": [2, 10], "amount": [11, 60], "price": [5.5, 6.0]}
            )
        assert api == "moneyflow_hsgt"
        return pd.DataFrame({"trade_date": [RAW], "north_money": [5]})

    client = SimpleNamespace(pages=raw)
    report = fulla_metrics.enrich_history(tmp_path, DAY, DAY, client)
    assert sum(r["converted_rows"] for r in report) == 3
    assert sum(r["unverified_unit_rows"] for r in report) == 1
    values = read(tmp_path, "stock_valuation")
    assert values.pub_date.tolist() == [DAY, date(2025, 2, 4), DAY]
    assert values.keep.tolist() == ["kept"] * 3
    assert values.turnover_ratio.tolist() == [0.05, 0.05, 99]
    assert pd.isna(values._unit_version.iloc[2])
    assert read(tmp_path, "stock_daily").turnover_rate.tolist() == [0.05, 0.02, 0.05]
    trades = read(tmp_path, "block_trade")
    assert trades.amount.tolist() == [600000, 110000]
    assert trades.volume.tolist() == [100000, 20000]
    assert trades.premium_rate.tolist() == pytest.approx([20.0, 10.0])
    assert read(tmp_path, "north_money").net_inflow.item() == 5e6
    before = {p: p.read_bytes() for p in tmp_path.rglob("*.parquet")}
    second = fulla_metrics.enrich_history(tmp_path, DAY, DAY, client)
    assert all(not r["replaced_files"] for r in second)
    assert all(p.read_bytes() == b for p, b in before.items())


def test_metrics_reject_wrong_reference_before_mutating(tmp_path):
    old = _file(tmp_path, "stock_valuation", symbol=["A"], pub_date=[None])
    _file(tmp_path, "north_money", net_inflow=[1.0])
    wrong = SimpleNamespace(pages=lambda *a, **kw: pd.DataFrame({"trade_date": ["20250101"]}))
    original = old.read_bytes()
    with pytest.raises(ValueError, match="reference dates"):
        fulla_metrics.enrich_history(tmp_path, DAY, DAY, wrong)
    assert old.read_bytes() == original


@pytest.mark.parametrize("missing", [False, True])
def test_shard_recovers_null_or_absent_contract_fields(tmp_path, missing, monkeypatch):
    monkeypatch.setitem(fulla_sessions.MIN_ROWS, "stock_valuation", 1)
    old = _file(
        tmp_path,
        "stock_valuation",
        symbol=["A"],
        turnover_ratio=[None],
        **({} if missing else {"pub_date": [None]}),
    )
    data = pd.DataFrame({"symbol": ["A"], "pub_date": [pd.Timestamp(DAY)], "turnover_ratio": [0.02]})
    fulla_sessions.write_shard(old.parent, old, DAY.isoformat(), data)
    shard = pq.read_table(old.parent / "2025_02_03.parquet")
    assert shard["pub_date"].type == pa.date32() and shard["pub_date"].to_pylist() == [DAY]
    assert shard["turnover_ratio"].to_pylist() == [0.02]


def test_normalize_block_and_connect():
    frame = pd.DataFrame({"ts_code": ["A"], "price": [9.0], "vol": [2], "amount": [18]})
    bars = pd.DataFrame({"ts_code": ["A"], "close": [10]})
    trade = fulla_sessions.transform("block_trade", frame, str(DAY), lambda *_: bars).iloc[0]
    assert trade.amount == 180000 and trade.volume == 20000
    assert trade.close == 10 and trade.premium_rate == pytest.approx(-10)
    flow = fulla_sessions.transform("north_money", pd.DataFrame({"north_money": [-1.5]}), str(DAY), None)
    assert flow.net_inflow.item() == -1500000
