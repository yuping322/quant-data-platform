import importlib.util
from datetime import date
from pathlib import Path
from types import SimpleNamespace

import pandas as pd
import pytest

spec = importlib.util.spec_from_file_location(
    "fulla", Path(__file__).parents[1] / "scripts/fulla_sessions.py"
)
fulla = importlib.util.module_from_spec(spec)
spec.loader.exec_module(fulla)


def test_calendar_excludes_holidays_and_weekends(tmp_path):
    from qdata.data.storage import StorageDataSource

    df = pd.DataFrame(
        {"date": pd.date_range("2026-12-18", periods=6), "is_trading_day": ["1", "1", "0", "0", "1", "1"]}
    )
    (tmp_path / "meta").mkdir()
    df.to_parquet(tmp_path / "meta/trading_calendar.parquet")
    assert fulla.sessions(tmp_path, date(2026, 12, 22), None) == ["2026-12-18", "2026-12-22"]
    source = SimpleNamespace(_manager=SimpleNamespace(read=lambda t: df))
    assert list(StorageDataSource.get_trading_calendar(source, count=2).day) == [22, 23]
    with pytest.raises(ValueError):
        fulla.sessions(tmp_path, date(2026, 12, 22), "2026-12-19")
    with pytest.raises(ValueError):
        fulla.sessions(tmp_path, date(2027, 1, 5), None)


def test_empty_batch_is_bounded(monkeypatch):
    calls = []
    monkeypatch.setattr(fulla.time, "sleep", lambda _: None)

    def daily(**kwargs):
        calls.append(kwargs)
        return pd.DataFrame()

    with pytest.raises(ValueError, match="empty"):
        fulla.batch(SimpleNamespace(daily=daily), "daily", "2026-12-21")
    assert calls == [{"trade_date": "20261221"}] * 3


def test_append_preserves_schema_and_history(tmp_path, monkeypatch):
    directory = tmp_path / "stock_daily"
    directory.mkdir()
    old = directory / "2026_12.parquet"
    df = pd.DataFrame(
        {
            "date": [date(2026, 12, 18)],
            "symbol": ["000001.SZ"],
            "adjust": ["none"],
            "amount": [1.0],
            "volume": [100.0],
            "amplitude": [5.0],
        }
    )
    df.to_parquet(old, index=False)
    before = old.read_bytes()
    raw = pd.DataFrame(
        {
            "ts_code": ["000001.SZ"],
            "amount": [2.0],
            "vol": [3.0],
            "high": [10.5],
            "low": [10.0],
            "pre_close": [10.0],
        }
    )
    d = "2026-12-21"
    frame = fulla.transform("stock_daily", raw, d, None)
    with pytest.raises(ValueError, match="incomplete"):
        fulla.write_shard(directory, old, d, frame)
    monkeypatch.setitem(fulla.MIN_ROWS, "stock_daily", 1)
    fulla.write_shard(directory, old, d, frame)
    with pytest.raises(ValueError, match="replace"):
        fulla.write_shard(directory, old, d, frame)
    counts, new = fulla.coverage(directory)
    assert counts == {"2026-12-18": 1, d: 1}
    assert old.read_bytes() == before
    row = pd.read_parquet(new).iloc[0]
    assert (row.adjust, row.amount, row.volume, row.amplitude) == ("none", 2000, 300, 5)
