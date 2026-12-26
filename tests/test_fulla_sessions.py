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


def test_archive_schema_gate_remains_strict_for_required_fields(monkeypatch):
    from qdata.data_quality.audit import _check_schema

    schema = {"total_assets": "float64", "notes_payable": "float64"}
    issues = []
    monkeypatch.setenv("QDATA_FULLA_SESSIONS", "1")
    _check_schema(issues, "financial_balance", "2025", set(), schema)
    assert [(i.check, i.severity) for i in issues] == [
        ("legacy_quarterly_coverage", "medium"),
        ("missing_columns", "high"),
    ]
    assert issues[1].before == ["total_assets"]
    monkeypatch.delenv("QDATA_FULLA_SESSIONS")
    issues = []
    _check_schema(issues, "financial_balance", "2025", {"total_assets"}, schema)
    assert issues[0].severity == "high"


@pytest.mark.parametrize("statistics", [True, False])
def test_mixed_quarter_and_day_shards_use_actual_dates(tmp_path, statistics):
    from qdata.data_quality._layout import extract_date_range

    for year in range(2006, 2027):
        pd.DataFrame({"date": [date(year, 12, 18)]}).to_parquet(tmp_path / f"{year}_Q4.parquet")
    pd.DataFrame({"date": [date(2026, 12, 24), date(2026, 12, 25)]}).to_parquet(
        tmp_path / "2026_12_25.parquet", write_statistics=statistics, row_group_size=1
    )
    assert extract_date_range(tmp_path) == (date(2006, 12, 18), date(2026, 12, 25), 22)
