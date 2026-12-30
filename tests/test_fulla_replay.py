"""Provider replay uses only the immutable snapshot and a disposable working copy."""

import hashlib
import json
import sys
from datetime import date
from pathlib import Path
from types import SimpleNamespace

import pandas as pd
import pytest

from scripts import fulla_replay as replay

CALENDAR = "meta/trading_calendar.parquet"
EXTENSION = "meta/trading_calendar/extra_" + "a" * 24 + ".parquet"


@pytest.mark.parametrize("fault", ["none", "checksum", "missing", "uncommitted", "wrong_snapshot"])
def test_download_uses_committed_inventory_including_calendar(monkeypatch, tmp_path, fault):
    sid = "snap_20261226003000_0123456789"
    paths = [CALENDAR, EXTENSION]
    for name in replay.fulla_sessions.APIS:
        paths.extend(f"daily/{name}/2026_12_{day}.parquet" for day in range(10, 18))
    for name in replay.WEEKLY_EXTRA_DATASETS:
        paths.append(f"quarterly/{name}/2026-12-17_abcd.parquet")
    paths.append("quarterly/financial_income/../../unknown.parquet")
    doc = {
        "snapshot_id": "different" if fault == "wrong_snapshot" else sid,
        "status": "PENDING" if fault == "uncommitted" else "COMMITTED",
        "partitions": [{}],
        "metadata": {"fulla_files": dict.fromkeys(paths, hashlib.sha256(b"published").hexdigest())},
    }
    root = tmp_path / "sample"

    def cat(command, **kwargs):
        assert command[:2] == ["rclone", "cat"]
        if command[2] == "lake/snapshots/CURRENT":
            return sid + "\n"
        assert command[2] == f"lake/snapshots/{sid}.json"
        return json.dumps(doc)

    def copy(command, **kwargs):
        assert command[:4] == ["rclone", "copy", "lake/market_data", str(root)]
        names = Path(command[command.index("--files-from") + 1]).read_text().splitlines()
        assert set(names) == {p for p in paths if ".." not in p and not p.endswith("_10.parquet")}
        for name in names:
            target = root / name
            target.parent.mkdir(parents=True, exist_ok=True)
            if fault == "missing" and name == EXTENSION:
                continue
            target.write_bytes(b"wrong" if fault == "checksum" and name == EXTENSION else b"published")

    monkeypatch.setattr(replay.subprocess, "check_output", cat)
    monkeypatch.setattr(replay.subprocess, "run", copy)
    if fault == "none":
        replay.download(root, "lake")
        assert (root / EXTENSION).is_file()
    else:
        with pytest.raises((ValueError, FileNotFoundError)):
            replay.download(root, "lake")


@pytest.mark.parametrize("fault", ["none", "different_keys", "disclosure_warning", "missing_gap"])
def test_replay_backfills_interior_gap_on_published_calendar(monkeypatch, tmp_path, fault):
    sessions = replay.fulla_sessions
    monkeypatch.setattr(sessions, "APIS", {"stock_daily": "daily", "north_money": "moneyflow_hsgt"})
    monkeypatch.setitem(sessions.MIN_ROWS, "stock_daily", 1)
    monkeypatch.setattr(sessions.time, "sleep", lambda _: None)
    monkeypatch.setenv("TUSHARE_TOKEN", "test")
    dates = pd.bdate_range("2024-12-24", periods=8).delete(-2)
    (tmp_path / EXTENSION).parent.mkdir(parents=True)
    for path, days in [(CALENDAR, dates[:-1]), (EXTENSION, dates[-1:])]:
        pd.DataFrame({"date": days, "is_trading_day": True}).to_parquet(tmp_path / path, index=False)
    for name in sessions.APIS:
        folder = tmp_path / "daily" / name
        folder.mkdir(parents=True)
        for day in dates if name == "stock_daily" else dates[:-1]:
            stock = {"symbol": "000001.SZ", "adjust": "none", "close": 10.0}
            fields = stock if name == "stock_daily" else {"north_net_inflow": 1.0}
            pd.DataFrame([{"date": day, **fields}]).to_parquet(
                folder / f"{day:%Y_%m_%d}.parquet", index=False
            )
    before = {p: p.read_bytes() for p in tmp_path.rglob("*.parquet")}
    calls = []

    def daily(trade_date):
        calls.append(trade_date)
        return pd.DataFrame(
            {
                "trade_date": [trade_date],
                "ts_code": ["000002.SZ" if fault == "different_keys" else "000001.SZ"],
                "vol": [1],
                "amount": [1.0],
                "high": [10.0],
                "low": [10.0],
                "pre_close": [10.0],
                "close": [10.0],
            }
        )

    def adj_factor(trade_date):
        return pd.DataFrame(
            {"trade_date": [trade_date] * 2, "ts_code": ["000001.SZ", "000002.SZ"], "adj_factor": [1, 1]}
        )

    def moneyflow_hsgt(trade_date):
        if trade_date == dates[-1].strftime("%Y%m%d"):
            return pd.DataFrame()
        return pd.DataFrame({"trade_date": [trade_date], "north_money": [1.0]})

    def weekly(source, through, days, provider):
        assert through == date(2025, 1, 2)
        return {"financial_income": {"warning": "unavailable"}} if fault == "disclosure_warning" else {}

    if fault == "missing_gap":
        update = sessions.update

        def skip_gap(*args, **kwargs):
            result = update(*args, **kwargs)
            result["tables"]["stock_daily"]["appended"].pop(dates[-3].date().isoformat())
            return result

        monkeypatch.setattr(sessions, "update", skip_gap)
    def daily_basic(trade_date):
        return pd.DataFrame({"trade_date": [trade_date], "ts_code": ["000001.SZ"], "turnover_rate": [5]})

    pro = SimpleNamespace(
        daily=daily, adj_factor=adj_factor, moneyflow_hsgt=moneyflow_hsgt, daily_basic=daily_basic
    )
    monkeypatch.setitem(sys.modules, "tushare", SimpleNamespace(pro_api=lambda *a, **kw: pro))
    monkeypatch.setattr(replay, "weekly", weekly)
    if fault == "none":
        replay.replay(tmp_path)
    else:
        with pytest.raises(ValueError, match=r"Different key set|unavailable|did not reproduce"):
            replay.replay(tmp_path)
    assert calls == [dates[-3].strftime("%Y%m%d"), dates[-1].strftime("%Y%m%d")]
    assert {p: p.read_bytes() for p in tmp_path.rglob("*.parquet")} == before
