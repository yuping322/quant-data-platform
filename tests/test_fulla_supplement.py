from datetime import date
from pathlib import Path

import pandas as pd
import pytest
import yaml

from scripts import fulla_coverage as cache
from scripts import fulla_cycle as cycle
from scripts import fulla_derived as derived
from scripts import fulla_supplement as extra
from scripts.fulla_sessions import sessions


def test_unambiguous_provider_revision_only():
    f = pd.DataFrame(
        {
            "symbol": ["a", "a", "b", "b", "c", "c", "d"],
            "x": [1, 2, 4, 5, 7, 7, 3],
            "_revision_flag": ["0", "1", "1", "1", None, "0", "0"],
        }
    )
    rows, held, n = cycle.resolve_revisions(f, ["symbol"])
    assert rows.set_index("symbol").x.to_dict() == {"a": 2, "c": 7, "d": 3}
    assert list(held.x) == [4, 5] and n == 1
    assert "_revision_flag" not in rows
    assert len(cycle.resolve_revisions(f.drop(columns="_revision_flag"), ["symbol"])[1]) == 4


def test_legacy_single_file_and_new_shards(tmp_path):
    folder = tmp_path / "macro"
    folder.mkdir()
    old = folder / "shibor_rate.parquet"
    pd.DataFrame({"date": [date(2026, 12, 23)], "shibor_1m": [1.0]}).to_parquet(old)
    before = old.read_bytes()
    new = pd.DataFrame(
        {"date": ["20261223", "20261224", "20261225", "20261225"], "shibor_1m": [9.0, 2.0, 3.0, 4.0]}
    )
    result = cache.append(tmp_path, "shibor_rate", new, "test")
    assert result["held"] == 2 and result["added"] == 1
    assert cache.append(tmp_path, "shibor_rate", new, "test")["added"] == 0
    assert old.read_bytes() == before
    assert cache.max_day(tmp_path, "shibor_rate", "date") == date(2026, 12, 24)
    with pytest.raises(ValueError):
        cache.append(tmp_path, "shibor_rate", new.assign(date="invalid"), "test")


def test_no_incomplete_period():
    days = pd.bdate_range("2026-12-14", "2026-12-30")
    prices = pd.DataFrame(
        {
            "date": days[1:-1],
            "open": 1.0,
            "close": 3.0,
            "high": 4.0,
            "low": 0.5,
            "amount": 6.0,
            "volume": 2.0,
            "adjust": "none",
            "symbol": "a",
        }
    )
    bars = derived.periods(prices, days, date(2026, 12, 29), "symbol", "W-FRI")
    assert bars.date.tolist() == [pd.Timestamp("2026-12-25")]
    assert bars.volume.tolist() == [10.0]


def test_calendar_extension_and_pagination_protection(tmp_path):
    (tmp_path / "meta").mkdir()
    pd.DataFrame({"date": [date(2026, 12, 24)], "is_trading_day": [True]}).to_parquet(
        tmp_path / "meta/trading_calendar.parquet"
    )

    def query(api, **kwargs):
        if api == "trade_cal":
            return pd.DataFrame({"cal_date": ["20261225", "20261226"], "is_open": [1, 0]})
        return pd.DataFrame({"id": range(1000)})

    f = extra.Refresh(tmp_path, date(2026, 12, 24), date(2026, 12, 25), 3, query)
    data, src = f.inputs("trading_calendar")
    cache.append(tmp_path, "trading_calendar", data, src)
    assert sessions(tmp_path, date(2026, 12, 26), None) == ["2026-12-24", "2026-12-25"]
    with pytest.raises(ValueError, match="pagination"):
        f.pages("other")


def test_coverage_classifies_stale_and_missing(tmp_path):
    cache.append(tmp_path, "shibor_rate", pd.DataFrame({"date": ["20260201"], "shibor_1m": [2.0]}), "test")
    report = cache.coverage(tmp_path, {"through": "2026-12-25"}, {}, {}, {"shibor_rate": 1})
    assert len(report) == 115 and len(cache.LEGACY) == 21
    assert report["shibor_rate"]["freshness"] == "stale"
    assert report["stock_daily"]["state"] == "not_cached"


def test_trial_cannot_publish():
    p = Path(__file__).parents[1] / ".github/workflows/fulla-trial.yml"
    assert yaml.safe_load(p.read_text())["permissions"] == {"contents": "read"}
    assert 'rclone copy "$LAKE/market_data" "$RUNNER_TEMP/' in p.read_text()
    assert "rclone sync" not in p.read_text()
