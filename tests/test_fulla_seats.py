from datetime import date
from types import SimpleNamespace

import pandas as pd
import pytest

from scripts.fulla_coverage import read
from scripts.fulla_seats import NAME, backfill_seats

DAY = date(2026, 12, 1)


@pytest.mark.parametrize("tied", [True, False])
def test_legacy_seats_match_only_one_to_one(tmp_path, tied):
    folder = tmp_path / "market_data" / "event"
    folder.mkdir(parents=True)
    pd.DataFrame({"date": [DAY], "is_trading_day": [True]}).to_parquet(folder / "trading_calendar.parquet")
    old = pd.DataFrame(
        {
            "date": [DAY],
            "symbol": "A",
            "broker": "机构专用",
            "buy_amount": 12.0,
            "net_amount": 12.0,
            "legacy": "original",
        }
    )
    old.to_parquet(folder / f"{NAME}.parquet")
    raw = pd.DataFrame(
        {
            "trade_date": "20261201",
            "ts_code": ["A", "A", "B"],
            "exalter": "机构专用",
            "side": "0",
            "reason": ["R1", "R2", "R1"],
            "buy": [12, 12 if tied else 10, 1],
            "net_buy": [12, 12 if tied else 10, 1],
            "sell": 0,
        }
    )
    for i in range(2):
        client = SimpleNamespace(pages=lambda *a, i=i, **kw: raw if not i else raw.iloc[::-1])
        stats = backfill_seats(folder.parent, client, DAY, DAY)
        result = read(folder.parent, NAME)
        assert result.legacy.dropna().tolist() == ["original"]
        assert stats["added_rows"] == (0 if i else 1 if tied else 2)
        assert stats["restored_identities"] == int(not tied and not i)
        assert stats["conflicting_rows_held"] == (2 if tied else 0)
        if tied:
            assert (tmp_path / stats["review_file"]).exists()
            assert result.loc[result.symbol == "A", "reason"].isna().all()
        else:
            assert result.loc[result.legacy.notna(), "reason"].item() == "R1"


def test_seats_no_empty_session(tmp_path):
    folder = tmp_path / "meta"
    folder.mkdir()
    pd.DataFrame({"date": [DAY], "is_trading_day": [True]}).to_parquet(folder / "trading_calendar.parquet")
    client = SimpleNamespace(pages=lambda *a, **kw: pd.DataFrame())
    with pytest.raises(ValueError, match="Missing top_inst"):
        backfill_seats(tmp_path, client, DAY, DAY)
