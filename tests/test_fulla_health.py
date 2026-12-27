import io
from datetime import date

import pandas as pd
import pyarrow.parquet as pq
import pytest

from scripts.fulla_health import APIS, MIN_ROWS, verify_sessions


def sample(days):
    return pq.ParquetFile(io.BytesIO(pd.DataFrame({"date": days}).to_parquet(index=False)))


@pytest.mark.parametrize("fault", ["ok", "missing", "partial", "wrong_day", "expired", "north_missing"])
def test_independent_audit(fault):
    cal = pd.DataFrame(
        {"date": pd.date_range("2026-12-18", periods=8 if fault == "expired" else 18), "is_trading_day": True}
    )
    ref = date(2026, 12, 28)
    names = {"meta/trading_calendar.parquet": pq.ParquetFile(io.BytesIO(cal.to_parquet(index=False)))}
    for name in APIS:
        day = "2026_12_24" if name in ("margin_trading", "north_money") else "2026_12_25"
        absent = {"missing": "stock_daily", "north_missing": "north_money"}
        if absent.get(fault) == name:
            continue
        n = MIN_ROWS.get(name, 1)
        if fault == "partial" and name == "etf_hist":
            n -= 1
        value = "2026-12-23" if fault == "wrong_day" and name == "stock_daily" else day.replace("_", "-")
        names[f"daily/{name}/{day}.parquet"] = sample([value] * n)

    def reader(lake, hashes, paths):
        return [(p, names[p]) for p in paths]

    args = ("unused", {"metadata": {"fulla_files": names}}, ref, reader)
    if fault != "ok":
        with pytest.raises(ValueError):
            verify_sessions(*args)
    else:
        assert len(verify_sessions(*args)) == 15
