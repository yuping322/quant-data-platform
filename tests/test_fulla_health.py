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


@pytest.mark.parametrize(
    "fault", ["ok", "wrong_id", "partial", "wrong_year", "duplicate", "unsafe", "missing", "empty_table"]
)
def test_v2_payload_matches_source(fault):
    from scripts.fulla_health import verify_canonical

    version = "v_" + "a" * 24
    days = dict.fromkeys(APIS, "2026-12-25")
    counts = dict.fromkeys(APIS, 2)
    parts = [
        {
            "dataset": name,
            "partition_value": "2026",
            "version_id": version,
            "path": f"canonical/dataset={name}/partition=2026/version={version}",
        }
        for name in APIS
    ]
    doc = {"metadata": {"rows": counts.copy()}, "partitions": parts}
    if fault == "wrong_year":
        parts[0]["partition_value"] = "2025"
    if fault == "duplicate":
        parts.append(parts[0])
    if fault == "unsafe":
        parts[0]["path"] = "../file"
    if fault == "empty_table":
        doc["metadata"]["rows"]["stock_daily"] = 0

    def reader(lake, paths):
        for path in paths:
            if fault == "missing":
                continue
            yield (
                path,
                "wrong" if fault == "wrong_id" else version,
                sample(["2026-12-25"] * (1 if fault == "partial" else 2)),
            )

    if fault != "ok":
        with pytest.raises(ValueError):
            verify_canonical("test", doc, days, counts, reader)
    else:
        verify_canonical("test", doc, days, counts, reader)


@pytest.mark.parametrize("hour,expected", [(15, date(2026, 12, 31)), (16, date(2027, 1, 1))])
def test_inspect_uses_same_shanghai_cutoff_as_release(monkeypatch, hour, expected):
    from datetime import datetime
    from types import SimpleNamespace

    from scripts import fulla_health as health

    def verify(lake, doc, cutoff, *, counts):
        assert cutoff == expected
        raise RuntimeError("cutoff verified")

    monkeypatch.setattr(
        health, "datetime", SimpleNamespace(now=lambda tz: datetime(2026, 12, 31, hour, tzinfo=tz))
    )
    monkeypatch.setattr(health, "verify_sessions", verify)
    with pytest.raises(RuntimeError, match="cutoff verified"):
        health.inspect_published("lake", {})
