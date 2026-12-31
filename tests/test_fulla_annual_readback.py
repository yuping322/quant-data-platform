from datetime import date
from types import SimpleNamespace

import pandas as pd
import pytest

from qdata.api import DataQuery, ResultStatus, open_client
from scripts import fulla_snapshot
from scripts.fulla_backfill import _annual_readback


def _snapshot(root):
    source = root / "market_data"
    (source / "quarterly").mkdir(parents=True)
    (source / "daily").mkdir()
    reports = [date(2024, 12, 31), date(2025, 9, 30), date(2025, 9, 30)]
    filed = [date(2025, 1, 3), date(2025, 11, 7), date(2026, 1, 8)]
    pd.DataFrame(
        {"symbol": "000001.SZ", "report_date": reports, "pub_date": filed, "num_shareholders": [10, 12, 13]}
    ).to_parquet(source / "quarterly/shareholder.parquet", index=False)
    pd.DataFrame(
        {"date": reports, "fund_code": ["X", "X", "Y"], "ann_date": filed, "unit_nav": [1.0, 1.1, 1.2]}
    ).to_parquet(source / "daily/fund_nav.parquet", index=False)
    sid = fulla_snapshot.build(root, source, minimum=2)
    return open_client(root, snapshot=sid), sid


def test_readback_uses_report_year_and_preserves_revisions(tmp_path):
    reader, sid = _snapshot(tmp_path)
    calls = []

    def query(q):
        calls.append(q)
        return reader.query(q)

    ro = SimpleNamespace(store=reader.store, catalog=reader.catalog, query=query)
    for name in ["shareholder", "fund_nav"]:
        assert _annual_readback(ro, sid, name, 3) == {"2024": 1, "2025": 2}
    assert len(calls) == 4
    assert all(q.all_revisions and q.start[:4] == q.end[:4] for q in calls)
    assert all(q.start == q.end for q in calls if q.dataset == "fund_nav")
    with pytest.raises(ValueError, match="row mismatch"):
        _annual_readback(ro, sid, "shareholder", 4)


@pytest.mark.parametrize("name", ["shareholder", "fund_nav"])
def test_failed_annual_read_is_fatal(tmp_path, name):
    reader, sid = _snapshot(tmp_path)
    broken = SimpleNamespace(status=ResultStatus.PARTIAL, data=pd.DataFrame())
    ro = SimpleNamespace(catalog=reader.catalog, store=reader.store, query=lambda query: broken)
    with pytest.raises(ValueError, match="readback failed"):
        _annual_readback(ro, sid, name, 3)


def test_undated_partition_falls_back_to_unsliced_query():
    parts = [{"partition_value": "2026"}, {"partition_value": "all"}]
    ro = SimpleNamespace(catalog=SimpleNamespace(snapshot_partitions=lambda sid, name: parts))
    assert _annual_readback(ro, "snap", "shareholder", 14) is None


def test_day_projection_normalizes_timezone_before_dedup(tmp_path):
    from qdata.contracts import DEFAULT_CONTRACTS

    reader, _ = _snapshot(tmp_path)
    frame = pd.DataFrame(
        {
            "date": pd.to_datetime(
                [
                    "2025-12-31T15:00:00Z",
                    "2025-12-31T16:00:00Z",
                    "2025-12-31T16:00:00Z",
                    "2025-12-31T16:30:00Z",
                    None,
                ]
            )
        }
    )
    assert reader._observed_dates(frame, DataQuery("fund_nav"), DEFAULT_CONTRACTS.get("fund_nav")) == (
        "2025-12-31",
        "2026-01-01",
    )
