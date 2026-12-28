"""Minimal reproduction tests for Round 3 deep red-team audit (N10-N18)."""

from __future__ import annotations

import datetime as dt
import json
import os
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow.parquet as pq
import pytest

from qdata.api.client import DataClient
from qdata.ingestion.raw import RawArtifactStore
from qdata.providers.macro import expand_monthly_valuation_to_daily
from qdata.providers.merge import _differs
from qdata.providers.tushare import _iso_date_series
from qdata.storage._lock import FileLock
from qdata.storage._parquet import write_atomic_parquet
from qdata.transforms.adjustment import apply_adjustment, factor_anchor
from qdata.transforms.pit import as_of


def test_n10_adjustment_ignores_inf_factors_and_no_combine_first_warning() -> None:
    """N10: +inf adj_factor and pre-factor anchor must not emit warnings or corrupt prices."""
    prices = pd.DataFrame(
        {
            "instrument_id": ["000001.SZ", "000001.SZ"],
            "date": [20260105, 20260106],
            "close": [10.0, 20.0],
        }
    )
    factors = pd.DataFrame(
        {
            "instrument_id": ["000001.SZ", "000001.SZ", "000001.SZ"],
            "date": [20260105, 20260106, 20260107],
            "adj_factor": [1.0, 2.0, float("inf")],
        }
    )
    assert factor_anchor(factors, "qfq") == "2026-01-07"
    # Anchor before all factors exercises empty on_or_before fallback without FutureWarning.
    adjusted, used_anchor = apply_adjustment(
        prices, factors, "qfq", anchor_date="2025-12-31"
    )
    assert used_anchor == "2025-12-31"
    assert np.isfinite(adjusted["close"].to_numpy()).all()
    assert adjusted["close"].tolist() == pytest.approx([10.0, 40.0])

    # Anchor at 2026-01-07 must ignore +inf factor and use last finite positive factor (2.0).
    adjusted_latest, _ = apply_adjustment(
        prices, factors, "qfq", anchor_date="2026-01-07"
    )
    assert adjusted_latest["close"].tolist() == pytest.approx([5.0, 20.0])


def test_n11_merge_differs_detects_inf_conflicts_without_warning() -> None:
    """N11: _differs must detect +inf/-inf and inf-vs-finite conflicts without RuntimeWarning."""
    left = pd.Series([1.0, float("inf"), float("inf"), float("-inf"), float("inf")])
    right = pd.Series([1.0, float("inf"), float("-inf"), 10.0, 5.0])
    diff = _differs(left, right, tolerance=1e-4)
    assert diff.tolist() == [False, False, True, True, True]


def test_n12_file_lock_does_not_truncate_active_holder_pid(tmp_path: Path) -> None:
    """N12: Contended FileLock.acquire must not truncate lock file before acquiring lock."""
    lock_path = tmp_path / "canonical.lock"
    holder = FileLock(lock_path, timeout=0.1)
    assert holder.acquire() is True
    try:
        expected_pid = str(os.getpid())
        assert lock_path.read_text(encoding="utf-8") == expected_pid

        contender = FileLock(lock_path, timeout=0.05)
        assert contender.acquire() is False
        # Active holder's PID must remain intact after failed contention.
        assert lock_path.read_text(encoding="utf-8") == expected_pid
    finally:
        holder.release()


def test_n13_raw_artifact_gc_handles_naive_now_and_z_suffix(tmp_path: Path) -> None:
    """N13: RawArtifactStore.gc must normalize naive now and Z-suffixed observed_at."""
    store = RawArtifactStore(tmp_path / "raw")
    artifact_dir = (
        store.root / "source=tushare" / "dataset=daily" / "request_id=req1"
    )
    artifact_dir.mkdir(parents=True, exist_ok=True)
    data_path = artifact_dir / "attempt=1.json.gz"
    data_path.write_bytes(b"old-bytes")
    manifest_path = artifact_dir / "attempt=1.manifest.json"
    manifest_path.write_text(
        json.dumps(
            {
                "artifact_id": "art1",
                "observed_at": "2025-01-01T00:00:00Z",
                "path": str(data_path),
            }
        ),
        encoding="utf-8",
    )

    removed = store.gc(now=dt.datetime(2026, 6, 1, 0, 0, 0), retention_days=90)
    assert str(manifest_path) in removed
    assert str(data_path) in removed
    assert not manifest_path.exists()
    assert not data_path.exists()


def test_n14_pit_as_of_handles_integer_yyyymmdd_and_rejects_nat_knowledge_time() -> None:
    """N14: Integer YYYYMMDD available_at must not parse as 1970 epoch nanoseconds."""
    frame = pd.DataFrame(
        {
            "symbol": ["000001.SZ", "000001.SZ"],
            "ann_date": [20260401, 20260830],
            "net_profit": [100.0, 200.0],
        }
    )
    # Without fix, 20260830 parsed as 1970-01-01 and leaked future net_profit=200.0!
    sliced = as_of(
        frame,
        "2026-05-01",
        available_at="ann_date",
        business_key=("symbol",),
    )
    assert len(sliced) == 1
    assert sliced["net_profit"].iloc[0] == 100.0

    # Integer knowledge_time is also handled cleanly.
    sliced_int = as_of(
        frame,
        20260501,
        available_at="ann_date",
        business_key=("symbol",),
    )
    assert len(sliced_int) == 1
    assert sliced_int["net_profit"].iloc[0] == 100.0

    # Invalid knowledge_time raises ValueError instead of silently returning empty.
    with pytest.raises(ValueError, match="invalid knowledge_time"):
        as_of(frame, pd.NaT, available_at="ann_date")


def test_n15_write_atomic_parquet_preserves_integer_yyyymmdd_dates(tmp_path: Path) -> None:
    """N15: write_atomic_parquet must not coerce integer YYYYMMDD date columns to 1970-01-01."""
    target = tmp_path / "daily.parquet"
    df = pd.DataFrame({"date": [20260105, 20260106], "close": [10.0, 11.0]})
    write_atomic_parquet(df, target, schema={"date": "date", "close": "float64"})

    table = pq.read_table(target)
    dates = table.column("date").to_pylist()
    assert dates == [dt.date(2026, 1, 5), dt.date(2026, 1, 6)]

    # Mixed int + str object column must also parse accurately.
    target_mixed = tmp_path / "daily_mixed.parquet"
    df_mixed = pd.DataFrame(
        {"date": pd.Series([20260105, "2026-01-06"], dtype=object), "close": [10.0, 11.0]}
    )
    write_atomic_parquet(df_mixed, target_mixed, schema={"date": "date", "close": "float64"})
    assert pq.read_table(target_mixed).column("date").to_pylist() == [
        dt.date(2026, 1, 5),
        dt.date(2026, 1, 6),
    ]


def test_n16_filter_instruments_does_not_match_nulls_as_none_or_nan() -> None:
    """N16: _filter_instruments must not match NaN/None rows against 'NONE'/'NAN'."""
    client = DataClient.__new__(DataClient)
    frame = pd.DataFrame(
        {
            "symbol": [None, np.nan, "000001.SZ"],
            "close": [1.0, 2.0, 3.0],
        }
    )
    out = client._filter_instruments(frame, ("NONE", "NAN"))
    assert out.empty


def test_n17_tushare_iso_date_series_handles_int_and_float_yyyymmdd() -> None:
    """N17: _iso_date_series must parse integer and nullable float YYYYMMDD properly."""
    int_s = pd.Series([20260105, 20260106], dtype="int64")
    assert _iso_date_series(int_s).tolist() == ["2026-01-05", "2026-01-06"]

    flt_s = pd.Series([20260105.0, np.nan], dtype="float64")
    res = _iso_date_series(flt_s)
    assert res.iloc[0] == "2026-01-05"
    assert pd.isna(res.iloc[1])


def test_n18_expand_monthly_valuation_to_daily_handles_zero_pe_and_bad_dates_without_warning() -> None:
    """N18: Zero/inf PE or malformed dates must not trigger RuntimeWarning or crash."""
    val_df = pd.DataFrame(
        {
            "date": ["2026-01-05", "2026-02-05", "not-a-date"],
            "index_code": ["000300.SH", "000300.SH", "000300.SH"],
            "pe_ttm": [0.0, 12.0, 15.0],
        }
    )
    price_df = pd.DataFrame(
        {
            "date": ["2026-01-05", "2026-02-05", "2026-02-06"],
            "etf_code": ["510300.SH", "510300.SH", "510300.SH"],
            "close": [4.0, 4.2, 4.41],
        }
    )
    out = expand_monthly_valuation_to_daily(val_df, price_df)
    assert not out.empty
    assert np.isfinite(out["pe_ttm"].to_numpy()).all()
    assert out["pe_ttm"].iloc[-1] == pytest.approx(12.6, rel=1e-4)
