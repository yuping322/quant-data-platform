"""Minimal reproduction tests for Round 4 deep red-team audit (N19-N25)."""

from __future__ import annotations

import json
import shutil
from pathlib import Path
from typing import Any

import pandas as pd
import pytest

from qdata.api.client import DataClient, _day, _mask
from qdata.api.coverage import _as_day
from qdata.api.models import DataQuery, UnknownFieldError
from qdata.catalog.catalog import Catalog
from qdata.migration.legacy import MIGRATION_STATE_FILENAME, migrate_legacy
from qdata.providers.tushare_etf import TushareETFProvider
from qdata.quality.rules import check_frame_value_sanity
from qdata.storage.canonical import CanonicalStore
from qdata.transforms.adjustment import apply_adjustment


def test_n19_tushare_etf_nav_premium_handles_zero_and_inf_without_warning() -> None:
    """N19: unit_nav=0 or +inf must not emit RuntimeWarning or yield bogus -1.0."""
    class _FakeClient:
        def query(self, api_name: str, **params: Any) -> pd.DataFrame:
            assert api_name == "fund_nav"
            return pd.DataFrame(
                {
                    "ts_code": ["510300.SH", "510300.SH", "510300.SH"],
                    "nav_date": ["20260105", "20260106", "20260107"],
                    "ann_date": ["20260105", "20260106", "20260107"],
                    "unit_nav": [0.0, float("inf"), 4.0],
                    "accum_nav": [1.0, 2.0, 4.5],
                }
            )

    provider = TushareETFProvider(client=_FakeClient())  # type: ignore[arg-type]
    px = pd.DataFrame(
        {
            "etf_code": ["510300.SH", "510300.SH", "510300.SH"],
            "date": ["2026-01-05", "2026-01-06", "2026-01-07"],
            "close": [4.0, 4.0, 4.2],
        }
    )
    out = provider._fetch_etf_nav_premium(
        ["510300.SH"], "20260105", "20260107", existing_prices=px
    )
    assert pd.isna(out.loc[0, "premium_rate"])
    assert pd.isna(out.loc[1, "premium_rate"])
    assert out.loc[2, "premium_rate"] == pytest.approx(0.05, rel=1e-6)


def test_n20_quality_rules_etf_split_check_no_zero_or_inf_warning() -> None:
    """N20: etf_hist split check must not divide by zero or inf before masking."""
    df = pd.DataFrame(
        {
            "etf_code": ["510300.SH", "510300.SH", "510300.SH"],
            "date": ["2026-01-05", "2026-01-06", "2026-01-07"],
            "close": [0.0, float("inf"), 4.0],
            "pre_close": [4.0, 4.0, 4.0],
        }
    )
    issues = check_frame_value_sanity("etf_hist", df)
    assert all(i.code != "etf_missing_adj_factor_on_split" for i in issues)


def test_n22_catalog_rejects_traversal_snapshot_id_and_negative_limit(tmp_path: Path) -> None:
    """N22: snapshot_exists/_read_manifest reject traversal IDs; list_snapshots clamps limit."""
    root = tmp_path / "lake"
    cat = Catalog(root)
    assert cat.snapshot_exists("../etc/passwd") is False
    assert cat.snapshot_exists("a/b") is False
    assert cat.snapshot_exists("   ") is False
    assert cat._read_manifest("../outside") is None
    assert cat.list_snapshots(limit=-5) == []


def test_n23_canonical_write_version_recreates_deleted_staging_dir(tmp_path: Path) -> None:
    """N23: write_version must recreate staging dir under root instead of falling back to /tmp."""
    root = tmp_path / "lake"
    store = CanonicalStore(root)
    shutil.rmtree(store.staging)
    assert not store.staging.exists()

    df = pd.DataFrame({"symbol": ["000001.SZ"], "date": ["2026-01-05"], "close": [10.0]})
    meta = store.write_version("stock_daily", "2026-01-05", df)
    assert store.staging.exists()
    assert store.is_complete(meta["path"])


def test_n24_migrate_legacy_does_not_persist_state_for_rejected_files(tmp_path: Path) -> None:
    """N24: Incremental migrate_legacy must not mark quarantined/rejected files as completed."""
    src = tmp_path / "legacy" / "daily" / "stock_daily"
    src.mkdir(parents=True)
    # Missing required 'adjust' values -> fails contract_gate and gets quarantined.
    bad_df = pd.DataFrame(
        {
            "symbol": ["000001.SZ"],
            "date": ["2026-01-05"],
            "close": [10.0],
            "adjust": [None],
        }
    )
    bad_file = src / "2026.parquet"
    bad_df.to_parquet(bad_file, index=False)

    dest = tmp_path / "lake"
    r1 = migrate_legacy(tmp_path / "legacy", dest, incremental=True)
    assert r1.quarantine
    state_path = dest / "catalog" / MIGRATION_STATE_FILENAME
    state = json.loads(state_path.read_text(encoding="utf-8"))
    assert "daily/stock_daily/2026.parquet" not in state

    # Second run must NOT silently skip the rejected file.
    r2 = migrate_legacy(tmp_path / "legacy", dest, incremental=True)
    assert r2.skipped_files == 0
    assert r2.quarantine


def test_n25_client_etf_instruments_filter_reference_facade_nullable_mask_and_int_day(
    tmp_path: Path,
) -> None:
    """N25: DataClient supports etf_code/index_code, stock_info facade, pd.NA mask, int YYYYMMDD."""
    client = DataClient.__new__(DataClient)
    etf_df = pd.DataFrame(
        {
            "etf_code": ["510300.SH", "510500.SH"],
            "date": ["2026-01-05", "2026-01-05"],
            "close": [4.0, 6.0],
        }
    )
    filtered = client._filter_instruments(etf_df, ("510300.SH",))
    assert filtered["etf_code"].tolist() == ["510300.SH"]

    # apply_adjustment supports etf_code key matching.
    factors = pd.DataFrame(
        {
            "etf_code": ["510300.SH", "510300.SH"],
            "date": ["2026-01-05", "2026-01-06"],
            "adj_factor": [1.0, 2.0],
        }
    )
    adj_df, anchor = apply_adjustment(
        etf_df.iloc[:1], factors, "qfq", anchor_date="2026-01-06"
    )
    assert anchor == "2026-01-06"
    assert adj_df["close"].iloc[0] == pytest.approx(2.0)

    # Nullable Arrow/string/Int64 Series with pd.NA must not crash _mask().
    nullable_s = pd.Series(["a", pd.NA, "b"], dtype="string")
    m = _mask(nullable_s, "eq", "a")
    assert m.tolist() == [True, False, False]

    # Integer YYYYMMDD must not become 1970-01-01 in _day/_as_day.
    assert _day(20260105) == "2026-01-05"
    assert _as_day(20260105) == "2026-01-05"

    # reference.instruments maps to canonical 'stock_info' (not nonexistent 'stock_list')
    # and unknown order_by raises UnknownFieldError.
    real_client = DataClient(tmp_path / "empty_lake")
    ref_res = real_client.reference.instruments()
    assert ref_res.provenance.dataset == "stock_info"
    with pytest.raises(UnknownFieldError, match="order_by"):
        real_client.query(DataQuery(dataset="stock_daily", order_by=("nonexistent_col",)))


def test_publication_hardening_bom_strict_json_partitions_and_control_chars(
    tmp_path: Path,
) -> None:
    """Hardened publication() accepts UTF-8 BOM and rejects NaN, non-list partitions, control chars."""
    from qdata.api.publication import publication

    snaps = tmp_path / "snapshots"
    snaps.mkdir()
    sid = "snap_20260105"
    (snaps / "CURRENT").write_bytes(("\ufeff" + sid + "\n").encode("utf-8"))
    manifest_path = snaps / f"{sid}.json"
    valid_manifest = {
        "snapshot_id": sid,
        "status": "COMMITTED",
        "partitions": [{"dataset": "stock_daily", "partition": "2026"}],
    }
    manifest_path.write_bytes(("\ufeff" + json.dumps(valid_manifest)).encode("utf-8"))
    assert publication(tmp_path) == manifest_path.resolve()

    with pytest.raises(ValueError, match="Invalid qdata snapshot id"):
        publication(tmp_path, snapshot="snap\x00bad")
    with pytest.raises(ValueError, match="Invalid qdata snapshot id"):
        publication(tmp_path, snapshot="snap\nbad")

    manifest_path.write_text(
        json.dumps({**valid_manifest, "partitions": True}), encoding="utf-8"
    )
    with pytest.raises(ValueError, match="Invalid qdata publication"):
        publication(tmp_path)

    manifest_path.write_text(
        '{"snapshot_id": "snap_20260105", "status": "COMMITTED", "partitions": [1], "bad": NaN}',
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="Non-finite JSON constant"):
        publication(tmp_path)

