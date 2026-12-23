"""Framework contract tests for null-safe primary-key deduplication and upsert."""

from __future__ import annotations

from pathlib import Path

import pandas as pd

from qdata.core.store.manager import StoreManager, _coalesce_merge
from qdata.core.store.normalize import compat_after_read, normalize_for_storage
from qdata.core.store.validator import deduplicate_by_key
from qdata.schemas import TABLES, get_table_schema


def test_deduplicate_by_key_preserves_distinct_null_pk_rows():
    """Rows with null/NaT PK components must not collapse onto one row."""
    df = pd.DataFrame(
        {
            "symbol": ["000001.SZ", "000001.SZ", "000001.SZ", "000001.SZ", "000001.SZ"],
            "ex_date": [pd.NaT, pd.NaT, pd.NaT, pd.Timestamp("2025-06-15"), pd.Timestamp("2025-06-15")],
            "div_proc": ["预案", "股东大会通过", "预案", "实施", "实施"],
            "cash_dividend": [0.5, 0.5, 0.5, 0.5, 0.52],
        },
        index=[10, 10, 20, 30, 30],  # intentional duplicate index labels
    )
    out = deduplicate_by_key(df, ["symbol", "ex_date"], keep="last")
    # Two distinct NaT rows ("预案" kept last, "股东大会通过") + 1 implemented row (0.52)
    assert len(out) == 3
    nat_rows = out[out["ex_date"].isna()]
    assert set(nat_rows["div_proc"]) == {"预案", "股东大会通过"}
    impl_rows = out[out["ex_date"].notna()]
    assert len(impl_rows) == 1
    assert impl_rows["cash_dividend"].iloc[0] == 0.52


def test_normalize_and_compat_after_read_do_not_collapse_dividend_proposals():
    """normalize_for_storage & compat_after_read must keep distinct ex_date=NaT proposals."""
    div_schema = get_table_schema("dividend")
    assert "ex_date" in div_schema.nullable_pk_cols

    df = pd.DataFrame(
        {
            "symbol": ["000001.SZ", "000001.SZ", "000001.SZ"],
            "ex_date": [pd.NaT, pd.NaT, pd.Timestamp("2025-06-15")],
            "div_proc": ["预案", "股东大会通过", "实施"],
            "cash_dividend": [0.5, 0.5, 0.5],
            "stock_dividend": [0.0, 0.0, 0.0],
            "stock_split": [0.0, 0.0, 0.0],
            "_source": ["tushare", "tushare", "tushare"],
        }
    )
    normed = normalize_for_storage(
        df, schema=div_schema.schema, primary_key=div_schema.primary_key, preserve_extra=True
    )
    assert len(normed) == 3
    after = compat_after_read(
        normed, schema=div_schema.schema, primary_key=div_schema.primary_key, preserve_extra=True
    )
    assert len(after) == 3


def test_coalesce_merge_avoids_cartesian_explosion_on_null_pk():
    """_coalesce_merge must not Cartesian-multiply NaN PK rows and must coalesce valid PK rows."""
    existing = pd.DataFrame(
        {
            "symbol": ["000001.SZ", "000001.SZ", "000001.SZ"],
            "ex_date": [pd.NaT, pd.NaT, pd.Timestamp("2025-06-15")],
            "div_proc": ["预案", "股东大会通过", "实施"],
            "cash_dividend": [0.5, 0.5, 0.5],
            "stock_dividend": [0.0, 0.0, 0.1],
        }
    )
    incoming = pd.DataFrame(
        {
            "symbol": ["000001.SZ", "000001.SZ", "000001.SZ"],
            "ex_date": [pd.NaT, pd.NaT, pd.Timestamp("2025-06-15")],
            "div_proc": ["预案", "预披露", "实施"],
            "cash_dividend": [0.5, 0.6, 0.55],
            "stock_dividend": [0.0, 0.0, None],
        }
    )
    merged = _coalesce_merge(existing, incoming, ["symbol", "ex_date"])
    # 3 distinct NaT rows ("预案" deduped, "股东大会通过", "预披露") + 1 coalesced implemented row
    assert len(merged) == 4
    impl = merged[merged["ex_date"].notna()]
    assert len(impl) == 1
    assert impl["cash_dividend"].iloc[0] == 0.55
    assert impl["stock_dividend"].iloc[0] == 0.1


def test_store_manager_upsert_meta_preserves_nullable_pk_and_drops_required_null_pk(tmp_path: Path):
    """StoreManager.upsert_meta preserves dividend ex_date=NaT while still dropping symbol=None."""
    mgr = StoreManager(tmp_path, table_registry=TABLES)
    batch1 = pd.DataFrame(
        {
            "symbol": ["000001.SZ", "000001.SZ", None],
            "ex_date": [pd.NaT, pd.Timestamp("2025-06-15"), pd.Timestamp("2025-06-15")],
            "div_proc": ["预案", "实施", "实施"],
            "cash_dividend": [0.5, 0.5, 0.5],
            "stock_dividend": [0.0, 0.0, 0.0],
            "stock_split": [0.0, 0.0, 0.0],
            "_source": ["tushare", "tushare", "tushare"],
        }
    )
    count1 = mgr.upsert_write_meta("dividend", batch1)
    assert count1 == 2  # symbol=None dropped; ex_date=NaT preserved!

    batch2 = pd.DataFrame(
        {
            "symbol": ["000001.SZ", "000001.SZ"],
            "ex_date": [pd.NaT, pd.Timestamp("2025-06-15")],
            "div_proc": ["股东大会通过", "实施"],
            "cash_dividend": [0.5, 0.52],
            "stock_dividend": [0.0, 0.0],
            "stock_split": [0.0, 0.0],
            "_source": ["tushare", "tushare"],
        }
    )
    count2 = mgr.upsert_write_meta("dividend", batch2)
    assert count2 == 3  # both NaT proposals + updated implemented row
