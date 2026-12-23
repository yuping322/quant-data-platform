"""Contract tests for v4.0 framework-level hardening fixes."""

from __future__ import annotations

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from qdata.core.store.duckdb import DuckDBEngine
from qdata.core.store.parquet import write_atomic_parquet
from qdata.data.session_cache import SessionDataSource
from qdata.data.storage import _index_code_variants, _norm_filter_value
from qdata.storage.canonical import CanonicalStore


def test_write_atomic_parquet_null_bare_date_is_date32(tmp_path):
    df = pd.DataFrame({"symbol": ["000001.SZ"], "date": [None], "note": [None]})
    out = tmp_path / "sample.parquet"
    write_atomic_parquet(df, out, schema=None)
    tbl = pq.read_table(out)
    assert pa.types.is_date32(tbl.schema.field("date").type)
    assert pa.types.is_string(tbl.schema.field("note").type)


def test_canonical_store_no_null_or_large_string(tmp_path):
    store = CanonicalStore(tmp_path)
    df = pd.DataFrame(
        {
            "symbol": pd.array(["000001.SZ", "000002.SZ"], dtype=pd.ArrowDtype(pa.large_string())),
            "date": [None, None],
            "extra": [None, None],
        }
    )
    field_state = pd.DataFrame(
        {
            "symbol": ["000001.SZ"],
            "note": [None],
        }
    )
    meta = store.write_version("demo", "2026", df, field_state=field_state)
    data_tbl = pq.read_table(meta["data_path"])
    fs_tbl = pq.read_table(tmp_path / meta["path"] / "field_state.parquet")
    for tbl in (data_tbl, fs_tbl):
        for field in tbl.schema:
            assert not pa.types.is_null(field.type), f"null col survived: {field.name}"
            assert not pa.types.is_large_string(field.type), f"large_string survived: {field.name}"
    assert pa.types.is_date32(data_tbl.schema.field("date").type)


def test_duckdb_engine_ignores_drive_conflict_copies(tmp_path):
    table_dir = tmp_path / "daily" / "stock_daily"
    table_dir.mkdir(parents=True)
    df = pd.DataFrame({"symbol": ["000001.SZ"], "date": [pd.Timestamp("2026-01-05")], "close": [10.0]})
    write_atomic_parquet(df, table_dir / "2026.parquet", schema={"date": "date"})
    # Conflict copies that previously caused silent row doubling
    write_atomic_parquet(df, table_dir / "2026 (1).parquet", schema={"date": "date"})
    write_atomic_parquet(df, table_dir / "2026 conflicted copy.parquet", schema={"date": "date"})

    engine = DuckDBEngine(tmp_path)
    res_q = engine.query("stock_daily", "daily")
    assert len(res_q) == 1
    res_simple = engine.query_simple("daily/stock_daily")
    assert len(res_simple) == 1


def test_index_code_variants_distinct():
    assert _index_code_variants("000300.SH") == ["000300.SH", "000300.SZ"]
    assert _index_code_variants("399001.SZ") == ["399001.SZ", "399001.SH"]
    assert _index_code_variants("000300") == ["000300", "000300.SH", "000300.SZ"]


def test_norm_filter_value_datetime64_us():
    for unit in ("ns", "us", "ms", "s"):
        s = pd.Series(pd.to_datetime(["2026-01-05"]).astype(f"datetime64[{unit}]"))
        val = _norm_filter_value(s, "2026-01-05")
        assert isinstance(val, pd.Timestamp)
        assert bool((s == val).iloc[0])


def test_session_cache_pandas_read_daily_safe(tmp_path):
    p = tmp_path / "2026.parquet"
    df = pd.DataFrame(
        {
            "symbol": ["000001.SZ", None, "000002.SZ"],
            "date": pd.to_datetime(["2026-01-02", "2026-01-05", "2026-01-10"]),
            "close": [10.0, 11.0, 12.0],
        }
    )
    write_atomic_parquet(df, p, schema={"date": "date"})

    # columns=None should not crash; null symbol should not crash; date window filters coarse shards
    res = SessionDataSource._pandas_read_daily(
        [p], symbols=["000001.SZ"], columns=[], lookback_start="2026-01-01", end_date="2026-01-06"
    )
    assert len(res) == 1
    assert res["symbol"].iloc[0] == "000001.SZ"

    res_all = SessionDataSource._pandas_read_daily(
        [p], symbols=None, columns=[], lookback_start="2026-01-03", end_date="2026-01-09"
    )
    assert len(res_all) == 1
    assert float(res_all["close"].iloc[0]) == 11.0


def test_apply_adjustment_unsorted_existing_col_and_hfq_anchor():
    from qdata.transforms.adjustment import apply_adjustment

    # Unsorted prices that ALSO already carry an adj_factor column
    prices = pd.DataFrame(
        {
            "symbol": ["000001.SZ", "000001.SZ", "000001.SZ"],
            "date": ["2026-01-05", "2026-01-03", "2026-01-02"],
            "close": [10.0, 20.0, 20.0],
            "adj_factor": [999.0, 999.0, 999.0],
        }
    )
    # Factor missing on 2026-01-03 -> must chronologically ffill from 2026-01-02 (1.0), NOT 2026-01-05 (2.0)!
    factors = pd.DataFrame(
        {
            "symbol": ["000001.SZ", "000001.SZ"],
            "date": ["2026-01-02", "2026-01-05"],
            "adj_factor": [1.0, 2.0],
        }
    )

    adj_qfq, anchor_qfq = apply_adjustment(prices, factors, "qfq")
    assert anchor_qfq == "2026-01-05"
    # Original order preserved: 01-05 (ratio 1.0 -> 10.0), 01-03 (ffill 1.0/2.0 -> 10.0), 01-02 (1.0/2.0 -> 10.0)
    assert list(adj_qfq["date"]) == ["2026-01-05", "2026-01-03", "2026-01-02"]
    assert list(adj_qfq["close"].round(6)) == [10.0, 10.0, 10.0]
    # Caller's existing adj_factor column is untouched
    assert list(adj_qfq["adj_factor"]) == [999.0, 999.0, 999.0]

    # Explicit anchor_date absent from factors: hfq falls back to earliest (.first() = 1.0), NOT .last()
    adj_hfq, _ = apply_adjustment(prices, factors, "hfq", anchor_date="2026-01-01")
    # 01-05: 10.0 * (2.0 / 1.0) = 20.0; 01-03: 20.0 * (1.0 / 1.0) = 20.0; 01-02: 20.0 * (1.0 / 1.0) = 20.0
    assert list(adj_hfq["close"].round(6)) == [20.0, 20.0, 20.0]

    # Zero anchor factor must never produce inf
    zero_factors = pd.DataFrame(
        {
            "symbol": ["000001.SZ"],
            "date": ["2026-01-05"],
            "adj_factor": [0.0],
        }
    )
    adj_zero, _ = apply_adjustment(prices, zero_factors, "qfq")
    assert not adj_zero["close"].isin([float("inf"), float("-inf")]).any()


def test_fin_normalize_converts_english_string_columns():
    from qdata.core.fin_normalize import _normalize_balance, _normalize_income

    inc = pd.DataFrame(
        {"net_profit": ["100.5", "200.0"], "operating_revenue": ["1000", "2000"]},
        index=pd.to_datetime(["2025-03-31", "2025-06-30"]),
    )
    out_inc = _normalize_income(inc)
    assert pd.api.types.is_numeric_dtype(out_inc["net_profit"])
    assert pd.api.types.is_numeric_dtype(out_inc["operating_revenue"])
    assert float(out_inc["net_profit"].iloc[0]) == 100.5

    bal = pd.DataFrame(
        {"total_assets": ["5000.5", "6000.0"], "total_liabilities": ["2000", "2500"]},
        index=pd.to_datetime(["2025-03-31", "2025-06-30"]),
    )
    out_bal = _normalize_balance(bal)
    assert pd.api.types.is_numeric_dtype(out_bal["total_assets"])
    assert float(out_bal["total_assets"].iloc[1]) == 6000.0


def test_panel_loader_and_stock_pools_work_on_coarse_lake(tmp_path, monkeypatch):
    import qdata.data.etf_pool as etf_pool
    import qdata.data.stock_pools as stock_pools
    from qdata.data.panel_loader import _add_forward_returns

    # 1. Coarse stock_daily for panel_loader
    daily_dir = tmp_path / "market_data" / "daily" / "stock_daily"
    daily_dir.mkdir(parents=True)
    daily_df = pd.DataFrame(
        {
            "symbol": ["000001.SZ", "000001.SZ", "000001.SZ"],
            "date": pd.to_datetime(["2026-01-05", "2026-01-06", "2026-01-07"]),
            "close": [10.0, 11.0, 12.1],
            "adjust": ["hfq", "hfq", "hfq"],
        }
    )
    write_atomic_parquet(daily_df, daily_dir / "2026.parquet", schema={"date": "date"})
    # Add a Drive conflict copy to verify it's ignored
    write_atomic_parquet(daily_df, daily_dir / "2026 (1).parquet", schema={"date": "date"})

    panel = pd.DataFrame(
        {
            "symbol": ["000001.SZ"],
            "date": [pd.Timestamp("2026-01-05")],
            "fac": [1.0],
        }
    )
    out = _add_forward_returns(panel, tmp_path, "2026-01-05", "2026-01-05", horizon=1)
    assert abs(float(out["returns"].iloc[0]) - 0.1) < 1e-6

    # 2. Coarse stock_valuation for stock_pools._filter_by_market_cap
    val_dir = tmp_path / "market_data" / "daily" / "stock_valuation"
    val_dir.mkdir(parents=True)
    val_df = pd.DataFrame(
        {
            "symbol": ["000001.SZ", "000002.SZ", "000003.SZ"],
            "date": pd.to_datetime(["2026-01-05"] * 3),
            "market_cap": [50e8, 200e8, 30e8],
            "circulating_market_cap": [40e8, 180e8, 20e8],
        }
    )
    write_atomic_parquet(val_df, val_dir / "2026.parquet", schema={"date": "date"})
    monkeypatch.setattr(stock_pools, "MARKET_DATA_DIR", tmp_path / "market_data")
    assert stock_pools._filter_by_market_cap([], "2026-01-05", 100e8, 2) == []
    filtered = stock_pools._filter_by_market_cap(
        ["000001.SZ", "000002.SZ", "000003.SZ"], "2026-01-05", 100e8, 2
    )
    assert filtered == ["000003.SZ", "000001.SZ"]

    # 3. etf_pool ignores conflict copies & handles empty symbols
    etf_dir = tmp_path / "market_data" / "daily" / "etf_hist"
    etf_dir.mkdir(parents=True)
    etf_df = pd.DataFrame(
        {
            "etf_code": ["510300.SH"],
            "date": pd.to_datetime(["2026-01-05"]),
            "close": [4.25],
        }
    )
    write_atomic_parquet(etf_df, etf_dir / "2026.parquet", schema={"date": "date"})
    write_atomic_parquet(etf_df, etf_dir / "2026 conflicted copy.parquet", schema={"date": "date"})
    monkeypatch.setattr(etf_pool, "MARKET_DATA_DIR", tmp_path / "market_data")
    assert etf_pool.load_etf_close_panel([], "2026-01-01", "2026-01-10").empty
    ep = etf_pool.load_etf_close_panel(["510300.SH"], "2026-01-01", "2026-01-10")
    assert ep.shape == (1, 1)
    assert float(ep["510300.SH"].iloc[0]) == 4.25


def test_data_quality_layout_ignores_conflicted_copy():
    from pathlib import Path
    from qdata.data_quality._layout import is_internal_or_backup

    assert is_internal_or_backup(Path("2026 (1).parquet"))
    assert is_internal_or_backup(Path("2026 conflicted copy.parquet"))
    assert not is_internal_or_backup(Path("2026.parquet"))


def test_event_live_write_to_cache_preserves_date32_on_coarse_upsert(tmp_path, monkeypatch):
    import qdata.data.event_live as event_live

    monkeypatch.setattr(event_live, "MARKET_DATA_DIR", tmp_path)
    table_dir = tmp_path / "daily" / "dragon_tiger"
    table_dir.mkdir(parents=True)
    # Existing coarse shard with date32[day]
    existing = pd.DataFrame(
        {
            "symbol": ["000001.SZ"],
            "date": [pd.Timestamp("2026-01-05")],
            "buy_amount": [100.0],
        }
    )
    write_atomic_parquet(existing, table_dir / "data.parquet", schema={"date": "date"})

    # New day arrives without date column (or with string date); previously mixed Timestamp+str crashed or drifted to string
    incoming = pd.DataFrame({"symbol": ["000002.SZ"], "buy_amount": [200.0]})
    event_live._write_to_cache("dragon_tiger", "2026-01-06", incoming)

    tbl = pq.read_table(table_dir / "data.parquet")
    assert tbl.num_rows == 2
    assert pa.types.is_date32(tbl.schema.field("date").type)


def test_zero_broken_internal_lazy_imports_across_qdata():
    """Framework guardrail: every `from qdata... import X` (including lazy/TYPE_CHECKING) must resolve."""
    import ast
    import importlib
    from pathlib import Path

    pkg_root = Path(__file__).resolve().parents[2] / "src" / "qdata"
    broken: list[str] = []
    for p in sorted(pkg_root.rglob("*.py")):
        if "/tests/" in str(p):
            continue
        tree = ast.parse(p.read_text(encoding="utf-8", errors="ignore"), filename=str(p))
        rel = p.relative_to(pkg_root.parent).with_suffix("")
        pkg_parts = list(rel.parts[:-1])
        for node in ast.walk(tree):
            if not isinstance(node, ast.ImportFrom):
                continue
            mod_name = node.module or ""
            if node.level > 0:
                base = pkg_parts[: len(pkg_parts) - (node.level - 1)]
                full_mod = ".".join(base + ([mod_name] if mod_name else []))
            else:
                full_mod = mod_name
            if not full_mod.startswith("qdata"):
                continue
            mod = importlib.import_module(full_mod)
            for alias in node.names:
                if alias.name == "*":
                    continue
                if not hasattr(mod, alias.name):
                    try:
                        importlib.import_module(f"{full_mod}.{alias.name}")
                    except Exception:
                        broken.append(f"{p.name}:{node.lineno}: from {full_mod} import {alias.name}")
    assert not broken, f"Broken internal imports found: {broken}"


def test_read_codes_from_meta_ignores_conflict_copies_and_mixed_types(tmp_path):
    from qdata.core.symbols import _read_codes_from_meta

    meta_dir = tmp_path / "etf_list"
    meta_dir.mkdir()
    write_atomic_parquet(pd.DataFrame({"symbol": ["510300.SH"]}), meta_dir / "data.parquet")
    write_atomic_parquet(pd.DataFrame({"symbol": ["999999.SH"]}), meta_dir / "data (1).parquet")
    write_atomic_parquet(pd.DataFrame({"symbol": [510500]}), meta_dir / "extra.parquet")

    codes = _read_codes_from_meta([meta_dir], ("symbol",))
    assert codes == ["510300.SH", "510500"]
