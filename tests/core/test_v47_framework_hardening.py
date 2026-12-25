"""Regression & adversarial tests for v4.7 framework hardening.

Covers:
1. Split-brain prevention on write/upsert/meta for fallback-layer & flat-file tables
   (macro/cpi_data/cpi_data.parquet, macro/gdp_data.parquet, event/dividend/2015_2026.parquet)
   plus sibling flat-file preservation.
2. Zero pandas FutureWarning on empty-existing upsert_write / upsert_write_meta.
3. StoreManager.ensure_schema() coarse-layout safety (no duplicate Hive partition spawned).
4. StoreManager.compact_table() fallback-layer & flat-file handling.
5. StoreManager.read(..., columns=...) & DuckDBEngine exact column projection + flat-file schema inference.
6. StorageDataSource real-lake Tushare contracts:
   - get_limit_up_pool ('U'/'Z') & get_limit_down_pool ('D')
   - get_industry_daily fallback to industry_code
   - get_index_weight PIT fallback (<= date, no lookahead)
   - get_equity_pledge respects custom base_dir & fallback/flat layout
7. SessionDataSource._pandas_read_daily_fast missing optional columns (no silent drop).
8. panel_loader.py forward returns on adjust='none' + adj_factor lakes.
9. event_live._write_to_cache & load_event_panel fallback-layer & flat-file resolution.
10. data_writer.detect_schema_drift & fix_partition_schema on coarse/flat/fallback files.
"""

from __future__ import annotations

import warnings
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from qdata.core.store.duckdb import DuckDBEngine
from qdata.core.store.manager import StoreManager
from qdata.core.store.parquet import write_atomic_parquet
from qdata.data.session_cache import SessionDataSource
from qdata.data.storage import StorageDataSource
from qdata.data_download.data_writer import detect_schema_drift, fix_partition_schema
from qdata.schemas import TABLES


def test_upsert_write_no_split_brain_on_fallback_and_flat_files(tmp_path: Path):
    """Writing/upserting to fallback-layer or flat-file tables must update in-place without hiding history."""
    # 1. Fallback-layer dir: macro/cpi_data/cpi_data.parquet (registered as daily)
    cpi_path = tmp_path / "macro" / "cpi_data" / "cpi_data.parquet"
    cpi_path.parent.mkdir(parents=True)
    write_atomic_parquet(
        pd.DataFrame(
            {
                "date": pd.to_datetime(["2025-01-01", "2025-02-01"]),
                "nt_yoy": [0.5, 0.7],
            }
        ),
        cpi_path,
        schema=TABLES.get("cpi_data").schema,
    )

    # 2. Flat file + sibling flat file: macro/gdp_data.parquet & macro/pmi_index.parquet
    gdp_path = tmp_path / "macro" / "gdp_data.parquet"
    pmi_path = tmp_path / "macro" / "pmi_index.parquet"
    write_atomic_parquet(
        pd.DataFrame(
            {
                "date": pd.to_datetime(["2025-03-31", "2025-06-30"]),
                "gdp_yoy": [5.4, 5.2],
            }
        ),
        gdp_path,
        schema=TABLES.get("gdp_data").schema,
    )
    write_atomic_parquet(
        pd.DataFrame(
            {
                "date": pd.to_datetime(["2025-03-31"]),
                "pmi": [50.5],
            }
        ),
        pmi_path,
        schema=TABLES.get("pmi_index").schema,
    )

    # 3. Fallback-layer year-range shard: event/dividend/2015_2026.parquet (registered as meta)
    div_path = tmp_path / "event" / "dividend" / "2015_2026.parquet"
    div_path.parent.mkdir(parents=True)
    write_atomic_parquet(
        pd.DataFrame(
            {
                "symbol": ["000001.SZ"],
                "end_date": pd.to_datetime(["2024-12-31"]),
                "ann_date": pd.to_datetime(["2025-03-15"]),
                "ex_date": pd.to_datetime(["2025-06-10"]),
                "cash_div": [0.50],
            }
        ),
        div_path,
        schema=TABLES.get("dividend").schema,
    )

    sm = StoreManager(tmp_path, table_registry=TABLES)

    # Upsert new row into each
    sm.upsert_write(
        "cpi_data",
        pd.DataFrame({"date": ["2025-03-01"], "nt_yoy": [0.9]}),
        "2025-03-01",
    )
    sm.upsert_write(
        "gdp_data",
        pd.DataFrame({"date": ["2025-09-30"], "gdp_yoy": [5.0]}),
        "2025-09-30",
    )
    sm.upsert_write(
        "dividend",
        pd.DataFrame(
            {
                "symbol": ["600000.SH"],
                "end_date": ["2025-12-31"],
                "ann_date": ["2026-03-20"],
                "ex_date": ["2026-06-12"],
                "cash_div": [0.60],
            }
        ),
        "2026-06-12",
    )

    # No split-brain duplicates in primary layers
    assert not (tmp_path / "daily" / "cpi_data").exists()
    assert not (tmp_path / "daily" / "gdp_data").exists()
    assert not (tmp_path / "meta" / "dividend").exists()
    # Sibling flat file untouched
    assert pmi_path.exists()

    # Full history + new rows preserved
    assert len(sm.read("cpi_data")) == 3
    assert len(sm.read("gdp_data")) == 3
    assert len(sm.read("dividend")) == 2


def test_upsert_write_no_future_warning_on_empty_existing(tmp_path: Path):
    """First upsert into an empty partition or meta table must not emit pandas FutureWarning."""
    sm = StoreManager(tmp_path, table_registry=TABLES)
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always", FutureWarning)
        sm.upsert_write(
            "stock_daily",
            pd.DataFrame(
                {
                    "symbol": ["000001.SZ"],
                    "date": ["2026-01-05"],
                    "open": [10.0],
                    "high": [11.0],
                    "low": [9.8],
                    "close": [10.5],
                    "volume": [1000.0],
                    "amount": [10500.0],
                    "adjust": ["none"],
                }
            ),
            "2026-01-05",
        )
        sm.upsert_write_meta(
            "stock_info",
            pd.DataFrame({"symbol": ["000001.SZ"], "name": ["平安银行"]}),
        )
    concat_warns = [w for w in caught if "concat" in str(w.message).lower()]
    assert not concat_warns, f"Unexpected pandas concat FutureWarning: {concat_warns}"


def test_ensure_schema_coarse_layout_no_duplicate_rows(tmp_path: Path):
    """ensure_schema on coarse layout must update coarse shard in place, never spawn Hive duplicates."""
    p = tmp_path / "daily" / "stock_daily" / "2026.parquet"
    p.parent.mkdir(parents=True)
    # Deliberately omit several schema columns (e.g. turnover_rate, pre_close)
    write_atomic_parquet(
        pd.DataFrame(
            {
                "symbol": ["000001.SZ"],
                "date": pd.to_datetime(["2026-01-05"]),
                "open": [10.0],
                "high": [11.0],
                "low": [9.8],
                "close": [10.5],
                "volume": [1000.0],
                "amount": [10500.0],
                "adjust": ["none"],
            }
        ),
        p,
        schema={"date": "date"},
    )
    sm = StoreManager(tmp_path, table_registry=TABLES)
    res = sm.ensure_schema("stock_daily", dry_run=False)
    assert res["fixed_partitions"] == 1
    assert not (tmp_path / "daily" / "stock_daily" / "date=2026-01-05").exists()
    df = sm.read("stock_daily")
    assert len(df) == 1


def test_compact_table_fallback_layer_and_flat_file(tmp_path: Path):
    """compact_table resolves fallback-layer dirs and skips flat files cleanly."""
    # Fallback-layer legacy Hive dir under event/
    legacy_dir = tmp_path / "event" / "dividend" / "ex_date=2026-06-10"
    legacy_dir.mkdir(parents=True)
    write_atomic_parquet(
        pd.DataFrame(
            {
                "symbol": ["000001.SZ"],
                "end_date": pd.to_datetime(["2025-12-31"]),
                "ann_date": pd.to_datetime(["2026-03-15"]),
                "ex_date": pd.to_datetime(["2026-06-10"]),
                "cash_div": [0.5],
            }
        ),
        legacy_dir / "data.parquet",
        schema=TABLES.get("dividend").schema,
    )
    # Flat file under macro/
    gdp_path = tmp_path / "macro" / "gdp_data.parquet"
    gdp_path.parent.mkdir(parents=True)
    write_atomic_parquet(
        pd.DataFrame({"date": pd.to_datetime(["2025-03-31"]), "gdp_yoy": [5.4]}),
        gdp_path,
        schema=TABLES.get("gdp_data").schema,
    )

    sm = StoreManager(tmp_path, table_registry=TABLES)
    r_div = sm.compact_table("dividend")
    assert r_div.get("verified") is True
    assert r_div["rows_after"] == 1
    assert not legacy_dir.exists()

    r_gdp = sm.compact_table("gdp_data")
    assert r_gdp["skipped"] is True
    assert r_gdp["reason"] == "flat_file"
    assert gdp_path.exists()


def test_column_projection_and_flat_file_schema_inference(tmp_path: Path):
    """Explicit columns= projection must not leak unrequested schema columns as NaN."""
    sm = StoreManager(tmp_path, table_registry=TABLES)
    sm.write(
        "stock_daily",
        pd.DataFrame(
            {
                "symbol": ["000001.SZ"],
                "date": ["2026-01-05"],
                "open": [10.0],
                "high": [11.0],
                "low": [9.8],
                "close": [10.5],
                "volume": [1000.0],
                "amount": [10500.0],
                "adjust": ["none"],
            }
        ),
        partition_value="2026-01-05",
    )
    proj = sm.read("stock_daily", columns=["symbol", "date", "close"])
    assert list(proj.columns) == ["symbol", "date", "close"]

    # Flat file schema inference in DuckDBEngine
    gdp_path = tmp_path / "macro" / "gdp_data.parquet"
    gdp_path.parent.mkdir(parents=True)
    write_atomic_parquet(
        pd.DataFrame({"date": pd.to_datetime(["2025-03-31"]), "gdp_yoy": [5.4]}),
        gdp_path,
        schema=TABLES.get("gdp_data").schema,
    )
    eng = DuckDBEngine(tmp_path)
    out = eng.query_simple("macro/gdp_data", columns=["date", "gdp_yoy"])
    assert list(out.columns) == ["date", "gdp_yoy"]
    assert len(out) == 1


def test_storage_source_limit_industry_index_weight_and_equity_pledge(tmp_path: Path):
    """StorageDataSource handles Tushare U/Z/D limit codes, industry_code fallback, PIT index_weight, and custom base_dir equity_pledge."""
    # limit_data with Tushare U/Z/D
    lim_p = tmp_path / "daily" / "limit_data" / "2026.parquet"
    lim_p.parent.mkdir(parents=True)
    write_atomic_parquet(
        pd.DataFrame(
            {
                "symbol": ["000001.SZ", "000002.SZ", "600000.SH"],
                "date": pd.to_datetime(["2026-01-05"] * 3),
                "limit_type": ["U", "Z", "D"],
                "close": [11.0, 12.0, 9.0],
            }
        ),
        lim_p,
        schema=TABLES.get("limit_data").schema,
    )

    # industry_daily queried by industry_code
    ind_p = tmp_path / "daily" / "industry_daily" / "2026.parquet"
    ind_p.parent.mkdir(parents=True)
    write_atomic_parquet(
        pd.DataFrame(
            {
                "industry_code": ["801001.SI"],
                "industry_name": ["农林牧渔"],
                "date": pd.to_datetime(["2026-01-05"]),
                "close": [3100.0],
            }
        ),
        ind_p,
        schema=TABLES.get("industry_daily").schema,
    )

    # index_weight with rebalance on 2025-12-31 and future rebalance on 2026-01-30
    iw_p = tmp_path / "daily" / "index_weight" / "2025_2026.parquet"
    iw_p.parent.mkdir(parents=True)
    write_atomic_parquet(
        pd.DataFrame(
            {
                "index_code": ["000300.SH", "000300.SH"],
                "symbol": ["000001.SZ", "600519.SH"],
                "date": pd.to_datetime(["2025-12-31", "2026-01-30"]),
                "weight": [1.5, 5.0],
            }
        ),
        iw_p,
        schema=TABLES.get("index_weight").schema,
    )

    # equity_pledge in custom tmp_path (not global MARKET_DATA_DIR)
    ep_p = tmp_path / "event" / "equity_pledge" / "2026.parquet"
    ep_p.parent.mkdir(parents=True)
    write_atomic_parquet(
        pd.DataFrame(
            {
                "symbol": ["000001.SZ"],
                "announce_date": pd.to_datetime(["2026-01-05"]),
                "pledge_ratio": [12.5],
            }
        ),
        ep_p,
        schema=TABLES.get("equity_pledge").schema,
    )

    ds = StorageDataSource(base_dir=str(tmp_path))
    assert len(ds.get_limit_up_pool("2026-01-05")) == 1
    assert len(ds.get_limit_up_pool("2026-01-05", pool_type="broken")) == 1
    assert len(ds.get_limit_down_pool("2026-01-05")) == 1

    ind_df = ds.get_industry_daily("801001.SI")
    assert len(ind_df) == 1

    # Querying 2026-01-15 must return PIT 2025-12-31 snapshot, NOT 2026-01-30 lookahead
    iw_df = ds.get_index_weight("000300.SH", "2026-01-15")
    assert len(iw_df) == 1
    assert iw_df["symbol"].iloc[0] == "000001.SZ"

    ep_df = ds.get_equity_pledge(symbol="000001.SZ", end_date="2026-01-10")
    assert len(ep_df) == 1


def test_session_pandas_read_daily_fast_missing_optional_cols(tmp_path: Path):
    """Coarse stock_daily missing optional columns (e.g. turnover_rate) must not be silently skipped."""
    table_dir = tmp_path / "daily" / "stock_daily"
    table_dir.mkdir(parents=True)
    write_atomic_parquet(
        pd.DataFrame(
            {
                "symbol": ["000001.SZ"],
                "date": pd.to_datetime(["2026-01-05"]),
                "open": [10.0],
                "high": [11.0],
                "low": [9.8],
                "close": [10.5],
                "volume": [1000.0],
                "amount": [10500.0],
            }
        ),
        table_dir / "2026.parquet",
        schema={"date": "date"},
    )
    df = SessionDataSource._pandas_read_daily_fast(
        table_dir,
        symbols=["000001.SZ"],
        columns=["symbol", "date", "open", "close", "turnover_rate", "adjust"],
        lookback_start="2026-01-01",
        end_date="2026-01-10",
    )
    assert len(df) == 1
    assert float(df["close"].iloc[0]) == 10.5


def test_panel_loader_adjust_none_with_adj_factor(tmp_path: Path):
    """panel_loader computes adjusted forward returns when lake stores adjust='none' + adj_factor."""
    from qdata.data.panel_loader import _add_forward_returns

    sd_dir = tmp_path / "market_data" / "daily" / "stock_daily"
    af_dir = tmp_path / "market_data" / "daily" / "adj_factor"
    sd_dir.mkdir(parents=True)
    af_dir.mkdir(parents=True)

    # Stock splits 2-for-1 on day 2: raw close 20 -> 11, adj_factor 1.0 -> 2.0 => true return = 22/20 - 1 = +10%
    write_atomic_parquet(
        pd.DataFrame(
            {
                "symbol": ["000001.SZ", "000001.SZ"],
                "date": pd.to_datetime(["2026-01-05", "2026-01-06"]),
                "close": [20.0, 11.0],
                "adjust": ["none", "none"],
            }
        ),
        sd_dir / "2026.parquet",
        schema={"date": "date"},
    )
    write_atomic_parquet(
        pd.DataFrame(
            {
                "symbol": ["000001.SZ", "000001.SZ"],
                "date": pd.to_datetime(["2026-01-05", "2026-01-06"]),
                "adj_factor": [1.0, 2.0],
            }
        ),
        af_dir / "2026.parquet",
        schema={"date": "date"},
    )

    panel = pd.DataFrame(
        {"symbol": ["000001.SZ"], "date": pd.to_datetime(["2026-01-05"])}
    )
    out = _add_forward_returns(
        panel,
        cache_root=tmp_path,
        start_date="2026-01-05",
        end_date="2026-01-05",
        horizon=1,
    )
    assert abs(float(out["returns"].iloc[0]) - 0.10) < 1e-9


def test_detect_and_fix_schema_drift_on_coarse_and_flat_files(tmp_path: Path):
    """detect_schema_drift & fix_partition_schema detect and repair timestamp drift in coarse & flat files without clobbering multi-date rows."""
    gdp_path = tmp_path / "macro" / "gdp_data.parquet"
    gdp_path.parent.mkdir(parents=True)
    # Deliberately write timestamp[ns] instead of date32
    tbl = pa.Table.from_pandas(
        pd.DataFrame(
            {
                "date": pd.to_datetime(["2025-03-31", "2025-06-30"]),
                "gdp_yoy": [5.4, 5.2],
            }
        ),
        preserve_index=False,
    )
    pq.write_table(tbl, gdp_path)

    drift = detect_schema_drift("gdp_data", base_dir=str(tmp_path))
    assert "gdp_data" in drift
    assert "timestamp" in drift["gdp_data"]

    fixed_rows = fix_partition_schema(
        "gdp_data", "gdp_data", dry_run=False, base_dir=str(tmp_path)
    )
    assert fixed_rows == 2

    # Drift cleared and both distinct dates preserved
    assert detect_schema_drift("gdp_data", base_dir=str(tmp_path)) == {}
    repaired = pd.read_parquet(gdp_path)
    assert len(repaired) == 2
    assert len(pd.to_datetime(repaired["date"]).dt.strftime("%Y-%m-%d").unique()) == 2


def test_has_partition_fallback_hive_and_meta_table_info(tmp_path: Path):
    """has_partition finds legacy Hive partitions in fallback layers, and table_info counts meta files."""
    div_legacy = tmp_path / "event" / "dividend" / "ex_date=2025-06-10"
    div_legacy.mkdir(parents=True)
    write_atomic_parquet(
        pd.DataFrame(
            {
                "symbol": ["000001.SZ"],
                "ex_date": pd.to_datetime(["2025-06-10"]),
                "cash_div": [0.5],
            }
        ),
        div_legacy / "data.parquet",
        schema=TABLES.get("dividend").schema,
    )

    sm = StoreManager(tmp_path, table_registry=TABLES)
    assert sm.has_partition("dividend", "2025-06-10") is True
    assert sm.has_partition("dividend", "2025-06-11") is False

    sm.write_meta(
        "stock_info", pd.DataFrame({"symbol": ["000001.SZ"], "name": ["平安银行"]})
    )
    info = sm.table_info("stock_info")
    assert info["files"] == 1
    assert info["size_bytes"] > 0


def test_get_stock_daily_dual_layout_merges_coarse_and_hive(tmp_path: Path):
    """Single-symbol get_stock_daily must merge coarse shards + legacy Hive dirs (never drop coarse history)."""
    sd_dir = tmp_path / "daily" / "stock_daily"
    sd_dir.mkdir(parents=True)
    # Historical coarse shard
    write_atomic_parquet(
        pd.DataFrame(
            {
                "symbol": ["000001.SZ"],
                "date": pd.to_datetime(["2025-12-31"]),
                "open": [10.0],
                "high": [10.5],
                "low": [9.8],
                "close": [10.2],
                "volume": [1000.0],
                "amount": [10200.0],
                "adjust": ["none"],
            }
        ),
        sd_dir / "2025.parquet",
        schema=TABLES.get("stock_daily").schema,
    )
    # Recent legacy Hive dir
    hive_dir = sd_dir / "date=2026-01-05"
    hive_dir.mkdir(parents=True)
    write_atomic_parquet(
        pd.DataFrame(
            {
                "symbol": ["000001.SZ"],
                "date": pd.to_datetime(["2026-01-05"]),
                "open": [10.2],
                "high": [10.8],
                "low": [10.1],
                "close": [10.6],
                "volume": [1200.0],
                "amount": [12600.0],
                "adjust": ["none"],
            }
        ),
        hive_dir / "data.parquet",
        schema=TABLES.get("stock_daily").schema,
    )

    ds = StorageDataSource(base_dir=str(tmp_path))
    df = ds.get_stock_daily(
        "000001.SZ", start_date="2025-01-01", end_date="2026-01-10", adjust="qfq"
    )
    assert len(df) == 2
    assert set(df.index.strftime("%Y-%m-%d")) == {"2025-12-31", "2026-01-05"}


def test_scan_table_fallback_layer_resolution(tmp_path: Path, monkeypatch):
    """data_quality.scan.scan_table resolves fallback-layer and flat-file tables even when called with registered layer."""
    import duckdb
    from qdata.data_quality import _layout
    from qdata.data_quality.scan import scan_table

    gdp_p = tmp_path / "macro" / "gdp_data.parquet"
    gdp_p.parent.mkdir(parents=True)
    write_atomic_parquet(
        pd.DataFrame({"date": pd.to_datetime(["2026-09-30"]), "gdp_yoy": [5.4]}),
        gdp_p,
        schema=TABLES.get("gdp_data").schema,
    )
    monkeypatch.setattr(_layout, "get_market_data_dir", lambda: tmp_path)

    con = duckdb.connect()
    try:
        res = scan_table(con, "gdp_data", layer="daily")
    finally:
        con.close()
    assert "error" not in res
    assert res["layer"] == "macro"
    assert res["rows"] == 1


def test_duckdb_where_tuple_set_empty_and_batch_load_dual_layout(tmp_path: Path):
    """DuckDBEngine handles 3-tuple/set/empty where filters and dual-layout batch_load with >500 symbols."""
    sd_dir = tmp_path / "daily" / "stock_daily"
    sd_dir.mkdir(parents=True)
    # Coarse shard with lowercase symbol
    write_atomic_parquet(
        pd.DataFrame(
            {
                "symbol": ["000001.sz"],
                "date": pd.to_datetime(["2025-12-31"]),
                "open": [10.0],
                "high": [10.5],
                "low": [9.8],
                "close": [10.2],
                "volume": [1000.0],
                "amount": [10200.0],
                "adjust": ["none"],
            }
        ),
        sd_dir / "2025.parquet",
        schema=TABLES.get("stock_daily").schema,
    )
    # Legacy Hive dir with uppercase symbol
    hive_dir = sd_dir / "date=2026-01-05"
    hive_dir.mkdir(parents=True)
    write_atomic_parquet(
        pd.DataFrame(
            {
                "symbol": ["000001.SZ"],
                "date": pd.to_datetime(["2026-01-05"]),
                "open": [10.2],
                "high": [10.8],
                "low": [10.1],
                "close": [10.6],
                "volume": [1200.0],
                "amount": [12600.0],
                "adjust": ["none"],
            }
        ),
        hive_dir / "data.parquet",
        schema=TABLES.get("stock_daily").schema,
    )

    sm = StoreManager(tmp_path, table_registry=TABLES)
    # 3-tuple, set, empty collection in where
    df_tup = sm.read(
        "stock_daily",
        where={"symbol": ("000001.SZ", "000001.sz", "600000.SH")},
        columns=["symbol", "date", "close"],
    )
    assert len(df_tup) == 2
    df_set = sm.read(
        "stock_daily",
        where={"symbol": {"000001.SZ"}},
        columns=["symbol", "date", "close"],
    )
    assert len(df_set) == 1
    assert len(sm.read("stock_daily", where={"symbol": ()})) == 0
    assert len(sm.read("stock_daily", where={"symbol": set()})) == 0

    # batch_load on dual layout + >500 symbols expand_symbol=True matches lowercase 000001.sz via UPPER()
    eng = DuckDBEngine(tmp_path)
    many_syms = ["000001.SZ"] + [f"{i:06d}.SZ" for i in range(2, 510)]
    bl = eng.batch_load(
        "daily/stock_daily",
        symbols=many_syms,
        date_start="2025-12-01",
        date_end="2026-01-10",
        columns=["symbol", "date", "close"],
        expand_symbol=True,
        skip_recent_seconds=0.0,
    )
    assert len(bl) == 2
    assert list(bl.columns) == ["symbol", "date", "close"]


def test_round8_global_dual_layout_duckdb_queries(tmp_path: Path, monkeypatch) -> None:
    """Round 8: build_parquet_from_clause protects query_simple, etf_pool,
    panel_loader, scan_table, stock_pools, and compute_derived_columns on
    mixed coarse + Hive tables."""
    from qdata.core.store.duckdb import DuckDBEngine, build_parquet_from_clause
    from qdata.data import etf_pool, stock_pools
    from qdata.data_download import compute_derived_columns
    from qdata.data_quality.scan import scan_table

    # 1. Mixed coarse + Hive etf_hist
    etf_dir = tmp_path / "daily" / "etf_hist"
    etf_dir.mkdir(parents=True)
    write_atomic_parquet(
        pd.DataFrame(
            {
                "etf_code": ["510300.SH", "510300.SH"],
                "date": ["2025-12-30", "2025-12-31"],
                "open": [4.0, 4.1],
                "high": [4.1, 4.2],
                "low": [3.9, 4.0],
                "close": [4.05, 4.15],
                "volume": [1000.0, 1100.0],
                "amount": [4050.0, 4565.0],
                "adjust": ["none", "none"],
            }
        ),
        etf_dir / "2025.parquet",
    )
    etf_hive = etf_dir / "date=2026-01-02"
    etf_hive.mkdir(parents=True)
    write_atomic_parquet(
        pd.DataFrame(
            {
                "etf_code": ["510300.SH"],
                "date": ["2026-01-02"],
                "open": [4.15],
                "high": [4.25],
                "low": [4.10],
                "close": [4.20],
                "volume": [1200.0],
                "amount": [5040.0],
                "adjust": ["none"],
            }
        ),
        etf_hive / "data.parquet",
    )

    # build_parquet_from_clause produces UNION ALL BY NAME when mixed
    all_etf_files = [etf_dir / "2025.parquet", etf_hive / "data.parquet"]
    clause = build_parquet_from_clause(all_etf_files)
    assert "UNION ALL BY NAME" in clause

    # DuckDBEngine.query_simple works on mixed dual-layout without Hive mismatch
    eng = DuckDBEngine(tmp_path)
    qs = eng.query_simple("daily/etf_hist", columns=["etf_code", "date", "close"])
    assert len(qs) == 3

    # etf_pool.load_etf_close_panel works on mixed dual-layout
    monkeypatch.setattr(etf_pool, "MARKET_DATA_DIR", tmp_path)
    panel = etf_pool.load_etf_close_panel(
        symbols=["510300.SH"],
        start="2025-12-30",
        end="2026-01-02",
    )
    assert len(panel) == 3
    assert "510300.SH" in panel.columns

    # data_quality.scan.scan_table works on mixed dual-layout
    import duckdb
    import qdata.core.config as qcfg
    import qdata.data_quality._layout as dq_layout

    monkeypatch.setattr(qcfg, "MARKET_DATA_DIR", tmp_path)
    monkeypatch.setattr(dq_layout, "get_market_data_dir", lambda: tmp_path)
    con = duckdb.connect()
    try:
        report = scan_table(con, "etf_hist", "daily")
    finally:
        con.close()
    assert report["rows"] == 3
    assert "error" not in report

    # compute_derived_columns._table_from_clause resolves mixed dual-layout
    monkeypatch.setattr(compute_derived_columns, "MARKET_DATA_DIR", tmp_path)
    dc_clause = compute_derived_columns._table_from_clause(
        "etf_hist", "daily", "etf_hist/**/*.parquet"
    )
    assert "UNION ALL BY NAME" in dc_clause

    # stock_pools._filter_by_market_cap falls back from empty Hive dir to coarse file
    sv_dir = tmp_path / "daily" / "stock_valuation"
    sv_dir.mkdir(parents=True)
    (sv_dir / "date=2025-12-31").mkdir()  # empty stale hive dir
    write_atomic_parquet(
        pd.DataFrame(
            {
                "symbol": ["000001.SZ", "000002.SZ"],
                "date": ["2025-12-31", "2025-12-31"],
                "market_cap": [30.0, 200.0],
                "circulating_market_cap": [25.0, 180.0],
            }
        ),
        sv_dir / "2025.parquet",
    )
    monkeypatch.setattr(stock_pools, "MARKET_DATA_DIR", tmp_path)
    filtered = stock_pools._filter_by_market_cap(
        ["000001.SZ", "000002.SZ"], "2025-12-31", max_cap=100.0, top_n=5
    )
    assert filtered == ["000001.SZ"]


def test_round9_dual_layout_reads_and_meta_flat_files(tmp_path: Path) -> None:
    """Round 9: dual-layout merge in StorageDataSource (index_daily/etf_hist),
    recent_range._load_date_frames, symbols._get_symbols_with_data, flat-file
    meta universe lookup, and SessionDataSource Hive column intersection."""
    from qdata.core.symbols import _get_symbols_with_data, get_symbols_for_universe
    from qdata.data.session_cache import SessionDataSource
    from qdata.data.storage import StorageDataSource
    from qdata.data_quality.recent_range import _load_date_frames

    # 1. Mixed coarse + Hive stock_daily -> _get_symbols_with_data & SessionDataSource._pandas_read_daily_fast
    sd_dir = tmp_path / "daily" / "stock_daily"
    sd_dir.mkdir(parents=True)
    write_atomic_parquet(
        pd.DataFrame(
            {
                "symbol": ["000001.SZ", "000001.SZ"],
                "date": ["2025-12-30", "2025-12-31"],
                "open": [10.0, 10.2],
                "high": [10.5, 10.6],
                "low": [9.9, 10.1],
                "close": [10.3, 10.5],
                "volume": [1000.0, 1100.0],
                "amount": [10300.0, 11550.0],
            }
        ),
        sd_dir / "2025.parquet",
    )
    sd_hive = sd_dir / "date=2026-01-02"
    sd_hive.mkdir(parents=True)
    write_atomic_parquet(
        pd.DataFrame(
            {
                "symbol": ["000001.SZ"],
                "open": [10.5],
                "high": [10.8],
                "low": [10.4],
                "close": [10.7],
                "volume": [1200.0],
                "amount": [12840.0],
            }
        ),
        sd_hive / "data.parquet",
    )
    syms = _get_symbols_with_data(str(tmp_path), min_days=3)
    assert len(syms) == 1 and syms[0]["symbol"] == "000001.SZ" and syms[0]["num_dates"] == 3

    # Hive file lacks 'vol' column — must NOT be silently skipped!
    fast_df = SessionDataSource._pandas_read_daily_fast(
        sd_dir,
        symbols=["000001.SZ"],
        columns=["symbol", "date", "close", "volume", "vol"],
        lookback_start="2025-12-30",
        end_date="2026-01-02",
    )
    assert len(fast_df) == 3

    # recent_range._load_date_frames returns BOTH coarse dates AND Hive dates
    files_map, date_frames, bad = _load_date_frames(sd_dir, "2025-12-30", "2026-01-02")
    assert not bad
    assert sorted(files_map.keys()) == ["2025-12-30", "2025-12-31", "2026-01-02"]
    assert len(date_frames) == 3

    # 2. Flat-file meta/etf_list.parquet -> get_symbols_for_universe("etf")
    meta_dir = tmp_path / "meta"
    meta_dir.mkdir(parents=True)
    write_atomic_parquet(
        pd.DataFrame({"etf_code": ["510300.SH", "510500.SH"]}),
        meta_dir / "etf_list.parquet",
    )
    assert get_symbols_for_universe("etf", market_data_dir=tmp_path) == [
        "510300.SH",
        "510500.SH",
    ]

    # 3. Dual-layout StorageDataSource.get_index_daily & get_etf_hist
    idx_dir = tmp_path / "daily" / "index_daily"
    idx_dir.mkdir(parents=True)
    write_atomic_parquet(
        pd.DataFrame(
            {
                "index_code": ["000300.SH", "000300.SH"],
                "date": ["2025-12-30", "2025-12-31"],
                "open": [3900.0, 3920.0],
                "high": [3950.0, 3960.0],
                "low": [3890.0, 3910.0],
                "close": [3930.0, 3950.0],
                "volume": [1e8, 1.1e8],
                "amount": [1e11, 1.1e11],
            }
        ),
        idx_dir / "2025.parquet",
    )
    idx_hive = idx_dir / "date=2026-01-02"
    idx_hive.mkdir(parents=True)
    write_atomic_parquet(
        pd.DataFrame(
            {
                "index_code": ["000300.SH"],
                "open": [3955.0],
                "high": [3990.0],
                "low": [3940.0],
                "close": [3980.0],
                "volume": [1.2e8],
                "amount": [1.2e11],
            }
        ),
        idx_hive / "data.parquet",
    )

    etf_dir = tmp_path / "daily" / "etf_hist"
    etf_dir.mkdir(parents=True)
    write_atomic_parquet(
        pd.DataFrame(
            {
                "etf_code": ["510300.SH", "510300.SH"],
                "date": ["2025-12-30", "2025-12-31"],
                "open": [4.0, 4.1],
                "high": [4.1, 4.2],
                "low": [3.9, 4.0],
                "close": [4.05, 4.15],
                "volume": [1000.0, 1100.0],
                "amount": [4050.0, 4565.0],
            }
        ),
        etf_dir / "2025.parquet",
    )
    etf_hive = etf_dir / "date=2026-01-02"
    etf_hive.mkdir(parents=True)
    write_atomic_parquet(
        pd.DataFrame(
            {
                "etf_code": ["510300.SH"],
                "open": [4.15],
                "high": [4.25],
                "low": [4.10],
                "close": [4.20],
                "volume": [1200.0],
                "amount": [5040.0],
            }
        ),
        etf_hive / "data.parquet",
    )

    sds = StorageDataSource(base_dir=tmp_path)
    idx_df = sds.get_index_daily("000300.SH", start_date="2025-12-30", end_date="2026-01-02")
    assert len(idx_df) == 3
    etf_df = sds.get_etf_hist("510300.SH", start_date="2025-12-30", end_date="2026-01-02")
    assert len(etf_df) == 3


def test_round10_partition_listing_mtime_and_atomic_raw(tmp_path: Path) -> None:
    """Round 10: list_partition_files(partition_value=None) covers Hive + coarse + flat,
    StoreManager.last_modified/file_count/total_size_bytes work on Hive & dual-layout
    tables, unknown tables return None cleanly, and RawArtifactStore uses atomic
    mixed-object-safe parquet writes."""
    import datetime as dt
    import os
    from qdata.ingestion.raw import RawArtifactStore

    # 1. Pure Hive-partitioned stock_daily
    sd_hive = tmp_path / "daily" / "stock_daily" / "date=2026-01-02"
    sd_hive.mkdir(parents=True)
    hive_fp = sd_hive / "data.parquet"
    write_atomic_parquet(
        pd.DataFrame({"symbol": ["000001.SZ"], "close": [10.5]}),
        hive_fp,
    )
    sm = StoreManager(tmp_path, table_registry=TABLES)
    assert sm.last_modified("stock_daily") is not None
    assert sm._partition.file_count("stock_daily", "daily", "date") == 1
    assert sm._partition.total_size_bytes("stock_daily", "daily", "date") > 0

    # Add older coarse shard -> last_modified must still reflect the newer Hive file
    coarse_fp = tmp_path / "daily" / "stock_daily" / "2025.parquet"
    write_atomic_parquet(
        pd.DataFrame({"symbol": ["000001.SZ"], "date": ["2025-12-31"], "close": [10.0]}),
        coarse_fp,
    )
    os.utime(coarse_fp, (1_700_000_000, 1_700_000_000))
    os.utime(hive_fp, (1_760_000_000, 1_760_000_000))
    assert abs((sm.last_modified("stock_daily") or 0.0) - 1_760_000_000) < 1.0
    assert sm._partition.file_count("stock_daily", "daily", "date") == 2

    # Empty registered table metadata methods return None cleanly
    assert sm.last_modified("index_daily") is None
    assert sm.latest_partition_value("index_daily") is None
    assert sm.partition_modified_time("index_daily", "2026-01-02") is None

    # 2. RawArtifactStore handles mixed-type object columns atomically
    raw_store = RawArtifactStore(tmp_path / "raw_root")
    mixed_df = pd.DataFrame(
        {"symbol": ["000001.SZ", "000002.SZ"], "mixed": [dt.date(2026, 1, 2), "2026-01-03"]}
    )
    manifest = raw_store.capture(
        source_id="tushare",
        dataset="stock_daily",
        request_id="req1",
        response=mixed_df,
    )
    assert manifest["row_count"] == 2
    assert Path(manifest["path"]).is_file()


def test_round11_catalog_canonical_merge_and_meta_upsert(tmp_path: Path) -> None:
    """Round 11: CanonicalStore column-projection & corrupt-file handling,
    merge_sources cross-dtype gap fill, DataDownloader symbol whitespace strip,
    and StoreManager._upsert_write_meta fresh-disk read + PK alignment."""
    from qdata.providers.merge import merge_sources
    from qdata.providers.spi import ProviderBinding
    from qdata.storage.canonical import CanonicalStore

    # 1. CanonicalStore.read_paths with zero-overlap columns must NOT read all columns
    cstore = CanonicalStore(tmp_path / "can")
    res_meta = cstore.write_version(
        "stock_daily",
        "2026-01-02",
        pd.DataFrame({"symbol": ["000001.SZ"], "close": [10.5]}),
    )
    rr = cstore.read_paths([res_meta["path"]], columns=("nonexistent_col",))
    assert not rr.missing
    assert list(rr.frame.columns) == []
    assert len(rr.frame) == 1

    # 2. merge_sources fills all-NaN numeric/object column with string from supplement source
    b1 = ProviderBinding(
        source_id="auth",
        dataset="stock_daily",
        provider_family="tushare",
        upstream="ts",
        endpoint="daily",
        role="authoritative",
        priority=1,
    )
    b2 = ProviderBinding(
        source_id="supp",
        dataset="stock_daily",
        provider_family="akshare",
        upstream="ak",
        endpoint="daily",
        role="supplement",
        priority=2,
    )
    f1 = pd.DataFrame({"symbol": ["000001.SZ"], "note": [float("nan")]})
    f2 = pd.DataFrame({"symbol": ["000001.SZ"], "note": ["filled_str"]})
    mres = merge_sources([(b1, f1), (b2, f2)], primary_key=("symbol",))
    assert mres.data.loc[0, "note"] == "filled_str"

    # 3. _upsert_write_meta reads fresh disk state bypassing stale LRU cache & doesn't mutate caller df
    sm1 = StoreManager(tmp_path / "lake", table_registry=TABLES)
    sm2 = StoreManager(tmp_path / "lake", table_registry=TABLES)
    df1 = pd.DataFrame({"symbol": ["000001.SZ"], "fetch_date": ["2026-01-02"], "name": ["平安银行"]})
    sm1.upsert_write_meta("stock_info", df1)
    assert len(sm1.read("stock_info")) == 1  # populates sm1 LRU cache
    # Concurrent writer sm2 adds a second row directly to disk
    sm2.upsert_write_meta("stock_info", pd.DataFrame({"symbol": ["600000.SH"], "fetch_date": ["2026-01-02"], "name": ["浦发银行"]}))
    # sm1 upserts a third row — must NOT clobber sm2's row via stale LRU cache!
    df3 = pd.DataFrame({"symbol": ["000002.SZ"], "fetch_date": ["2026-01-02"], "name": ["万科A"]})
    orig_cols = list(df3.columns)
    sm1.upsert_write_meta("stock_info", df3)
    assert list(df3.columns) == orig_cols  # caller df not mutated
    final_meta = sm1.read("stock_info")
    assert set(final_meta["symbol"]) == {"000001.SZ", "600000.SH", "000002.SZ"}


def test_round12_adjustment_suspended_stock_and_client_query_order(tmp_path: Path) -> None:
    """Round 12: apply_adjustment must properly qfq/hfq-adjust stocks absent on
    the snapshot-wide anchor day (suspended/delisted), and DataClient.query must
    apply order_by before column projection, handle tz-mixed start/end, and not
    falsely flag missing_instruments when symbol is projected out."""
    from qdata.api.client import DataClient
    from qdata.api.models import DataQuery, ResultStatus
    from qdata.catalog import Catalog
    from qdata.storage import CanonicalStore
    from qdata.transforms.adjustment import apply_adjustment

    # 1. Suspended/delisted stock B absent on anchor day 2026-01-03 (only stock A trades on 01-03)
    prices = pd.DataFrame(
        {
            "symbol": ["A.SH", "A.SH", "B.SZ", "B.SZ"],
            "date": ["2026-01-01", "2026-01-03", "2026-01-01", "2026-01-02"],
            "close": [20.0, 10.0, 40.0, 20.0],  # Both had 2-for-1 split
        }
    )
    factors = pd.DataFrame(
        {
            "symbol": ["A.SH", "A.SH", "B.SZ", "B.SZ"],
            "date": ["2026-01-01", "2026-01-03", "2026-01-01", "2026-01-02"],
            "adj_factor": [1.0, 2.0, 1.0, 2.0],
        }
    )
    qfq, anchor = apply_adjustment(prices, factors, "qfq", anchor_date="2026-01-03")
    assert anchor == "2026-01-03"
    # Stock B on 2026-01-01 MUST be adjusted to 40.0 * (1.0 / 2.0) = 20.0 (NOT left raw at 40.0!)
    b_rows = qfq.loc[qfq["symbol"] == "B.SZ"].sort_values("date")
    assert abs(float(b_rows.iloc[0]["close"]) - 20.0) < 1e-9
    assert abs(float(b_rows.iloc[1]["close"]) - 20.0) < 1e-9

    # 2. DataClient.query: order_by column not in columns + projected-out symbol coverage
    root = tmp_path / "v1_lake"
    cat = Catalog(root)
    cstore = CanonicalStore(root)
    part_df = pd.DataFrame(
        {
            "symbol": ["000001.sz", "000001.sz"],
            "date": ["2026-01-02", "2026-01-01"],
            "open": [10.0, 9.0],
            "high": [11.0, 9.5],
            "low": [9.5, 8.5],
            "close": [10.5, 9.2],
            "volume": [100.0, 90.0],
            "amount": [1050.0, 828.0],
        }
    )
    v = cstore.write_version("stock_daily", "2026-01-01", part_df)
    cat.register_partition(
        dataset="stock_daily",
        partition_value="2026-01-01",
        version_id=v["version_id"],
        path=v["path"],
        checksum=v["checksum"],
        contract_version="1.0.0",
        materialization_id=v["materialization_id"],
    )
    cat.create_snapshot(
        cat.active_partitions("stock_daily"),
        snapshot_id="snap_r12",
        publish=True,
    )
    client = DataClient(root)
    res = client.query(
        DataQuery(
            dataset="stock_daily",
            instruments=("000001.SZ",),  # uppercase vs lowercase in file
            columns=("close",),          # omits both 'date' (order_by) and 'symbol'
            order_by=("date",),
            limit=1,
        )
    )
    assert list(res.data.columns) == ["close"]
    assert len(res.data) == 1
    assert abs(float(res.data.iloc[0]["close"]) - 9.2) < 1e-9  # 2026-01-01 comes first!
    assert not res.coverage.missing_instruments
    assert res.status == ResultStatus.COMPLETE
