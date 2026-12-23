"""Regression tests for v4.4 live 40-table data lake audit & framework hardening."""

from __future__ import annotations

from datetime import date, timedelta
from pathlib import Path

import pandas as pd
import pytest

from qdata.core.store.duckdb import DuckDBEngine
from qdata.core.store.parquet import PartitionManager
from qdata.data.session_cache import SessionDataSource
from qdata.data.storage import StorageDataSource
from qdata.data_quality._layout import DEFAULT_DATE_COLS, extract_latest_date
from qdata.data_quality.freshness import (
    audit_stale_threshold,
    get_freshness,
    resolve_effective_layer,
    score_for_days_since,
    status_for_days_since,
)
from qdata.data_quality.inventory import _size_mb
from qdata.schemas import get_table_schema


def test_partition_manager_resolves_fallback_layers_flat_and_arbitrary_coarse_shards(
    tmp_path: Path,
):
    # 1. Fallback layer: dividend registered in meta, physically in event/dividend/2015_2026.parquet
    div_dir = tmp_path / "event" / "dividend"
    div_dir.mkdir(parents=True)
    pd.DataFrame(
        {"symbol": ["000001.SZ"], "ex_date": ["2026-06-15"], "cash_div": [0.25]}
    ).to_parquet(div_dir / "2015_2026.parquet", index=False)

    # 2. Fallback layer + flat file: gdp_data registered in daily, physically macro/gdp_data.parquet
    macro_dir = tmp_path / "macro"
    macro_dir.mkdir(parents=True)
    pd.DataFrame({"date": ["2026-09-30"], "gdp": [100.0]}).to_parquet(
        macro_dir / "gdp_data.parquet", index=False
    )

    # 3. Sub-part split coarse shard: daily/stock_daily/2026_Q4_p2b.parquet
    sd_dir = tmp_path / "daily" / "stock_daily"
    sd_dir.mkdir(parents=True)
    pd.DataFrame(
        {
            "symbol": ["000001.SZ"],
            "date": ["2026-12-18"],
            "open": [10.0],
            "high": [10.5],
            "low": [9.8],
            "close": [10.2],
            "volume": [1000.0],
            "amount": [10200.0],
            "adjust": ["none"],
        }
    ).to_parquet(sd_dir / "2026_Q4_p2b.parquet", index=False)

    # 4. Yearly shard outside YEARLY_BUCKET_TABLES: quarterly/financial_cashflow/2026.parquet
    cf_dir = tmp_path / "quarterly" / "financial_cashflow"
    cf_dir.mkdir(parents=True)
    pd.DataFrame(
        {
            "symbol": ["000001.SZ"],
            "report_date": ["2026-09-30"],
            "report_type": ["1"],
            "n_cashflow_act": [500.0],
        }
    ).to_parquet(cf_dir / "2026.parquet", index=False)

    pm = PartitionManager(tmp_path)

    layer, loc, is_flat = pm.resolve_table_location("dividend", "meta")
    assert layer == "event"
    assert loc == div_dir
    assert is_flat is False
    assert len(pm.list_coarse_partition_files("dividend", "meta", "ex_date", "2026-06-15")) == 1

    layer2, loc2, is_flat2 = pm.resolve_table_location("gdp_data", "daily")
    assert layer2 == "macro"
    assert loc2 == macro_dir / "gdp_data.parquet"
    assert is_flat2 is True
    assert pm.list_all_partitions("gdp_data", "daily", "date") == ["2026-09-30"]

    assert len(pm.list_coarse_partition_files("stock_daily", "daily", "date", "2026-12-18")) == 1
    assert pm.list_all_partitions("financial_cashflow", "quarterly", "report_date") == ["2026-09-30"]
    assert (
        len(
            pm.list_coarse_partition_files(
                "financial_cashflow", "quarterly", "report_date", "2026-09-30"
            )
        )
        == 1
    )


def test_duckdb_engine_query_and_batch_load_resolve_fallback_and_flat_files(tmp_path: Path):
    div_dir = tmp_path / "event" / "dividend"
    div_dir.mkdir(parents=True)
    pd.DataFrame(
        {"symbol": ["000001.SZ"], "ex_date": ["2026-06-15"], "cash_div": [0.25]}
    ).to_parquet(div_dir / "2015_2026.parquet", index=False)

    macro_dir = tmp_path / "macro"
    macro_dir.mkdir(parents=True)
    pd.DataFrame({"date": ["2026-09-30"], "gdp": [123.4]}).to_parquet(
        macro_dir / "gdp_data.parquet", index=False
    )

    engine = DuckDBEngine(tmp_path)
    df_div = engine.query("dividend", "meta")
    assert len(df_div) == 1
    assert df_div.iloc[0]["symbol"] == "000001.SZ"

    df_gdp = engine.query("gdp_data", "daily")
    assert len(df_gdp) == 1
    assert float(df_gdp.iloc[0]["gdp"]) == pytest.approx(123.4)

    df_bl = engine.batch_load(
        table="meta/dividend",
        symbols=["000001.SZ"],
        date_col="ex_date",
        date_start="2025-01-01",
        date_end="2026-12-31",
    )
    assert len(df_bl) == 1


def test_storage_get_stock_daily_coarse_single_and_batch_adjust_fallback(tmp_path: Path):
    sd_dir = tmp_path / "daily" / "stock_daily"
    sd_dir.mkdir(parents=True)
    pd.DataFrame(
        {
            "symbol": ["000001.SZ", "000001.SZ", "600519.SH"],
            "date": ["2026-12-17", "2026-12-18", "2026-12-18"],
            "open": [10.0, 10.2, 1500.0],
            "high": [10.4, 10.5, 1520.0],
            "low": [9.9, 10.1, 1490.0],
            "close": [10.2, 10.4, 1510.0],
            "volume": [1000.0, 1200.0, 500.0],
            "amount": [10200.0, 12480.0, 755000.0],
            "adjust": ["none", "none", "none"],
            "turnover_rate": [None, None, None],
        }
    ).to_parquet(sd_dir / "2026_Q4_p2b.parquet", index=False)

    sds = StorageDataSource(base_dir=tmp_path)
    # Single-symbol default adjust='qfq' must read coarse shard and fall back to 'none'
    df_single = sds.get_stock_daily("000001.SZ", "2026-12-01", "2026-12-18")
    assert len(df_single) == 2

    # Batch mode default adjust='qfq' must also fall back to 'none'
    res_batch = sds.get_stock_daily(["000001.SZ", "600519.SH"], "2026-12-01", "2026-12-18")
    assert len(res_batch["000001.SZ"]) == 2
    assert len(res_batch["600519.SH"]) == 1


def test_storage_readers_for_six_previously_unimplemented_lake_tables(tmp_path: Path):
    (tmp_path / "meta" / "etf_list").mkdir(parents=True)
    pd.DataFrame({"etf_code": ["510300.SH"], "name": ["HS300 ETF"]}).to_parquet(
        tmp_path / "meta" / "etf_list" / "data.parquet", index=False
    )
    (tmp_path / "daily" / "block_trade").mkdir(parents=True)
    pd.DataFrame(
        {"symbol": ["000001.SZ"], "date": ["2026-12-18"], "price": [10.1], "volume": [100.0]}
    ).to_parquet(tmp_path / "daily" / "block_trade" / "2026.parquet", index=False)

    sds = StorageDataSource(base_dir=tmp_path)
    assert len(sds.get_etf_list()) == 1
    assert len(sds.get_block_trade("2026-12-18")) == 1


def test_layer_aware_freshness_and_effective_layer_ssot(tmp_path: Path):
    # Quarterly Q3 data 85 days old is completely fresh (<=120d)
    assert score_for_days_since(85, layer="quarterly") == 1.0
    assert status_for_days_since(85, layer="quarterly") == "fresh"
    # Monthly macro data 25 days old is completely fresh (<=45d)
    assert score_for_days_since(25, layer="macro") == 1.0
    assert status_for_days_since(25, layer="macro") == "fresh"
    # Monthly-TTL table in daily/ (index_weight has ttl_hours=720) maps to macro cadence
    assert resolve_effective_layer("daily", "index_weight") == "macro"
    assert audit_stale_threshold("quarterly", "quarterly") == 220
    assert audit_stale_threshold("event", "daily") == 120

    # effective_date in DEFAULT_DATE_COLS supports meta/name_history
    assert "effective_date" in DEFAULT_DATE_COLS
    nh_dir = tmp_path / "meta" / "name_history"
    nh_dir.mkdir(parents=True)
    recent = (date.today() - timedelta(days=5)).isoformat()
    pd.DataFrame(
        {"symbol": ["000001.SZ"], "effective_date": [recent], "name": ["平安银行"]}
    ).to_parquet(nh_dir / "data.parquet", index=False)
    latest, n = extract_latest_date(nh_dir)
    assert latest is not None and latest.isoformat() == recent and n == 1
    info = get_freshness(nh_dir, "meta")
    assert info.status == "fresh"


def test_inventory_size_mb_follows_symlinks(tmp_path: Path):
    real_file = tmp_path / "real.parquet"
    real_file.write_bytes(b"x" * (2 * 1024 * 1024))
    link_dir = tmp_path / "linked"
    link_dir.mkdir()
    (link_dir / "shard.parquet").symlink_to(real_file)
    assert _size_mb(link_dir) >= 1.9


def test_quarterly_extra_where_accepts_tushare_consolidated_code_1_and_session_no_recursion(
    tmp_path: Path,
):
    for tbl in ("financial_income", "financial_balance", "financial_cashflow"):
        schema = get_table_schema(tbl)
        assert schema is not None
        assert "'1'" in schema.session_cache_extra_where

    # Partial init of SessionDataSource must raise clean TypeError without RecursionError
    sds = StorageDataSource(base_dir=tmp_path)
    with pytest.raises(TypeError):
        SessionDataSource(sds)  # type: ignore[call-arg]


def test_store_manager_has_partition_coarse_flat_and_fallback(tmp_path: Path):
    sd_dir = tmp_path / "daily" / "stock_daily"
    sd_dir.mkdir(parents=True)
    pd.DataFrame(
        {
            "symbol": ["000001.SZ"],
            "date": ["2026-12-18"],
            "open": [10.0],
            "high": [10.5],
            "low": [9.8],
            "close": [10.2],
            "volume": [1000.0],
            "amount": [10200.0],
            "adjust": ["none"],
        }
    ).to_parquet(sd_dir / "2026_Q4_p2b.parquet", index=False)

    macro_dir = tmp_path / "macro"
    macro_dir.mkdir(parents=True)
    pd.DataFrame({"date": ["2026-09-30"], "gdp": [100.0]}).to_parquet(
        macro_dir / "gdp_data.parquet", index=False
    )

    sds = StorageDataSource(base_dir=tmp_path)
    sm = sds._manager
    assert sm.has_partition("stock_daily", "2026-12-18") is True
    assert sm.has_partition("stock_daily", "2026-12-19") is False
    assert sm.has_partition("gdp_data", "2026-09-30") is True


def test_storage_get_stock_list_and_pit_index_components_fallback(tmp_path: Path):
    si_dir = tmp_path / "meta" / "stock_info"
    si_dir.mkdir(parents=True)
    pd.DataFrame(
        {"symbol": ["600519.SH", "000001.SZ"], "name": ["贵州茅台", "平安银行"]}
    ).to_parquet(si_dir / "data.parquet", index=False)

    iw_dir = tmp_path / "daily" / "index_weight"
    iw_dir.mkdir(parents=True)
    pd.DataFrame(
        {
            "index_code": ["000300.SH", "000300.SH", "000300.SH"],
            "symbol": ["000001.SZ", "600519.SH", "300750.SZ"],
            "date": ["2026-11-30", "2026-11-30", "2026-12-31"],
            "weight": [1.0, 2.0, 3.0],
        }
    ).to_parquet(iw_dir / "index_weight.parquet", index=False)

    sds = StorageDataSource(base_dir=tmp_path)
    assert sds.get_stock_list() == ["000001.SZ", "600519.SH"]
    # Strict PIT: querying 2026-12-18 must pick 2026-11-30 constituents and NOT leak 2026-12-31
    comps = sds.get_index_components("000300.SH", "2026-12-18")
    assert comps == ["000001.SZ", "600519.SH"]


def test_session_lazy_batch_load_first_miss_and_date_keyed_forward(tmp_path: Path):
    nh_dir = tmp_path / "meta" / "name_history"
    nh_dir.mkdir(parents=True)
    pd.DataFrame(
        {
            "symbol": ["000001.SZ"],
            "effective_date": ["2012-08-02"],
            "name": ["平安银行"],
        }
    ).to_parquet(nh_dir / "data.parquet", index=False)

    dt_dir = tmp_path / "daily" / "dragon_tiger"
    dt_dir.mkdir(parents=True)
    pd.DataFrame(
        {
            "symbol": ["000001.SZ"],
            "date": ["2026-12-18"],
            "reason": ["涨幅偏离值达7%"],
        }
    ).to_parquet(dt_dir / "2026.parquet", index=False)

    sds = StorageDataSource(base_dir=tmp_path)
    sess = SessionDataSource(sds, symbols=["000001.SZ"], end_date="2026-12-18")
    # First miss on meta/name_history must immediately return historical row (no stale cache_dict / lookback cutoff)
    nh = sess.get_name_history("000001.SZ")
    assert len(nh) == 1
    # Date-keyed method get_dragon_tiger_list(date) must forward to base DS rather than treating date as symbol
    dt_df = sess.get_dragon_tiger_list("2026-12-18")
    assert len(dt_df) == 1


def test_storage_limit_pools_tushare_codes_and_industry_code_fallback(tmp_path: Path):
    ld_dir = tmp_path / "daily" / "limit_data"
    ld_dir.mkdir(parents=True)
    pd.DataFrame(
        {
            "date": ["2026-12-18", "2026-12-18", "2026-12-18"],
            "symbol": ["000001.SZ", "000002.SZ", "000003.SZ"],
            "limit_type": ["U", "Z", "D"],
        }
    ).to_parquet(ld_dir / "2026.parquet", index=False)

    ind_dir = tmp_path / "daily" / "industry_daily"
    ind_dir.mkdir(parents=True)
    pd.DataFrame(
        {
            "industry_code": ["801001.SI"],
            "industry_name": ["申万50"],
            "date": ["2026-12-18"],
            "close": [3800.0],
        }
    ).to_parquet(ind_dir / "2026.parquet", index=False)

    sds = StorageDataSource(base_dir=tmp_path)
    assert len(sds.get_limit_up_pool("2026-12-18")) == 1
    assert len(sds.get_limit_up_pool("2026-12-18", "broken")) == 1
    assert len(sds.get_limit_down_pool("2026-12-18")) == 1
    assert len(sds.get_industry_daily("申万50", "2026-12-01", "2026-12-18")) == 1
    assert len(sds.get_industry_daily("801001.SI", "2026-12-01", "2026-12-18")) == 1
