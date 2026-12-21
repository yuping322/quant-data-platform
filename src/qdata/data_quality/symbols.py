"""Symbol utilities for index constituents and stock listing."""

from __future__ import annotations

import logging

import numpy as np
import pandas as pd

from qdata.data_quality._layout import get_market_data_dir, list_table_parquet_files

logger = logging.getLogger(__name__)


def get_index_constituents(index_symbol: str, date: str) -> list[str]:
    try:
        from qdata.data import DataSourceContext

        ds = DataSourceContext.get_data_source()
        comps = ds.get_index_components(index_symbol, date)
        if isinstance(comps, pd.DataFrame) and "symbol" in comps.columns:
            return comps["symbol"].dropna().unique().tolist()
        if isinstance(comps, list):
            return comps
    except Exception as e:
        logger.warning("Cannot get index constituents: %s", e)
    return []


def get_all_stock_symbols() -> list[str]:
    symbols: set[str] = set()
    daily_dir = get_market_data_dir() / "daily" / "stock_daily"
    if not daily_dir.exists():
        return []
    for p in list_table_parquet_files(daily_dir):
        try:
            df = pd.read_parquet(p, columns=["symbol"])
            symbols.update(df["symbol"].dropna().astype(str).unique().tolist())
        except Exception as e:
            logger.warning("Skipping unreadable shard %s: %s", p, e)
    return sorted(symbols)


def get_random_symbols(n: int = 10, seed: int = 42) -> list[str]:
    all_syms = get_all_stock_symbols()
    if not all_syms:
        return []
    rng = np.random.default_rng(seed)
    chosen = rng.choice(all_syms, size=min(n, len(all_syms)), replace=False)
    return [str(s) for s in chosen]
