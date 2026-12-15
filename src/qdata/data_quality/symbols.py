"""Symbol utilities for index constituents and stock listing."""

from __future__ import annotations

import logging
from pathlib import Path

import numpy as np
import pandas as pd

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
    symbols = set()
    try:
        from qdata.core.config import MARKET_DATA_DIR

        from qdata.core.store.parquet import is_valid_parquet_file

        daily_dir = Path(MARKET_DATA_DIR) / "daily" / "stock_daily"
        if daily_dir.exists():
            coarse = sorted(f for f in daily_dir.glob("*.parquet") if is_valid_parquet_file(f))
            files = coarse if coarse else sorted(
                f for f in daily_dir.glob("date=*/*.parquet") if is_valid_parquet_file(f)
            )
            for p in files:
                df = pd.read_parquet(p, columns=["symbol"])
                symbols.update(df["symbol"].dropna().unique().tolist())
    except Exception:
        pass
    return sorted(symbols)


def get_random_symbols(n: int = 10, seed: int = 42) -> list[str]:
    all_syms = get_all_stock_symbols()
    if not all_syms:
        return []
    rng = np.random.default_rng(seed)
    chosen = rng.choice(all_syms, size=min(n, len(all_syms)), replace=False)
    return [str(s) for s in chosen]
