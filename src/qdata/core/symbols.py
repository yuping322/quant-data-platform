"""Shared symbol utilities.

Functions for loading and resolving stock symbol lists.
Used by both data_download (downloading) and factor_compute (computing).
"""

from __future__ import annotations

import logging
from pathlib import Path

import duckdb

from .config import ALL_SYMBOLS_FILE, CACHE_DIR as CACHE_DIR, LOOKBACK_DAYS, MARKET_DATA_DIR

logger = logging.getLogger(__name__)

# ═══════════════════════════════════════════════════════════════════════════════
# Stock Pool System
# ═══════════════════════════════════════════════════════════════════════════════

STOCK_POOL_CONFIG: dict[str, dict] = {
    "HS300": {
        "type": "index",
        "index_codes": ["000300.SH"],
        "desc": "沪深300",
    },
    "ZZ500": {
        "type": "index",
        "index_codes": ["000905.SH"],
        "desc": "中证500",
    },
    "ZZ800": {
        "type": "index",
        "index_codes": ["000906.SH"],
        "desc": "中证800",
    },
    "SZ50": {
        "type": "index",
        "index_codes": ["000016.SH"],
        "desc": "上证50",
    },
    "ZZ1000": {
        "type": "index",
        "index_codes": ["000852.SH"],
        "desc": "中证1000",
    },
    "KC50": {
        "type": "index",
        "index_codes": ["000688.SH"],
        "desc": "科创50",
    },
    "CYBZ": {
        "type": "index",
        "index_codes": ["399006.SZ"],
        "desc": "创业板指",
    },
    "CYBZ_ALL": {
        "type": "index",
        "index_codes": ["399102.SZ"],
        "desc": "创业板综",
    },
    "ZXBZ": {
        "type": "index",
        "index_codes": ["399005.SZ"],
        "desc": "中小板指",
    },
    "A": {
        "type": "filtered",
        "index_codes": ["000002.SH", "399107.SZ"],
        "exclude_prefixes": ["68", "4", "8"],
        "desc": "全A（剔除科创板/三板/北交所）",
    },
    "AA": {
        "type": "filtered",
        "index_codes": ["000985.SH"],
        "exclude_prefixes": ["3", "68", "4", "8"],
        "desc": "中证全指（剔除创业板/科创板/三板/北交所）",
    },
    "SMALL": {
        "type": "filtered",
        "index_codes": ["399101.SZ"],
        "exclude_prefixes": ["68", "4", "8"],
        "desc": "中小盘（中小板综指，剔除科创板/三板/北交所）",
    },
    "GZ2000": {
        "type": "index",
        "index_codes": ["399303.SZ"],
        "desc": "国证2000",
    },
}


def get_known_pools() -> list[str]:
    """Return list of known stock pool names."""
    return list(STOCK_POOL_CONFIG)


# ═══════════════════════════════════════════════════════════════════════════════
# Default symbol loading
# ═══════════════════════════════════════════════════════════════════════════════


def _read_all_symbols_txt() -> list[str]:
    """Read symbols from all_symbols.txt, with market-data fallback."""
    if not ALL_SYMBOLS_FILE.exists():
        logger.warning("all_symbols.txt not found, falling back to market data")
        return [
            s["symbol"]
            for s in _get_symbols_with_data(str(MARKET_DATA_DIR), min_days=60)
        ]
    with open(ALL_SYMBOLS_FILE) as f:
        return sorted(
            line.strip() for line in f if line.strip() and not line.startswith("#")
        )


def _get_symbols_with_data(data_dir: str, min_days: int = LOOKBACK_DAYS) -> list[dict]:
    from .store.duckdb import build_parquet_from_clause
    from .store.parquet import PartitionManager, is_valid_parquet_file

    _, loc, is_flat = PartitionManager(Path(data_dir)).resolve_table_location(
        "stock_daily", "daily"
    )
    if loc is None:
        base = Path(data_dir) / "daily" / "stock_daily"
        logger.warning("stock_daily directory not found: %s", base)
        return []
    files = (
        [loc]
        if is_flat
        else sorted(fp for fp in loc.rglob("*.parquet") if is_valid_parquet_file(fp))
    )
    if not files:
        return []
    from_clause = build_parquet_from_clause(
        files, hive_partitioning=True, union_by_name=True
    )
    con = duckdb.connect()
    try:
        # ruff: noqa: S608
        query = f"""
            SELECT symbol, MIN(date) as first_date, MAX(date) as last_date,
                   COUNT(DISTINCT date) as num_dates
            FROM {from_clause}
            GROUP BY symbol
            HAVING num_dates >= {int(min_days)}
            ORDER BY num_dates DESC
        """
        rows = con.execute(query).fetchall()
    finally:
        con.close()
    return [
        {
            "symbol": r[0],
            "first_date": str(r[1]),
            "last_date": str(r[2]),
            "num_dates": r[3],
        }
        for r in rows
    ]


def _escape_sql_str(s: str) -> str:
    return s.replace("'", "''")


def normalize_stock_symbol(raw: str) -> str:
    """标准化股票代码为 ``000001.SZ`` / ``600000.SH`` 格式（与股票池后缀一致）。"""
    from .field_mapping import normalize_symbol

    s = str(raw).strip()
    if s.isdigit() and len(s) < 6:
        s = s.zfill(6)
    return normalize_symbol(s)


# ═══════════════════════════════════════════════════════════════════════════════
# Universe Resolver — used by auto_update / fill_gaps instead of hardcoded checks
# ═══════════════════════════════════════════════════════════════════════════════


def _read_codes_from_meta(list_dirs: list, code_cols: tuple[str, ...]) -> list[str]:
    """Read entity codes from meta list tables (union across dirs).

    Each dir is a Hive-partitioned meta table (e.g. etf_list); the first
    matching code column per dir is used.
    """
    import pandas as pd

    codes: set[str] = set()
    from .store.parquet import PartitionManager, is_valid_parquet_file

    for list_dir in list_dirs:
        list_path = Path(list_dir)
        parquet_files: list[Path] = []
        if list_path.is_dir():
            parquet_files = [
                p for p in sorted(list_path.rglob("*.parquet")) if is_valid_parquet_file(p)
            ]
        elif list_path.is_file() and is_valid_parquet_file(list_path):
            parquet_files = [list_path]
        elif list_path.with_suffix(".parquet").is_file() and is_valid_parquet_file(
            list_path.with_suffix(".parquet")
        ):
            parquet_files = [list_path.with_suffix(".parquet")]
        else:
            # Fallback across storage layers (e.g. meta -> daily/event)
            _, resolved, is_flat = PartitionManager(
                list_path.parent.parent
            ).resolve_table_location(list_path.name, list_path.parent.name)
            if resolved is not None:
                parquet_files = (
                    [resolved]
                    if is_flat
                    else [
                        p
                        for p in sorted(resolved.rglob("*.parquet"))
                        if is_valid_parquet_file(p)
                    ]
                )
        if not parquet_files:
            continue
        df = pd.concat([pd.read_parquet(p) for p in parquet_files], ignore_index=True)
        for col in code_cols:
            if col in df.columns:
                codes.update(str(v) for v in df[col].dropna().unique())
                break
    return sorted(codes)


SUPPORTED_UNIVERSES: frozenset[str] = frozenset(
    {"stocks", "indices", "futures", "etf", "fund", "cbond", "all", "all_symbols"}
)


def get_symbols_for_universe(
    universe: str,
    max_symbols: int | None = None,
    market_data_dir: Path | None = None,
) -> list[str]:
    """Resolve symbol list for a given universe type.

    Args:
        universe: Universe type string (e.g., 'stocks', 'etf', 'fund', 'cbond', 'futures', 'indices')
        max_symbols: If set, truncate to this many symbols (used by backfill_runner legacy)

    Returns:
        List of symbol codes appropriate for this universe.
        Empty list when the universe's meta list table has no data yet
        (caller should sync fund_list/etf_list/convert_bond_list first).
    """
    from .config import (
        ALL_SYMBOLS_FILE,
        INDICES,
        COMMODITY_FUTURES_AKS_CODES,
        MARKET_DATA_DIR,
    )

    if universe == "stocks":
        if ALL_SYMBOLS_FILE.exists():
            symbols = [
                s.strip()
                for s in ALL_SYMBOLS_FILE.read_text().splitlines()
                if s.strip() and not s.startswith("#")
            ]
        else:
            # 与 data_download.config.DEFAULT_SYMBOLS 一致；core 不得反向依赖
            # data_download（tach 边界），故在此内联
            symbols = ["002001.SZ", "002415.SZ", "002594.SZ"]
        if max_symbols is not None:
            symbols = symbols[:max_symbols]
        return symbols

    if universe == "indices":
        return list(INDICES)

    if universe == "futures":
        return list(COMMODITY_FUTURES_AKS_CODES)

    data_dir = Path(market_data_dir) if market_data_dir is not None else MARKET_DATA_DIR

    if universe == "etf":
        return _read_codes_from_meta(
            [data_dir / "meta" / "etf_list"], ("etf_code", "ts_code")
        )

    if universe == "fund":
        # ETF 也是基金：fund_nav/fund_portfolio 的 universe 取两表并集
        return _read_codes_from_meta(
            [
                data_dir / "meta" / "fund_list",
                data_dir / "meta" / "etf_list",
            ],
            ("fund_code", "etf_code", "ts_code"),
        )

    if universe == "cbond":
        return _read_codes_from_meta(
            [data_dir / "meta" / "convert_bond_list"], ("bond_code",)
        )

    if universe in ("all", "all_symbols"):
        return get_symbols_for_universe("stocks", max_symbols=max_symbols)

    logger.warning(
        "Unknown universe '%s' (supported: %s), falling back to stocks",
        universe,
        sorted(SUPPORTED_UNIVERSES),
    )
    return get_symbols_for_universe("stocks", max_symbols=max_symbols)
