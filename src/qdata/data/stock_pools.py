"""股票池解析（data 层）。

2026-07-31 从 `qdata.core.symbols` 下沉而来，以消除 `core → data` 的反向依赖。

迁移动机：`core.symbols.get_stock_pool()` 在函数体内 `from qdata.data import
get_index_components` 拉取指数成份股，本质是数据层调用；`core.symbols.get_commercial_symbols()`
与 `core.symbols.resolve_symbol_scope()` 又会走到 `get_stock_pool()`，把 core
锁死在 data 上。本文件把以下 6 个函数连同它们的私有 helper 整体迁到 data 层：

  - `get_stock_pool`              池名 → 股票列表（拉指数字段）
  - `get_commercial_symbols`      SMALL 池 + 全量 TXT 回落
  - `resolve_symbol_scope`        预设 scope（'commercial' / '900' / 'all'）
  - `_add_market_suffix`          6xxxxx 加 .SH，否则 .SZ
  - `_filter_by_prefix`           按前缀排除股票
  - `_filter_by_market_cap`       按市值过滤（小盘 25 等）

`STOCK_POOL_CONFIG` / `get_known_pools` / `_read_all_symbols_txt` /
`_get_symbols_with_data` / `_escape_sql_str` 这些纯元数据 / 纯本地 IO 留在
`core.symbols`，由本文件 `from qdata.core.symbols import ...` 反向消费
（data → core 是 Layer 0 内部的合法方向）。
"""

from __future__ import annotations

import logging
from pathlib import Path

import duckdb

from qdata.core.symbols import (
    CACHE_DIR,
    MARKET_DATA_DIR,
    STOCK_POOL_CONFIG,
    _get_symbols_with_data,
    _read_all_symbols_txt,
)

logger = logging.getLogger(__name__)

def get_stock_pool(pool_name: str, date: str | None = None) -> list[str]:
    """Resolve a named stock pool to a list of stock symbols.

    Fetches index constituents dynamically from the active data source,
    then applies any configured filters (exchange prefix, market cap).

    Args:
        pool_name: Pool name (case-insensitive). See STOCK_POOL_CONFIG.
        date: Date string YYYY-MM-DD. Passed to data source for constituent resolution.

    Returns:
        List of stock symbols with .SH/.SZ suffix.

    Raises:
        ValueError: If pool_name is unknown.
    """
    name = pool_name.upper()
    config = STOCK_POOL_CONFIG.get(name)
    if config is None:
        known = ", ".join(STOCK_POOL_CONFIG)
        msg = f"Unknown stock pool '{pool_name}'. Known pools: {known}"
        raise ValueError(msg)

    # Lazy import to avoid circular dependency
    from qdata.data import get_index_components as _gic  # noqa: PLC0415

    date_str = date or ""

    # Step 1: fetch constituents from all configured index codes
    all_raw: list[str] = []
    for idx_code in config["index_codes"]:
        raw = _gic(idx_code, date_str)
        # 兼容 list(契约)与 DataFrame(adapter fallback):用 len() 而非真值测试,
        # 否则空 DataFrame 会抛 "truth value of a DataFrame is ambiguous"。
        if raw is not None and len(raw) > 0:
            all_raw.extend(raw)

    if not all_raw:
        _msg = "No constituents found for pool '%s' (index: %s)"
        logger.warning(_msg, name, config["index_codes"])
        return []

    # Step 2: add market suffix + deduplicate
    symbols = sorted({_add_market_suffix(s) for s in all_raw})

    # Step 3: exchange-prefix filter
    exclude = config.get("exclude_prefixes")
    if exclude:
        symbols = _filter_by_prefix(symbols, exclude)

    # Step 4: market-cap filter (small_25 etc.)
    if config.get("type") == "market_cap":
        symbols = _filter_by_market_cap(
            symbols, date_str, config["max_market_cap"], config["top_n"]
        )

    logger.info("Pool '%s': %d symbols", name, len(symbols))
    return symbols


def _add_market_suffix(code: str) -> str:
    """Add market suffix to a raw stock code.

    6xxxxx -> .SH, everything else -> .SZ.
    Safe for codes that already carry a suffix (e.g. 000001.SZ -> 000001.SZ).
    """
    from ..core.market_rules import market_prefix

    raw = code.split(".", maxsplit=1)[0]
    return f"{raw}.{market_prefix(code, uppercase=True)}"


def _filter_by_prefix(symbols: list[str], exclude_prefixes: list[str]) -> list[str]:
    """Exclude symbols whose raw 6-digit code starts with any of the given prefixes."""
    return [
        s
        for s in symbols
        if not any(s.split(".")[0].startswith(p) for p in exclude_prefixes)
    ]


def _filter_by_market_cap(
    symbols: list[str], date: str, max_cap: float, top_n: int
) -> list[str]:
    """Filter symbols by market cap, return top N by circulating market cap.

    1. Query market_cap from stored valuation parquet for *date*.
    2. Keep symbols where market_cap < max_cap.
    3. Sort by circulating_market_cap ascending.
    4. Return top_n.

    Falls back to unfiltered list if valuation data is unavailable for that date.
    """
    if not symbols:
        return []
    from qdata.core.store.duckdb import build_parquet_from_clause
    from qdata.core.store.parquet import PartitionManager, is_valid_parquet_file

    _, val_loc, _ = PartitionManager(MARKET_DATA_DIR).resolve_table_location("stock_valuation", "daily")
    val_dir = val_loc if val_loc is not None else (MARKET_DATA_DIR / "daily" / "stock_valuation")
    partition_dir = val_dir / f"date={date}"
    is_coarse = False
    parquet_files: list[Path] = []
    if val_dir.is_file() and is_valid_parquet_file(val_dir):
        parquet_files = [val_dir]
        is_coarse = True
    else:
        if partition_dir.exists():
            parquet_files = sorted(
                p for p in partition_dir.glob("*.parquet") if is_valid_parquet_file(p)
            )
        if not parquet_files:
            parquet_files = sorted(
                p for p in val_dir.glob("*.parquet") if is_valid_parquet_file(p)
            )
            is_coarse = True
    if not parquet_files:
        logger.warning(
            "Valuation data not found in %s, skipping market-cap filter",
            partition_dir if not is_coarse else val_dir,
        )
        return symbols

    con = duckdb.connect()
    try:
        placeholders = ", ".join("?" for _ in symbols)
        _tbl = build_parquet_from_clause(
            parquet_files, hive_partitioning=not is_coarse, union_by_name=True
        )
        _cond = f"symbol IN ({placeholders})"
        params: list = [*symbols]
        if is_coarse:
            _cond = f"CAST(date AS DATE) = CAST(? AS DATE) AND {_cond}"
            params = [date, *symbols]
        # ruff: noqa: S608
        sql = (
            f"SELECT symbol, market_cap, circulating_market_cap "
            f"FROM {_tbl} "
            f"WHERE {_cond} "
            f"AND market_cap IS NOT NULL "
            f"AND market_cap < ? "
            f"ORDER BY circulating_market_cap ASC "
            f"LIMIT ?"
        )
        rows = con.execute(sql, [*params, max_cap, top_n]).fetchall()
        return [r[0] for r in rows]
    except Exception:
        logger.warning("Failed to query market-cap data for %s", date)
        return symbols
    finally:
        con.close()


# ═══════════════════════════════════════════════════════════════════════════════
# Default symbol loading
# ═══════════════════════════════════════════════════════════════════════════════

def get_commercial_symbols() -> list[str]:
    """Get stock symbols via the SMALL pool, falling back to all_symbols.txt."""
    syms = get_stock_pool("SMALL")
    if not syms:
        syms = _read_all_symbols_txt()
    logger.info("Commercial symbols: %d", len(syms))
    return syms

def resolve_symbol_scope(scope: str) -> list[str]:
    """Resolve a predefined symbol scope to a list of symbols.

    Supported scopes:
      - '900': 900 stocks from factors_20240102.csv
      - 'commercial': SMALL pool with all_symbols.txt fallback (default)
      - 'all': all symbols with market data
    """
    if scope == "commercial":
        return get_commercial_symbols()

    if scope == "900":
        sym_file = CACHE_DIR / "ml_data" / "factors" / "2024" / "factors_20240102.csv"
        if not sym_file.exists():
            logger.warning(
                "900 symbols file not found: %s, falling back to commercial", sym_file
            )
            return get_commercial_symbols()
        symbols = []
        with open(sym_file) as f:
            next(f)  # skip header
            for line in f:
                sym = (
                    line.split(",")[0]
                    .strip()
                    .replace(".XSHE", ".SZ")
                    .replace(".XSHG", ".SH")
                )
                symbols.append(sym)
        logger.info("Scope '900': %d symbols", len(symbols))
        return symbols

    if scope == "all":
        return [
            s["symbol"]
            for s in _get_symbols_with_data(str(MARKET_DATA_DIR), min_days=60)
        ]

    logger.warning("Unknown scope '%s', falling back to commercial", scope)
    return get_commercial_symbols()

