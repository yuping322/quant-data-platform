"""因子计算会话缓存层

在 compute_factors() 开始前一次性预加载行情+估值数据到内存，
所有因子共用同一份数据，将 520 万次 Parquet IO 降为个位数。

使用方法:
    from qdata.data.session_cache import SessionDataSource
    from qdata.core.config import DEFAULT_COMPUTE_DATE
    base_ds = DataSourceContext.get_data_source()
    ds = SessionDataSource(base_ds, symbols, end_date=DEFAULT_COMPUTE_DATE)
    DataSourceContext.set_data_source(ds)
    # ... 执行计算 ...
    DataSourceContext.set_data_source(base_ds)
"""

from __future__ import annotations

from pathlib import Path

from qdata.core.config import MARKET_DATA_DIR

import logging
import threading
from collections import defaultdict
from typing import TYPE_CHECKING, Any

import pandas as pd

from ..core.fin_cache import (
    _df_key,
    _norm_balance_cache,
    _norm_cashflow_cache,
    _norm_income_cache,
)
from ..core.fin_cache import (
    clear as _clear_fin_cache,
)
from qdata.schemas import TABLES as _TABLES
from qdata.schemas import build_method_table_map
from ..core.store import DuckDBEngine

if TYPE_CHECKING:
    from ..core.types import FinancialTable, ReportPeriod

from ..core.fin_normalize import (
    _normalize_balance,
    _normalize_cashflow,
    _normalize_income,
)

logger = logging.getLogger(__name__)

DAILY_COLS = [
    "symbol",
    "date",
    "open",
    "high",
    "low",
    "close",
    "volume",
    "amount",
    "turnover_rate",
    "adjust",
]
VALUATION_COLS = [
    "symbol",
    "date",
    "pe_ratio",
    "pb_ratio",
    "ps_ratio",
    "pcf_ratio",
    "market_cap",
    "circulating_market_cap",
]

# 预加载的最大历史天数（覆盖 Vol250 / 52Week 等大窗口因子 + 余量）
MAX_DAILY_LOOKBACK = 400

# 懒缓存写回的大小阈值（超过此大小的结果不写回 _raw_cache，避免内存泄漏）
_MAX_LAZY_CACHE_BYTES = 50 * 1024 * 1024  # 50MB


def _slice_by_date(df, start_date, end_date):
    """按日期范围切片 DataFrame（index 须为 DatetimeIndex）。"""
    if df is None or df.empty:
        return df
    if end_date and start_date:
        mask = (df.index >= pd.Timestamp(start_date)) & (
            df.index <= pd.Timestamp(end_date)
        )
        return df[mask]
    if end_date:
        return df[df.index <= pd.Timestamp(end_date)]
    if start_date:
        return df[df.index >= pd.Timestamp(start_date)]
    return df


def _should_lazy_cache(df) -> bool:
    """判断是否值得将结果懒缓存到 _raw_cache。

    超过 _MAX_LAZY_CACHE_BYTES 的结果不写回，避免大表（如 money_flow）
    全量缓存导致内存膨胀。
    """
    if df is None:
        return False
    try:
        size = df.memory_usage(deep=True).sum()
        return size <= _MAX_LAZY_CACHE_BYTES
    except Exception:
        return True


# 无 symbol 列的宏数据方法（预加载+懒缓存，避免逐因子重复 DuckDB 查询）
# 注意：仅包含无必需 positional 参数的 "纯时序" 方法（start_date/end_date 即可拉取）。
# `get_macro_indicator` / `get_macro_series` 因需 `indicator_type` / `indicators` 参数，
# 无法用统一的 (start_date, end_date) 批量预热，下游应直接调 router 透传，不入此 list。
_KNOWN_MACRO_NO_SYMBOL = {
    "get_bond_yield",
    "get_cpi_data",
    "get_ppi_data",
    "get_pmi_index",
    "get_gdp",
    "get_foreign_trade",
    "get_m2_supply",
    "get_social_financing",
    "get_shibor_rate",
    "get_gold_price",
    "get_crude_oil",
    "get_currency_exchange_rate",
    "get_industrial_production",
}


def _coalesce_vol(df: pd.DataFrame) -> pd.DataFrame:
    """兼容 vol→volume 列名差异（部分数据源 parquet 使用 vol 列名）"""
    if df.empty:
        return df
    if "vol" in df.columns:
        if "volume" in df.columns:
            df["volume"] = df["volume"].fillna(df["vol"])
        else:
            df = df.rename(columns={"vol": "volume"})
        df = df.drop(columns=["vol"], errors="ignore")
    return df


# 复权方式回退链：qfq 历史覆盖严重残缺（多数 symbol 仅 ~15 天），
# 自动回退到 hfq（~385 天）；hfq 仍不足时回退到 none（~2648 天完整历史）。
# 阈值取 60：覆盖 TA-Lib 默认最长窗口（SMA_60 / CMO_60 / ATR_21 + 预热）。
_ADJUST_FALLBACK_CHAIN: dict[str, str] = {"qfq": "hfq", "hfq": "none"}
_FALLBACK_MIN_DAYS = 60


class SessionDataSource:
    """因子计算会话缓存层。

    包装 StorageDataSource，按日期预加载数据到内存，
    使得 1016 因子 × 5128 股票的重复读取降为 2 次 DuckDB 查询。

    `__getattr__` 将未缓存的方法自动透传给原始 StorageDataSource，
    因此只有 stock_daily 和 valuation 从缓存走，其余保持原样。
    """

    def __init__(
        self,
        base_ds,
        symbols: list[str],
        end_date: str,
        max_daily_count: int = MAX_DAILY_LOOKBACK,
        *,
        lookback_start: str | None = None,
        fin_lookback_start: str | None = None,
    ):
        self._ds = base_ds
        self._daily: dict[str, dict[str, pd.DataFrame]] = {}
        self._valuation: dict[str, pd.DataFrame] = {}
        self._index_daily: dict[str, pd.DataFrame] = {}
        self._raw_cache: dict[str, dict[str, pd.DataFrame]] = {}
        self._macro_cache: dict[str, pd.DataFrame] = {}
        self._industry: dict[str, dict] = {}
        self._trading_calendar: pd.DatetimeIndex | None = None
        self._ttm_cache: dict[str, dict[str, pd.DataFrame]] = {}
        self._full_table_cache: dict[str, pd.DataFrame] = {}
        self._misc_cache: dict[str, dict] = {}
        self._cache_stats: defaultdict[str, defaultdict[str, int]] = defaultdict(
            lambda: defaultdict(int)
        )
        self._end_date = end_date
        self._daily_full_scan_ok = False  # set True after first full scan succeeds

        # Clear financial compute cache from previous session
        _clear_fin_cache()

        # Normalize to UPPER — market_data/daily/* parquet stores UPPERCASE symbols
        # (e.g. 000001.SZ, 000300.SH). DuckDB IN-clause comparisons are
        # case-sensitive, so callers must hand the same case as on disk.
        # all_symbols.txt may contain lowercase — normalize here so downstream
        # batch_load IN-clause matches the parquet symbol column.
        symbols = [s.upper() if isinstance(s, str) else s for s in symbols]

        mgr = getattr(base_ds, "_manager", None)
        if mgr is not None and hasattr(mgr, "base_dir"):
            self._base_dir = str(mgr.base_dir)
        else:
            self._base_dir = str(MARKET_DATA_DIR)

        self._engine = DuckDBEngine(self._base_dir, memory_limit="512MB")

        # 行情 lookback: 默认 end_date - 24 个月，可由调用方覆盖
        if lookback_start is None:
            lb = (pd.Timestamp(end_date) - pd.DateOffset(days=int(max_daily_count * 1.5))).strftime(
                "%Y-%m-%d"
            )
        else:
            lb = lookback_start
        # 财务数据 lookback: 默认 end_date - 3 年，可由调用方覆盖
        if fin_lookback_start is None:
            f_lb = (pd.Timestamp(end_date) - pd.DateOffset(years=3)).strftime(
                "%Y-%m-%d"
            )
        else:
            f_lb = fin_lookback_start
        self._fin_lookback = f_lb

        # 存储供首次 miss → batch 加载使用
        self._symbols = list(symbols)
        self._lookback_start = lb

        self._empty_tables: set[str] = set()
        self._daily_lock = threading.RLock()
        self._valuation_lock = threading.RLock()
        self._index_lock = threading.RLock()
        self._batch_lock = self._daily_lock
        self._daily_partition_scan_failed = False
        self._warned_no_symbol: set[str] = set()
        self._daily_exhausted: dict[
            str, pd.Timestamp
        ] = {}  # symbol -> earliest loaded date known

        # 构建表元信息映射，供 batch 加载用
        self._table_info: dict[str, dict] = {}
        for t in _TABLES.list_all().values():
            if t.provider_method:
                self._table_info[t.name] = {
                    "path": f"{t.storage_layer}/{t.name}",
                    "date_col": t.partition_by,
                    "freq": "QE" if t.frequency == "quarterly" else "D",
                    "flat_file": t.session_cache_flat_file,
                    "extra_where": t.session_cache_extra_where,
                }

        # ── 并行预加载：daily / valuation / index / raw / macro 互不依赖 ──
        from concurrent.futures import ThreadPoolExecutor

        with ThreadPoolExecutor(max_workers=4) as _pool:
            _futs = []
            _futs.append(
                _pool.submit(
                    self._preload_daily,
                    symbols,
                    lookback_start,
                    end_date,
                    max_daily_count,
                )
            )
            _futs.append(
                _pool.submit(self._preload_valuation, symbols, lookback_start, end_date)
            )
            _futs.append(
                _pool.submit(self._preload_index_daily, self._lookback_start, end_date) # use computed lookback
            )
            _futs.append(
                _pool.submit(
                    self._preload_raw_data, symbols, end_date, fin_lookback_start
                )
            )
            _futs.append(_pool.submit(self._preload_macro_data))
            for _f in _futs:
                _f.result()  # 传播异常

        # Step 6: 财务归一化（依赖 preload_raw_data 结果）
        self._pre_normalize_financial()

        self._raw_method_map = {m: t.name for m, t in build_method_table_map().items()}
        # 预填充缓存字典（即使预加载为空，_reader 也能懒缓存 DuckDB 结果）
        for table_name in self._raw_method_map.values():
            self._raw_cache.setdefault(table_name, {})

        # 标记完全空表：预加载后某张表所有 symbol 都是空 DataFrame，后续访问不再触发 loading
        for table_name, cache_dict in self._raw_cache.items():
            if cache_dict and all(
                isinstance(df, pd.DataFrame) and df.empty for df in cache_dict.values()
            ):
                self._empty_tables.add(table_name)

    def clear(self):
        """Release all cached data to free memory.

        Does NOT close the DuckDB engine so subsequent phases in the pipeline
        can continue to use the same SessionDataSource without triggering a
        "cannot schedule new futures after interpreter shutdown" error.
        Call :meth:`close` to also release the DuckDB engine.
        """
        self._daily.clear()
        self._valuation.clear()
        self._index_daily.clear()
        self._raw_cache.clear()
        self._macro_cache.clear()
        self._industry.clear()
        self._ttm_cache.clear()
        self._daily_exhausted.clear()
        _clear_fin_cache()

    def close(self):
        """Release all cached data *and* close the DuckDB engine."""
        self.clear()
        try:
            self._engine.close()
        except Exception:
            pass

    def __del__(self):
        try:
            self._engine.close()
        except Exception:
            pass

    def release_daily_caches(self):
        """Release daily/valuation caches to free memory.

        Keeps raw_cache (financial data) and engine alive so Phase cross
        can still access financial data without triggering a full reload.
        """
        self._daily.clear()
        self._valuation.clear()
        self._index_daily.clear()
        self._ttm_cache.clear()
        self._daily_exhausted.clear()

    def _preload_index_daily(self, lookback_start, end_date):
        df = pd.DataFrame()
        last_err: Exception | None = None
        for code_col in ("index_code", "ts_code"):
            try:
                df = self._engine.batch_load(
                    table="daily/index_daily",
                    symbols=[],
                    date_col="date",
                    date_start=lookback_start,
                    date_end=end_date,
                    columns=[code_col, "date", "close"],
                    symbol_col=code_col,
                    skip_recent_seconds=30.0,
                )
                last_err = None
                break
            except Exception as e:
                last_err = e
        if last_err is not None:
            logger.warning("Failed to preload index daily: %s", last_err)
            df = pd.DataFrame()
        if df.empty:
            logger.info(
                "Index daily empty from DuckDB for %s~%s, trying fallback",
                lookback_start,
                end_date,
            )
            # 回退：从底层数据源逐指数加载并拼装缓存
            # A-share 常见基准指数
            index_codes = [
                "000300.SH",
                "000905.SH",
                "000016.SH",
                "000688.SH",
                "399001.SZ",
            ]
            fallback_dfs = []
            for ic in index_codes:
                try:
                    idf = self._ds.get_index_daily(
                        ic, start_date=lookback_start, end_date=end_date
                    )
                    if idf is not None and not idf.empty and "close" in idf.columns:
                        idf = idf[["close"]].copy()
                        idf["date"] = idf.index
                        idf["index_code"] = ic.lower()
                        idf.index.name = None
                        fallback_dfs.append(idf)
                except Exception:
                    continue
            if fallback_dfs:
                df = pd.concat(fallback_dfs).reset_index()
        if df.empty:
            return
        df = df.rename(columns={"ts_code": "symbol"})
        if "symbol" not in df.columns and "index_code" in df.columns:
            df = df.rename(columns={"index_code": "symbol"})
        if "symbol" not in df.columns:
            logger.warning(
                "_preload_index_daily: no symbol/index_code column "
                "(cols=%s), skipping preload", list(df.columns)[:8]
            )
            return
        if "date" not in df.columns:
            logger.warning(
                "_preload_index_daily: no date column "
                "(cols=%s), skipping preload", list(df.columns)[:8]
            )
            return
        for sym, grp in df.groupby("symbol", sort=False):
            processed = grp.reset_index(drop=True).set_index(
                pd.to_datetime(grp["date"], )
            )
            processed.index.name = None
            self._index_daily[str(sym).lower()] = processed

    # ── 预加载 ────────────────────────────────────────────────────────

    def _preload_daily(self, symbols, lookback_start, end_date, max_count):
        """Preload stock_daily from DuckDB, loading only requested symbols."""
        df = self._load_daily_fallback(symbols, lookback_start, end_date, max_count)

        # Always seed empty guard entries first — prevents reload loops when
        # symbols are missing from the data shards for this date range.
        for sym in symbols:
            if sym not in self._daily:
                self._daily.setdefault(sym, {"qfq": pd.DataFrame()})

        if df.empty:
            logger.warning("stock_daily empty for %s ~ %s", lookback_start, end_date)
            return

        # 兼容 ts_code→symbol 列名差异
        if "ts_code" in df.columns and "symbol" not in df.columns:
            df = df.rename(columns={"ts_code": "symbol"})

        # 强制规范化 adjust 列：非标准值全部映射为 qfq
        if "adjust" in df.columns:
            known = {"qfq", "hfq", "none"}
            bad = df["adjust"].dropna().unique()
            unknown = set(bad) - known
            if unknown:
                logger.warning(
                    "Unknown adjust values %s in stock_daily — keeping raw values",
                    unknown,
                )

        df = df.drop_duplicates(subset=["symbol", "date", "adjust"], keep="last")

        # 三复权分区 (none/qfq/hfq 每 symbol-day 3 行)：hfq 只作极端 fallback，
        # 缓存它让 session 内存 ×1.5。跳过 hfq，保留 qfq/none。
        if "adjust" in df.columns:
            df = df[df["adjust"].astype(str).str.lower() != "hfq"]

        for sym, group in df.groupby("symbol", sort=False):
            sym_str = str(sym).lower()
            self._daily.setdefault(sym_str, {})
            for adj_type, adj_group in group.groupby("adjust"):
                sub_df = adj_group.reset_index(drop=True)
                sub_df = sub_df.drop(columns=["adjust"], errors="ignore")
                if max_count is not None and len(sub_df) > max_count:
                    sub_df = sub_df.tail(max_count)
                sub_df.index = pd.to_datetime(sub_df["date"], )
                sub_df.index.name = None
                self._daily[sym_str][str(adj_type).lower()] = sub_df

        total_rows = sum(
            len(df) for sym_dict in self._daily.values() for df in sym_dict.values()
        )

        logger.info(
            "Cached stock_daily: %d symbols, %d dates (%d rows, %.1f MB)",
            len(self._daily),
            df["date"].nunique(),
            total_rows,
            df.memory_usage(deep=True).sum() / 1024 / 1024,
        )

    @staticmethod
    def _expand_symbols_for_filter(symbols: list[str]) -> set[str]:
        """Expand symbol list to match parquet-stored formats.

        Parquet files may store symbols as bare 6-digit codes (000001)
        while callers pass exchange-suffixed codes (000001.SZ).
        This produces all likely variants so isin() matching works.
        """
        expanded: set[str] = set()
        for s in symbols:
            s_lower = s.lower()
            expanded.add(s)
            expanded.add(s_lower)
            if "." in s_lower:
                bare = s_lower.rsplit(".", 1)[0]
                expanded.add(bare)
                expanded.add(bare.upper())
                for prefix in ("sz", "sh", "SZ", "SH"):
                    expanded.add(f"{prefix}{bare}")
            elif s_lower.isdigit() and len(s_lower) == 6:
                expanded.add(s_lower.upper())
                for suffix in (".sz", ".sh", ".SZ", ".SH"):
                    expanded.add(f"{s_lower}{suffix}")
                for prefix in ("sz", "sh", "SZ", "SH"):
                    expanded.add(f"{prefix}{s_lower}")
        return expanded

    def _load_daily_fallback(
        self, symbols, lookback_start, end_date, max_count
    ) -> pd.DataFrame:
        """Load stock_daily: try DuckDB direct with SQL WHERE filtering first
        (fast for 500+ symbols), then fall back to per-partition pandas scan."""
        _daily_cols = DAILY_COLS

        # Try DuckDB fast path first when symbols >= 500.
        # DuckDB's parquet reader with WHERE clause is ~500x faster than
        # iterative per-partition pandas reads for large symbol sets.
        _symbols = symbols or []
        if len(_symbols) >= 50:
            import pathlib
            try:
                table_dir = pathlib.Path(self._engine.base_dir) / "daily" / "stock_daily"
                from qdata.core.store.parquet import is_valid_parquet_file
                all_files = sorted(
                    p for p in table_dir.rglob("*.parquet")
                    if is_valid_parquet_file(p)
                )
                if all_files:
                    where_clause = {"date": (lookback_start, end_date)}
                    match_symbols = self._expand_symbols_for_filter(_symbols)
                    where_clause["symbol"] = sorted(match_symbols, key=str.lower)
                    df = self._engine.query_by_paths(
                        all_files, columns=DAILY_COLS, where=where_clause
                    )
                    df = _coalesce_vol(df)
                    if not df.empty and "date" in df.columns:
                        df["date"] = pd.to_datetime(df["date"])
                    if not df.empty:
                        return df
            except Exception as e:
                logger.warning("DuckDB fast path for _load_daily_fallback failed, falling back: %s", e)

        df = self._pandas_read_daily_fast(
            self._engine.base_dir / "daily" / "stock_daily",
            symbols,
            _daily_cols,
            lookback_start,
            end_date,
        )
        df = _coalesce_vol(df)

        if df.empty or len(df) == 0:
            if not self._daily_partition_scan_failed:
                logger.warning(
                    "Partition scan empty for stock_daily %s ~ %s, trying full scan",
                    lookback_start,
                    end_date,
                )
            try:
                table_dir = self._engine.base_dir / "daily" / "stock_daily"
                from qdata.core.store.parquet import is_valid_parquet_file
                all_files = sorted(
                    p
                    for p in table_dir.rglob("*.parquet")
                    if is_valid_parquet_file(p)
                )
                if all_files:
                    where: dict[str, Any] = {"date": (lookback_start, end_date)}
                    if symbols:
                        match_symbols = self._expand_symbols_for_filter(symbols)
                        where["symbol"] = sorted(match_symbols, key=str.lower)
                    try:
                        df = self._engine.query_by_paths(
                            all_files, columns=DAILY_COLS, where=where
                        )
                    except Exception as qe:
                        logger.warning(
                            "DuckDB full scan failed, trying pandas fallback: %s", qe
                        )
                    if df.empty:
                        df = self._pandas_read_daily(all_files, symbols, DAILY_COLS, lookback_start, end_date)
                    df = _coalesce_vol(df)
                    if not df.empty and "date" not in df.columns:
                        df = df.reset_index()
                    if not df.empty and "date" in df.columns:
                        df["date"] = pd.to_datetime(df["date"], )
                # Only mark partition scan as failed when full scan also fails.
                # If full scan succeeds, let future calls retry partition scan.
                if df.empty:
                    self._daily_partition_scan_failed = True
            except Exception as e:
                logger.error("Fallback stock_daily full scan failed: %s", e)
                df = pd.DataFrame()
                self._daily_partition_scan_failed = True

        return df

    @staticmethod
    def _pandas_read_daily_fast(
        table_dir: Path,
        symbols: list[str] | None,
        columns: list[str],
        lookback_start: str,
        end_date: str,
    ) -> pd.DataFrame:
        """Fast stock_daily loading with pandas — iterates date partitions
        and reads only requested date range + symbols. Avoids DuckDB hang
        with 600+ partitioned files."""
        date_start = pd.Timestamp(lookback_start) if lookback_start else None
        date_end = pd.Timestamp(end_date) if end_date else None
        sym_set = {s.upper() for s in symbols} if symbols else None
        # Filter out Hive partition columns (e.g., "date" = dir name) from the read cols;
        # they are not actual columns in the parquet file. We add them back from the dir name.
        _PARTITION_COLS = frozenset({"date"})
        read_columns = [c for c in columns if c not in _PARTITION_COLS] if columns else None
        col_set = set(read_columns) if read_columns else None

        if not table_dir.exists():
            return pd.DataFrame()

        from qdata.core.store.parquet import is_valid_parquet_file

        partials: list[pd.DataFrame] = []
        coarse_cols = list(columns) if columns else None
        if coarse_cols and "date" not in coarse_cols:
            coarse_cols = ["date", *coarse_cols]
        import pyarrow.parquet as pq

        for f in sorted(table_dir.glob("*.parquet")):
            if not is_valid_parquet_file(f):
                continue
            try:
                if coarse_cols is not None:
                    avail = set(pq.ParquetFile(f).schema_arrow.names)
                    read_c = [c for c in coarse_cols if c in avail]
                    if not read_c:
                        continue
                else:
                    read_c = None
                df = pd.read_parquet(f, columns=read_c)
                if df.empty:
                    continue
                if "date" in df.columns:
                    dt = pd.to_datetime(df["date"], errors="coerce")
                    if date_start is not None:
                        df = df[dt >= date_start]
                        dt = dt.loc[df.index]
                    if date_end is not None:
                        df = df[dt <= date_end]
                    df["date"] = pd.to_datetime(df["date"], errors="coerce").dt.strftime("%Y-%m-%d")
                if sym_set and "symbol" in df.columns:
                    df = df[df["symbol"].astype(str).str.upper().isin(sym_set)]
                if not df.empty:
                    partials.append(df)
            except Exception:
                continue

        for d_dir in sorted(table_dir.iterdir()):
            if not d_dir.is_dir() or not d_dir.name.startswith("date="):
                continue
            file_date_str = d_dir.name.split("=", 1)[1]
            file_date = pd.Timestamp(file_date_str)
            if date_start and file_date < date_start:
                continue
            if date_end and file_date > date_end:
                continue
            for f in d_dir.glob("*.parquet"):
                if not is_valid_parquet_file(f):
                    continue
                try:
                    if col_set is not None:
                        avail = set(pq.ParquetFile(f).schema_arrow.names)
                        cols = [c for c in col_set if c in avail]
                        if not cols:
                            continue
                    else:
                        cols = None
                    df = pd.read_parquet(f, columns=cols)
                    # Add Hive partition columns from directory name
                    df["date"] = file_date_str
                    if sym_set and "symbol" in df.columns:
                        df = df[df["symbol"].astype(str).str.upper().isin(sym_set)]
                    if not df.empty:
                        partials.append(df)
                except Exception:
                    continue
        if not partials:
            return pd.DataFrame()
        result = pd.concat(partials, ignore_index=True)
        return result

    @staticmethod
    def _pandas_read_daily(
        all_files: list[Path],
        symbols: list[str] | None,
        columns: list[str],
        lookback_start: str,
        end_date: str,
    ) -> pd.DataFrame:
        """Fallback: read stock_daily parquet files one at a time with pandas.

        DuckDB's read_parquet() with union_by_name=True fails when parquet files
        from different years have incompatible column types (e.g. large_string vs
        string/date32[day]). Pandas handles each file's type inference independently
        and concatenates safely.
        """
        date_start = pd.Timestamp(lookback_start) if lookback_start else None
        date_end = pd.Timestamp(end_date) if end_date else None
        sym_set = {s.upper() for s in symbols} if symbols else None
        col_set = set(columns) if columns else None

        partials: list[pd.DataFrame] = []
        for f in all_files:
            try:
                parent_name = f.parent.name
                if parent_name.startswith("date="):
                    file_date_str = parent_name.split("=", 1)[1]
                    file_date = pd.Timestamp(file_date_str)
                    if date_start and file_date < date_start:
                        continue
                    if date_end and file_date > date_end:
                        continue
                else:
                    file_date = None

                df = pd.read_parquet(f)

                if sym_set and "symbol" in df.columns:
                    df = df[df["symbol"].astype(str).str.upper().isin(sym_set)]

                if df.empty:
                    continue

                if "date" not in df.columns and file_date is not None:
                    df["date"] = file_date

                if file_date is None and "date" in df.columns and (date_start is not None or date_end is not None):
                    dt = pd.to_datetime(df["date"], errors="coerce")
                    if date_start is not None:
                        df = df[dt >= date_start]
                        dt = dt.loc[df.index]
                    if date_end is not None:
                        df = df[dt <= date_end]
                    if df.empty:
                        continue

                keep_cols = [c for c in df.columns if col_set is None or c in col_set]
                partials.append(df[keep_cols])
            except Exception:
                continue

        if not partials:
            return pd.DataFrame()

        result = pd.concat(partials, ignore_index=True)
        return result

    def _preload_valuation(self, symbols, lookback_start, end_date):
        """Preload stock_valuation from DuckDB, loading only requested symbols."""
        try:
            df = self._engine.batch_load(
                table="daily/stock_valuation",
                symbols=symbols,
                date_col="date",
                date_start=lookback_start,
                date_end=end_date,
                columns=VALUATION_COLS,
                max_retries=3,
                hive_partitioning=True,
                expand_symbol=True,
            )
        except Exception as e:
            logger.error("Session preload stock_valuation failed: %s", e)
            return

        if not df.empty:
            for sym, grp in df.groupby("symbol", sort=False):
                processed = grp.reset_index(drop=True)
                processed = processed.drop_duplicates(subset="date", keep="last")
                processed.index = pd.to_datetime(processed["date"])
                processed.index.name = None
                self._valuation[str(sym).lower()] = processed

            logger.info(
                "Cached stock_valuation: %d symbols (%d rows, %.1f MB)",
                len(self._valuation),
                len(df),
                df.memory_usage(deep=True).sum() / 1024 / 1024,
            )

        # 对未预加载到的 symbol 填充空 DataFrame，避免回退到全表扫
        # 注意：占位 key 也用 lower-case，与 get_valuation() 的 lookup 路径保持一致
        for sym in symbols:
            sym_l = str(sym).lower()
            if sym_l not in self._valuation:
                self._valuation[sym_l] = pd.DataFrame()

    def _preload_raw_data(self, symbols, end_date, lookback_start):
        # Tables already preloaded by dedicated methods — skip them here
        _SKIP_DUPLICATE = {"stock_daily", "stock_valuation"}
        # Core financial tables needed by most factors — always preload.
        # Event/meta tables are lazy-loaded on first access via _batch_load_table_on_miss
        # to reduce peak memory during SessionDataSource initialization.
        _EAGER_PRELOAD = {
            "financial_income",
            "financial_balance",
            "financial_cashflow",
            "fina_indicator",
            "finance_indicators",
        }
        tables = []
        for t in _TABLES.list_all().values():
            if t.session_cache_enabled and t.storage_layer not in (
                "daily",
                "quarterly",
                "event",
                "meta",
            ):
                continue
            if t.session_cache_enabled:
                if t.name in _SKIP_DUPLICATE:
                    continue
                if t.name not in _EAGER_PRELOAD:
                    continue
                # Per-symbol DuckDB preload uses default column "symbol".
                # e.g. index_daily uses index_code (handled by _preload_index_daily).
                if "symbol" not in t.schema:
                    continue
                freq = "D"
                table_path = f"{t.storage_layer}/{t.name}"
                tables.append(
                    (
                        t.name,
                        table_path,
                        t.partition_by,
                        freq,
                        t.session_cache_flat_file,
                        t.session_cache_extra_where,
                        t.storage_layer == "event",
                    )
                )

        for name, table, date_col, freq, flat_file, extra_where, _expand_sym in tables:
            try:
                df = self._engine.batch_load(
                    table=table,
                    symbols=symbols,
                    date_col=date_col,
                    date_start=lookback_start,
                    date_end=end_date,
                    freq=freq,
                    flat_file=flat_file,
                    extra_where=extra_where,
                    max_retries=2,
                    expand_symbol=True,
                )
            except Exception as e:
                logger.warning("Session preload failed for %s (will lazy-load later): %s", table, e)
                continue

            self._raw_cache.setdefault(name, {})
            if df is not None and not df.empty:
                df = df.drop_duplicates(subset=["symbol", date_col], keep="last")
                df = df.sort_values(["symbol", date_col]).reset_index(drop=True)

                sort_val = name == "money_flow" or name == "north_holdings"
                for sym, g in df.groupby("symbol"):
                    if sort_val:
                        processed = g.sort_values(date_col).set_index(
                            pd.to_datetime(g[date_col], )
                        )
                    else:
                        processed = g.set_index(
                            pd.to_datetime(g[date_col], )
                        )
                    if name.startswith("financial_"):
                        processed = processed.sort_index()
                        numeric_cols = processed.select_dtypes(include="number").columns
                        if len(numeric_cols) > 0:
                            processed[numeric_cols] = processed[numeric_cols].ffill()
                        if name == "financial_balance":
                            if (
                                "total_equity" in processed.columns
                                and "total_assets" in processed.columns
                                and "total_liabilities" in processed.columns
                            ):
                                processed["total_equity"] = processed[
                                    "total_equity"
                                ].fillna(
                                    processed["total_assets"]
                                    - processed["total_liabilities"]
                                )
                    self._raw_cache[name][str(sym).lower()] = processed
                cached_count = len(self._raw_cache[name])
            else:
                cached_count = 0

            # 对未预加载到的 symbol 填充空 DataFrame，避免后续回退到全表扫
            for sym in symbols:
                sym_l = str(sym).lower()
                if sym_l not in self._raw_cache[name]:
                    self._raw_cache[name][sym_l] = pd.DataFrame()
            logger.info(
                "  %s cached: %d symbols (+%d empty fill)",
                name,
                cached_count,
                len(symbols) - cached_count,
            )

    def _preload_macro_data(self):
        """预加载无 symbol 列的宏数据表。

        宏数据（bond_yield/cpi/pmi/shibor 等）没有 symbol 列，
        _preload_raw_data 中因 `if "symbol" not in t.schema: continue` 跳过。
        _make_reader 也不适用（需要 symbol 参数）。

        改为在 __init__ 中一次加载，后续通过 _macro_cache 提供。
        """
        from concurrent.futures import ThreadPoolExecutor, as_completed

        def _load_one(name: str):
            try:
                df = getattr(self._ds, name)(
                    start_date=self._fin_lookback,
                    end_date=self._end_date,
                )
                if df is not None and not df.empty:
                    return name, df
            except Exception as e:
                logger.debug("Preload macro %s failed: %s", name, e)
            return None

        with ThreadPoolExecutor(max_workers=8) as ex:
            futures = {
                ex.submit(_load_one, name): name for name in _KNOWN_MACRO_NO_SYMBOL
            }
            for fut in as_completed(futures):
                result = fut.result()
                if result is not None:
                    name, df = result
                    self._macro_cache[name] = df

        if self._macro_cache:
            logger.info(
                "Cached macro data: %d tables (%.1f MB)",
                len(self._macro_cache),
                sum(
                    df.memory_usage(deep=True).sum() / 1024 / 1024
                    for df in self._macro_cache.values()
                ),
            )

    def _pre_normalize_financial(self):
        """Pre-normalize financial data after preload.

        Every financial factor calls _normalize_income/_balance/_cashflow
        on the same raw DataFrames.  Doing it once during session init and
        pre-populating the fin_cache eliminates per-factor DataFrame copy
        + field mapping overhead.
        """
        for table, norm_fn, norm_cache in [
            ("financial_income", _normalize_income, _norm_income_cache),
            ("financial_balance", _normalize_balance, _norm_balance_cache),
            ("financial_cashflow", _normalize_cashflow, _norm_cashflow_cache),
        ]:
            symbol_data = self._raw_cache.get(table, {})
            if not symbol_data:
                continue
            for _sym, raw_df in list(symbol_data.items()):
                if raw_df is None or raw_df.empty:
                    continue
                try:
                    # Use raw_df's identity as cache key so that subsequent
                    # _normalize_income/balance/cashflow(raw_df) calls hit.
                    raw_key = ("fin", _df_key(raw_df), len(raw_df))
                    normalized = norm_fn(raw_df)
                    if not normalized.empty:
                        norm_cache[raw_key] = normalized
                except Exception:
                    pass
        logger.info("Financial data pre-normalized: income/balance/cashflow")

    # ── 首次 miss → batch 加载 ──────────────────────────────────────

    def _batch_load_table_on_miss(
        self, raw_table: str, symbol, start_date=None, end_date=None
    ):
        """首次 miss 时 batch 加载全表，避免逐 symbol 回退到 DuckDB。

        分批加载（每批 max 500 symbols）防止单一查询返回巨量 DataFrame 撑爆内存。
        """
        sym_key = str(symbol).lower()
        # 快速路径检查（无锁，读操作可接受竞态）
        cache_dict = self._raw_cache.get(raw_table, {})
        cached = cache_dict.get(sym_key)
        if cached is not None:
            return _slice_by_date(cached, start_date, end_date)

        table_info = self._table_info.get(raw_table)
        if table_info is None:
            return None

        uncached = [s for s in self._symbols if str(s).lower() not in cache_dict]
        if sym_key not in cache_dict and sym_key not in {str(s).lower() for s in uncached}:
            uncached.append(symbol)
        if not uncached:
            return _slice_by_date(cache_dict.get(sym_key), start_date, end_date)

        logger.info(
            "Batch loading %s: %d uncached symbols (first miss: %s)",
            raw_table,
            len(uncached),
            symbol,
        )

        _BATCH_SIZE = 500

        freq = table_info["freq"]
        tpath_str = str(table_info["path"])
        if tpath_str.startswith("meta/"):
            date_start = None
            date_end_q = None
        elif freq == "QE" or tpath_str.startswith("event/"):
            date_start = None
            date_end_q = self._end_date
        else:
            capped = (
                pd.Timestamp(self._end_date)
                - pd.DateOffset(days=MAX_DAILY_LOOKBACK * 2)
            ).strftime("%Y-%m-%d")
            date_start = max(self._fin_lookback, capped)
            date_end_q = self._end_date
        all_processed: dict[str, pd.DataFrame] = {}
        for batch_start in range(0, len(uncached), _BATCH_SIZE):
            batch = uncached[batch_start : batch_start + _BATCH_SIZE]
            df = self._engine.batch_load(
                table=table_info["path"],
                symbols=batch,
                date_col=table_info["date_col"],
                date_start=date_start,
                date_end=date_end_q,
                freq=table_info["freq"],
                flat_file=table_info["flat_file"],
                extra_where=table_info["extra_where"],
                max_retries=2,
                expand_symbol=True,
            )

            if df is not None and not df.empty:
                df = df.drop_duplicates(
                    subset=["symbol", table_info["date_col"]], keep="last"
                )
                for sym, g in df.groupby("symbol"):
                    processed = g.set_index(
                        pd.to_datetime(g[table_info["date_col"]], )
                    )
                    if _should_lazy_cache(processed):
                        all_processed[str(sym).lower()] = processed

        # 加锁写回缓存
        with self._batch_lock:
            cache_dict_w = self._raw_cache.setdefault(raw_table, {})
            for k, v in all_processed.items():
                cache_dict_w[k] = v
            for s in uncached:
                cache_dict_w.setdefault(str(s).lower(), pd.DataFrame())
            loaded_df = cache_dict_w.get(sym_key)
            if loaded_df is None and "." in sym_key:
                loaded_df = cache_dict_w.get(sym_key.split(".")[0])

        logger.info(
            "Batch-loaded %s: %d/%d symbols cached",
            raw_table,
            len(uncached),
            len(self._symbols),
        )
        return _slice_by_date(loaded_df, start_date, end_date)

    # ── 缓存读取 ──────────────────────────────────────────────────────

    def _try_raw_cache(self, table_name, symbol):
        cached = self._raw_cache.get(table_name, {}).get(str(symbol))
        return cached

    @staticmethod
    def _resolve_daily_adj(cached_dict: dict, preferred: str) -> pd.DataFrame | None:
       """Return cached daily DataFrame for *preferred* adjust type,
       falling back to qfq > hfq > none > any available key."""
       cached = cached_dict.get(preferred)
       if cached is not None and not cached.empty:
           return cached
       for fallback in ("qfq", "hfq", "none"):
           cached = cached_dict.get(fallback)
           if cached is not None and not cached.empty:
               return cached
       if cached_dict:
           return next(iter(cached_dict.values()))
       return None

    def _resolve_effective_adjust(
        self, sym_str: str, adj_key: str
    ) -> tuple[str, str | None]:
        """Resolve the effective adjust key for a symbol, applying fallback when
        the requested adjust has insufficient history.

        Background: ``stock_daily`` qfq coverage is severely sparse (most
        symbols have only ~15 days; ``000001.SZ`` hfq/none have 385/2648).
        Without fallback, panel-ctx-based factor batches (e.g. TA-Lib) compute
        on a tiny window and produce all-NaN outputs that overwrite existing
        good data with empty skeletons.

        Returns ``(effective_adj_key, fallback_reason)`` where ``fallback_reason``
        is ``None`` when no fallback was applied (caller may log/track).
        """
        if adj_key not in _ADJUST_FALLBACK_CHAIN:
            return adj_key, None
        cached = self._find_daily_in_cache(sym_str, adj_key)
        if cached is not None and not cached.empty and len(cached) >= _FALLBACK_MIN_DAYS:
            return adj_key, None
        fallback = _ADJUST_FALLBACK_CHAIN[adj_key]
        fb_cached = self._find_daily_in_cache(sym_str, fallback)
        if (
            fb_cached is not None
            and not fb_cached.empty
            and len(fb_cached) >= _FALLBACK_MIN_DAYS
        ):
            return fallback, f"{adj_key}->{fallback} ({len(cached) if cached is not None else 0}->{len(fb_cached)} days)"
        # 都不足：原 key 走 reload；保留 fallback_reason 让上层告警
        return adj_key, f"{adj_key} sparse (qfq={len(cached) if cached is not None else 0}, fallback {fallback}={len(fb_cached) if fb_cached is not None else 0})"

    def _find_daily_in_cache(self, sym_str: str, adj_key: str) -> pd.DataFrame | None:
        """Look up cached daily data, trying variant symbol formats.

        DuckDB's expand_symbol may store data under bare codes (e.g. "000001")
        while callers pass exchange-suffixed codes (e.g. "000001.sz").

        Returns None only for truly uncached symbols (never loaded).
        Returns empty DataFrame for symbols known to have no data
        (prevents repeated reload loops).
        """
        empty_guard: pd.DataFrame | None = None

        # 1) exact match
        cached_dict = self._daily.get(sym_str)
        if cached_dict:
            result = self._resolve_daily_adj(cached_dict, adj_key)
            if result is not None:
                if not result.empty:
                    return result
                empty_guard = result  # empty guard — defer to variants

        # 2) bare code (strip .sz/.sh suffix)
        if "." in sym_str:
            bare = sym_str.rsplit(".", 1)[0]
            cached_dict = self._daily.get(bare)
            if cached_dict:
                result = self._resolve_daily_adj(cached_dict, adj_key)
                if result is not None and not result.empty:
                    return result

            # 3) prefixed variants (sz000001, sh000001, SZ000001, SH000001)
            for prefix in ("sz", "sh", "SZ", "SH"):
                prefixed = f"{prefix}{bare}"
                cached_dict = self._daily.get(prefixed)
                if cached_dict:
                    result = self._resolve_daily_adj(cached_dict, adj_key)
                    if result is not None and not result.empty:
                        return result

        # 4) bare code may be the key — try .sz/.sh suffixes
        if sym_str.isdigit() and len(sym_str) == 6:
            for suffix in (".sz", ".sh", ".SZ", ".SH"):
                suffixed = f"{sym_str}{suffix}"
                cached_dict = self._daily.get(suffixed)
                if cached_dict:
                    result = self._resolve_daily_adj(cached_dict, adj_key)
                    if result is not None and not result.empty:
                        return result

        # Return empty guard if found — signals "cached as empty, don't reload"
        return empty_guard

    # ── Lazy-load helpers: cache miss → DuckDB batch load once ──────────

    @staticmethod
    def _all_variant_keys(sym_str: str) -> list[str]:
        """生成 symbol 的所有可能 variant key，用于清除缓存。"""
        keys = [sym_str]
        if "." in sym_str:
            bare = sym_str.rsplit(".", 1)[0]
            keys.append(bare)
            for prefix in ("sz", "sh", "SZ", "SH"):
                keys.append(f"{prefix}{bare}")
        if sym_str.isdigit() and len(sym_str) == 6:
            for suffix in (".sz", ".sh", ".SZ", ".SH"):
                keys.append(f"{sym_str}{suffix}")
        return keys

    def _pop_daily_variants(self, sym_str: str):
        """从 _daily 移除 symbol 的所有 variant keys."""
        for k in self._all_variant_keys(sym_str):
            self._daily.pop(k, None)

    def _reload_daily_for_symbol(
        self, symbol, lookback_months=60, end_date=None, count=None
    ):
        """Lazy-load stock_daily via DuckDB, populate _daily.

        On first miss, loads ALL symbols not yet in _daily in a single
        batch query (matching the strategy used by _batch_load_table_on_miss).

        Args:
            symbol: 股票代码
            lookback_months: 回溯月数
            end_date: 目标日期（用于计算 lookback_start）。
                      当请求的历史日期早于 self._end_date - lookback_months
                      时，传此参数确保数据被正确加载。默认使用 self._end_date。
            count: 请求的最小行数。设置后同时批量弹出所有数据行数不足的 symbol。
        """
        sym_str = str(symbol).lower()

        ref_date = end_date if end_date is not None else self._end_date
        lookback_start = (
            pd.Timestamp(ref_date) - pd.DateOffset(months=lookback_months)
        ).strftime("%Y-%m-%d")

        with self._daily_lock:
            cached = self._find_daily_in_cache(sym_str, "qfq")
            if cached is not None and not cached.empty:
                if end_date is not None:
                    needed_start = pd.Timestamp(ref_date) - pd.DateOffset(
                        months=lookback_months
                    )
                    if cached.index.min() > needed_start:
                        best = self._daily_exhausted.get(sym_str)
                        if best is not None and cached.index.min() >= best:
                            # Already tried and data doesn't go further back.
                            return
                        # Cached data doesn't go back far enough for this request.
                        # Remove ALL variant keys so the batch reload picks it up.
                        self._pop_daily_variants(sym_str)
                        # Double-check: another thread may have loaded data while we held the lock
                        recheck = self._find_daily_in_cache(sym_str, "qfq")
                        if recheck is not None and not recheck.empty:
                            if recheck.index.min() <= needed_start:
                                return
                    else:
                        return
                else:
                    return

            # ── Batch pop: all symbols with insufficient row count ──
            if count is not None and end_date is not None:
                ref_ts = pd.Timestamp(end_date)
                for s in self._symbols:
                    s_low = str(s).lower()
                    if s_low == sym_str:
                        continue
                    # 跳过已耗尽的数据 — 数据源没有更多的历史数据了
                    exhausted_ts = self._daily_exhausted.get(s_low)
                    if exhausted_ts is not None and exhausted_ts >= ref_ts:
                        # 已尝试过 ref_ts 这一段且无更早数据
                        # (含数据源无数据时记录的 ref_ts marker)。
                        cached_earliest = self._find_daily_in_cache(s_low, "qfq")
                        if cached_earliest is None or cached_earliest.empty:
                            continue
                        if cached_earliest.index.min() >= exhausted_ts:
                            continue
                    s_cached = self._find_daily_in_cache(s_low, "qfq")
                    if s_cached is not None and not s_cached.empty:
                        s_df = s_cached[s_cached.index <= ref_ts]
                        if len(s_df) < count:
                            self._pop_daily_variants(s_low)

            # Empty guard entries are placeholders created by _preload_daily;
            # they must not prevent the first batch reload from including the
            # corresponding symbols.
            uncached = [
                s
                for s in self._symbols
                if s not in self._daily
                or not any(
                    isinstance(frame, pd.DataFrame) and not frame.empty
                    for frame in self._daily.get(s, {}).values()
                )
            ]
            if sym_str not in self._daily and sym_str not in uncached:
                uncached.append(sym_str)
            if not uncached:
                return

            logger.info(
                "Session cache: lazy-load daily for %s + %d others (should happen once)",
                sym_str,
                len(uncached) - 1,
            )

            for s in uncached:
                if s not in self._daily:
                    self._daily[s] = {"qfq": pd.DataFrame()}

            df = self._load_daily_fallback(
                uncached, lookback_start, self._end_date, None
            )

            if not df.empty:
                if "ts_code" in df.columns and "symbol" not in df.columns:
                    df = df.rename(columns={"ts_code": "symbol"})
                if "adjust" in df.columns:
                    known = {"qfq", "hfq", "none"}
                    bad = df["adjust"].dropna().unique()
                    unknown = set(bad) - known
                    if unknown:
                        logger.warning(
                            "Unknown adjust values %s in stock_daily — keeping raw values",
                            unknown,
                        )
                df = df.drop_duplicates(
                    subset=["symbol", "date", "adjust"], keep="last"
                )
                # 同 preload：跳过 hfq 变体，省 ~1/3 lazy-load 内存
                if "adjust" in df.columns:
                    df = df[df["adjust"].astype(str).str.lower() != "hfq"]

                for sym, group in df.groupby("symbol", sort=False):
                    sym_key = str(sym).lower()
                    self._daily.setdefault(sym_key, {})
                    for adj_type, adj_group in group.groupby("adjust"):
                        sub_df = adj_group.reset_index(drop=True)
                        sub_df = sub_df.drop(columns=["adjust"], errors="ignore")
                        sub_df.index = pd.to_datetime(sub_df["date"], )
                        sub_df.index.name = None
                        self._daily[sym_key][str(adj_type).lower()] = sub_df
                    if not self._daily[sym_key]:
                        self._daily[sym_key]["qfq"] = pd.DataFrame()

            # Record the earliest known data date for ALL reloaded symbols so
            # subsequent calls won't trigger futile reloads for any of them.
            # Also mark symbols with no data so we don't repeatedly try them.
            # ref_date always has a value (defaults to self._end_date).
            # uncached 是 self._symbols 的子集 (原始大小写)；sym_str 已经 lowercase。
            ref_ts_record = pd.Timestamp(ref_date)
            uncached_lower = {str(s).lower() for s in uncached}
            for s in self._symbols:
                s_low = str(s).lower()
                # 只有真正被 batch pop 的 symbol 我们才更新；
                # 否则会把从未请求过的 symbol 也标记为 exhausted。
                if s_low not in uncached_lower and s_low != sym_str:
                    continue
                s_cached = self._find_daily_in_cache(s_low, "qfq")
                if s_cached is not None and not s_cached.empty:
                    earliest = s_cached.index.min()
                    old = self._daily_exhausted.get(s_low)
                    if old is None or earliest < old:
                        self._daily_exhausted[s_low] = earliest
                else:
                    # 数据源无数据：标记为 ref_ts 让下次相同/更晚 ref_ts 跳过。
                    old = self._daily_exhausted.get(s_low)
                    if old is None or ref_ts_record > old:
                        self._daily_exhausted[s_low] = ref_ts_record

    def _precheck_batch_reload(
        self,
        symbols: list[str],
        end_date: str,
        count: int,
        adjust: str = "qfq",
    ):
        """批量预检：找出数据不足的 symbol，集中 pop 后一次 batch reload。

        替代在 get_stock_daily(list) 循环中逐一触发单个 symbol reload
        导致的多次 DuckDB 查询。本方法将所有不足 symbol 一次性 pop，
        然后利用 _reload_daily_for_symbol 的批处理能力统一加载。
        """
        if not symbols or end_date is None or count is None:
            return
        effective_end = pd.Timestamp(end_date)
        adj_key = str(adjust).lower()

        need_reload = []
        for s in symbols:
            sym_str = str(s).lower()
            cached = self._find_daily_in_cache(sym_str, adj_key)
            if cached is not None and not cached.empty:
                df = cached[cached.index <= effective_end]
                if len(df) >= count:
                    continue
            need_reload.append(sym_str)

        if not need_reload:
            return

        with self._daily_lock:
            still_need = []
            for sym_str in need_reload:
                cached = self._find_daily_in_cache(sym_str, adj_key)
                if cached is not None and not cached.empty:
                    df = cached[cached.index <= effective_end]
                    if len(df) >= count:
                        continue
                still_need.append(sym_str)

            if not still_need:
                return

            for sym_str in still_need:
                self._pop_daily_variants(sym_str)

            self._reload_daily_for_symbol(
                still_need[0],
                lookback_months=60,
                end_date=end_date,
            )

    def _reload_valuation_for_symbol(self, symbol):
        """Lazy-load stock_valuation via DuckDB, populate _valuation.

        On first miss, loads ALL symbols not yet in _valuation in a single
        batch query.
        """
        sym_str = str(symbol).lower()
        if sym_str in self._valuation:
            return

        with self._valuation_lock:
            if sym_str in self._valuation:
                return

            uncached = [s for s in self._symbols if str(s).lower() not in self._valuation]
            if not uncached:
                return

            logger.info(
                "Session cache: lazy-load valuation for %s + %d others (should happen once)",
                sym_str,
                len(uncached) - 1,
            )

            for s in uncached:
                self._valuation[str(s).lower()] = pd.DataFrame()

            try:
                df = self._engine.batch_load(
                    table="daily/stock_valuation",
                    symbols=uncached,
                    date_col="date",
                    date_start=self._lookback_start,
                    date_end=self._end_date,
                    columns=VALUATION_COLS,
                    max_retries=2,
                    hive_partitioning=True,
                    expand_symbol=True,
                )
            except Exception as e:
                logger.error("Lazy-load valuation batch failed: %s", e)
                return

            if df is not None and not df.empty:
                processed = df.drop_duplicates(subset=["symbol", "date"], keep="last")
                processed = processed.reset_index(drop=True)
                processed.index = pd.to_datetime(processed["date"])
                processed.index.name = None
                for sym_key, group in processed.groupby("symbol", sort=False):
                    sk = str(sym_key).lower()
                    self._valuation[sk] = group.copy()

    def _reload_index_daily(self, symbol):
        """Lazy-load index_daily for a single index via DuckDB, populate _index_daily."""
        sym_str = str(symbol).lower()
        if sym_str in self._index_daily:
            return

        with self._index_lock:
            if sym_str in self._index_daily:
                return

            logger.info(
                "Session cache: lazy-load index daily for %s (should happen once)",
                sym_str,
            )

            # 抢先占位，阻断其他线程进入 DuckDB 查询
            self._index_daily[sym_str] = pd.DataFrame()
            try:
                df = self._engine.batch_load(
                    table="daily/index_daily",
                    symbols=[],
                    date_col="date",
                    date_start=self._lookback_start,
                    date_end=self._end_date,
                    columns=["index_code", "date", "close"],
                    symbol_col="index_code",
                    extra_where=f"index_code = '{sym_str}'",
                    skip_recent_seconds=30.0,
                )
            except Exception as e:
                logger.warning("Lazy-load index daily for %s failed: %s", sym_str, e)
                # 保留空 DataFrame 占位，防止后续重复加载
                return

        if not df.empty:
            df = df.rename(columns={"ts_code": "symbol"})
            for sym, grp in df.groupby("symbol", sort=False):
                processed = grp.reset_index(drop=True).set_index(
                    pd.to_datetime(grp["date"], )
                )
                processed.index.name = None
                self._index_daily[str(sym).lower()] = processed
        # else: 保留空 DataFrame 占位，防止后续重复加载

    def get_daily(
        self,
        symbol,
        start_date: str | None = None,
        end_date: str | None = None,
        count: int | None = None,
        adjust: str = "qfq",
    ) -> pd.DataFrame:
        """Alias for get_stock_daily — resolves the __getattr__ ambiguity
        that can return a function instead of a DataFrame."""
        return self.get_stock_daily(
            symbol, start_date=start_date, end_date=end_date, count=count, adjust=adjust
        )

    def get_stock_daily(
        self,
        symbol,
        start_date: str | None = None,
        end_date: str | None = None,
        count: int | None = None,
        adjust: str = "qfq",
    ) -> pd.DataFrame:
        if isinstance(symbol, list):
            return {
                s: self.get_stock_daily(s, start_date, end_date, count, adjust)
                for s in symbol
            }

        sym_str = str(symbol).lower()
        adj_key = str(adjust).lower()

        # ── qfq 历史回退（qfq 残缺时自动用 hfq / none） ──
        adj_key, _fb_reason = self._resolve_effective_adjust(sym_str, adj_key)

        cached = self._find_daily_in_cache(sym_str, adj_key)
        if cached is not None:
            if cached.empty:
                return cached
            df = cached
            effective_end = (
                pd.Timestamp(end_date) if end_date else pd.Timestamp(self._end_date)
            )
            df = df[df.index <= effective_end]
            if count is not None:
                if len(df) < count:
                    self._reload_daily_for_symbol(
                        symbol, lookback_months=60, end_date=effective_end, count=count
                    )
                    reloaded = self._find_daily_in_cache(sym_str, adj_key)
                    if reloaded is not None and not reloaded.empty:
                        reloaded = reloaded[reloaded.index <= effective_end]
                        return (
                            reloaded.tail(count) if len(reloaded) >= count else reloaded
                        )
                    return pd.DataFrame()
                df = df.tail(count)
            elif start_date:
                df = df[df.index >= pd.Timestamp(start_date)]
            return df
        self._reload_daily_for_symbol(symbol)
        reloaded = self._find_daily_in_cache(sym_str, adj_key)
        if reloaded is not None and not reloaded.empty:
            effective_end = (
                pd.Timestamp(end_date) if end_date else pd.Timestamp(self._end_date)
            )
            df = reloaded[reloaded.index <= effective_end]
            if count is not None:
                df = df.tail(count)
            elif start_date:
                df = df[df.index >= pd.Timestamp(start_date)]
            return df
        try:
            df = self._ds.get_stock_daily(
                symbol,
                start_date=start_date,
                end_date=end_date,
                count=count,
                adjust=adjust,
            )
            if df is not None and not df.empty:
                return df
        except Exception:
            pass
        return pd.DataFrame()

    def get_valuation(
        self,
        symbol,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        if isinstance(symbol, list):
            return {s: self.get_valuation(s, start_date, end_date) for s in symbol}

        sym_str = str(symbol).lower()
        cached = self._valuation.get(sym_str)
        if cached is not None:
            if cached.empty:
                return cached
            if end_date and start_date:
                mask = (cached.index >= pd.Timestamp(start_date)) & (
                    cached.index <= pd.Timestamp(end_date)
                )
                return cached.loc[mask].copy()
            if end_date:
                return cached.loc[cached.index <= pd.Timestamp(end_date)].copy()
            if start_date:
                return cached.loc[cached.index >= pd.Timestamp(start_date)].copy()
            return cached.copy()
        self._reload_valuation_for_symbol(symbol)
        reloaded = self._valuation.get(sym_str)
        if reloaded is not None and not reloaded.empty:
            if end_date and start_date:
                mask = (reloaded.index >= pd.Timestamp(start_date)) & (
                    reloaded.index <= pd.Timestamp(end_date)
                )
                return reloaded.loc[mask].copy()
            if end_date:
                return reloaded.loc[reloaded.index <= pd.Timestamp(end_date)].copy()
            if start_date:
                return reloaded.loc[reloaded.index >= pd.Timestamp(start_date)].copy()
            return reloaded.copy()
        return pd.DataFrame()

    def get_valuation_batch(
        self,
        symbols: list[str],
        end_date: str,
        lookback_months: int = 24,
    ) -> dict[str, pd.DataFrame]:
        """Load valuation data for multiple symbols in a single batch query.

        Returns dict[symbol_lower -> DataFrame with DatetimeIndex].
        """
        sym_lower = [str(s).lower() for s in symbols]
        missing = [s for s in sym_lower if s not in self._valuation]
        if not missing:
            return {s: self._valuation.get(s, pd.DataFrame()) for s in sym_lower}

        lookback_start = (
            pd.Timestamp(end_date) - pd.DateOffset(months=lookback_months)
        ).strftime("%Y-%m-%d")

        try:
            # Parquet stores UPPERCASE symbols (e.g., 000001.SZ). DuckDB
            # IN-clause is case-sensitive — pass uppercase to match.
            df = self._engine.batch_load(
                "daily/stock_valuation",
                symbols=[s.upper() for s in missing],
                date_start=lookback_start,
                date_end=end_date,
            )
        except Exception:
            logger.warning("batch_load stock_valuation failed, falling back")
            return {}

        if df is None or df.empty:
            for s in missing:
                self._valuation[s] = pd.DataFrame()
            return {s: pd.DataFrame() for s in sym_lower}

        if "ts_code" in df.columns and "symbol" not in df.columns:
            df = df.rename(columns={"ts_code": "symbol"})

        for sym, group in df.groupby("symbol", sort=False):
            sym_key = str(sym).lower()
            processed = group.sort_values("date").set_index(
                pd.to_datetime(group["date"])
            )
            processed.index.name = None
            self._valuation[sym_key] = processed

        for s in missing:
            self._valuation.setdefault(s, pd.DataFrame())

        return {s: self._valuation.get(s, pd.DataFrame()) for s in sym_lower}

    def _ensure_datetime_index(self, df: pd.DataFrame) -> pd.DataFrame:
        """确保 DataFrame 索引是 DatetimeIndex（防御性处理）。"""
        if df.empty or df.index.empty:
            return pd.DataFrame(index=pd.DatetimeIndex([], name=df.index.name))
        if isinstance(df.index, pd.DatetimeIndex):
            return df
        # 尝试转换
        try:
            df.index = pd.to_datetime(df.index)
        except Exception:
            # 如果转换失败，重置索引并使用 date 列
            if "date" in df.columns:
                df = df.reset_index(drop=True)
                df = df.set_index(pd.to_datetime(df["date"], errors="coerce"))
                df = df.drop(
                    columns=["date"] if "date" in df.columns else [], errors="ignore"
                )
        return df

    def get_index_daily(self, symbol, start_date=None, end_date=None, count=None):
        sym_str = str(symbol).lower()
        cached = self._index_daily.get(sym_str)
        if cached is not None:
            if count is not None and (cached.empty or len(cached) < count):
                self._reload_index_daily(symbol)
                reloaded = self._index_daily.get(sym_str)
                if reloaded is not None and not reloaded.empty:
                    reloaded = self._ensure_datetime_index(reloaded)
                    if end_date and start_date:
                        mask = (reloaded.index >= pd.Timestamp(start_date)) & (
                            reloaded.index <= pd.Timestamp(end_date)
                        )
                        return reloaded[mask]
                    if end_date:
                        return reloaded[reloaded.index <= pd.Timestamp(end_date)]
                    if start_date:
                        return reloaded[reloaded.index >= pd.Timestamp(start_date)]
                    return reloaded
                return pd.DataFrame()
            cached = self._ensure_datetime_index(cached)
            if end_date and start_date:
                mask = (cached.index >= pd.Timestamp(start_date)) & (
                    cached.index <= pd.Timestamp(end_date)
                )
                df = cached[mask]
            elif end_date:
                df = cached[cached.index <= pd.Timestamp(end_date)]
            elif start_date:
                df = cached[cached.index >= pd.Timestamp(start_date)]
            else:
                df = cached
            return df
        self._reload_index_daily(symbol)
        reloaded = self._index_daily.get(sym_str)
        if reloaded is not None and not reloaded.empty:
            reloaded = self._ensure_datetime_index(reloaded)
            if end_date and start_date:
                mask = (reloaded.index >= pd.Timestamp(start_date)) & (
                    reloaded.index <= pd.Timestamp(end_date)
                )
                return reloaded[mask]
            if end_date:
                return reloaded[reloaded.index <= pd.Timestamp(end_date)]
            if start_date:
                return reloaded[reloaded.index >= pd.Timestamp(start_date)]
            return reloaded
        return pd.DataFrame()

    # ── raw 数据缓存读取 ─────────────────────────────────────────────

    def _process_financial_cache_hit(
        self,
        df,
        table,
        symbol_key,
        period,
        columns=None,
    ):
        """处理 get_financial 缓存命中后的 TTM / 列选择逻辑。"""
        if df.empty:
            return df if columns is None else pd.DataFrame(columns=columns)

        if period == "ttm":
            cache_key = f"{table}_{symbol_key}"
            ttm_cached = self._ttm_cache.get(cache_key)
            if ttm_cached is not None:
                return ttm_cached[columns] if columns else ttm_cached
            df = df.copy()
            flow_cols = {
                "revenue",
                "net_profit",
                "operating_profit",
                "gross_profit",
                "operating_revenue",
                "total_profit",
                "net_profit_parent",
                "operating_cost",
                "sell_expense",
                "admin_expense",
                "finance_expense",
                "cash_from_sale",
                "cash_from_operate",
                "invest_loss",
                "financing_cash",
            }
            for col in df.columns:
                if col in flow_cols:
                    df[col] = df[col].rolling(4, min_periods=4).sum()
            self._ttm_cache[cache_key] = df
            return df[columns] if columns else df
        if columns:
            cols = [c for c in columns if c in df.columns]
            return df[cols]
        return df

    def _get_from_raw_cache(self, table_name, symbol, start_date=None, end_date=None):
        sym_str = str(symbol).lower()
        cache_dict = self._raw_cache.get(table_name, {})
        cached = cache_dict.get(sym_str)
        if cached is None and "." in sym_str:
            cached = cache_dict.get(sym_str.split(".")[0])
        if cached is not None:
            return _slice_by_date(cached, start_date, end_date)
        result = self._batch_load_table_on_miss(
            table_name, symbol, start_date, end_date
        )
        if result is not None:
            return result
        return pd.DataFrame()

    def _rebuild_full_table(self, table_name, base_method_name):
        cached = self._full_table_cache.get(table_name)
        if cached is not None:
            return cached
        cache_dict = self._raw_cache.get(table_name, {})
        if cache_dict:
            frames = []
            for sym_str, df in cache_dict.items():
                if df is not None and not df.empty and not sym_str.startswith("_"):
                    clean = df.copy()
                    clean["symbol"] = sym_str
                    frames.append(clean)
            if frames:
                result = pd.concat(frames)
                self._full_table_cache[table_name] = result
                return result
        df = getattr(self._ds, base_method_name)(symbol=None)
        if df is not None and not df.empty:
            self._full_table_cache[table_name] = df
        return df

    def _batch_load_financial_table(self, raw_table, symbol_key):
        """批量加载单张财务表（首次 miss 时触发）。"""
        cache_dict = self._raw_cache.setdefault(raw_table, {})
        cached = cache_dict.get(symbol_key)
        if cached is not None:
            return cached

        table_info = self._table_info.get(raw_table)
        if not table_info:  # support partitioned financial tables (financial_income/balance/cashflow)
            cache_dict[symbol_key] = pd.DataFrame()
            return pd.DataFrame()

        uncached = [s for s in self._symbols if str(s).lower() not in cache_dict]
        # Also include the specific symbol that triggered the miss (may not be in self._symbols)
        sk_lower = str(symbol_key).lower()
        if sk_lower not in (str(s).lower() for s in uncached):
            uncached.append(symbol_key)
        if not uncached:
            return cache_dict.get(symbol_key)

        logger.info(
            "Batch loading %s: %d uncached symbols (first miss: %s)",
            raw_table,
            len(uncached),
            symbol_key,
        )
        try:
            df = self._engine.batch_load(
                table=table_info["path"],
                symbols=uncached,
                date_col=table_info["date_col"],
                date_start=self._fin_lookback,
                date_end=self._end_date,
                freq=table_info["freq"],
                flat_file=table_info["flat_file"],
                extra_where=table_info["extra_where"],
                max_retries=2,
                expand_symbol=True,
            )
        except Exception as e:
            logger.warning("Failed to batch load financial table %s: %s", raw_table, e)
            df = None

        if df is not None and not df.empty:
            df = df.drop_duplicates(
                subset=["symbol", table_info["date_col"]], keep="last"
            )
            for sym, g in df.groupby("symbol"):
                processed = g.set_index(
                    pd.to_datetime(g[table_info["date_col"]], )
                ).sort_index()
                numeric_cols = processed.select_dtypes(include="number").columns
                if len(numeric_cols) > 0:
                    processed[numeric_cols] = processed[numeric_cols].ffill()
                cache_dict[str(sym).lower()] = processed

        for s in uncached:
            sl = str(s).lower()
            if sl not in cache_dict:
                cache_dict[sl] = pd.DataFrame()

        logger.info(
            "Batch-loaded %s: %d/%d symbols cached",
            raw_table,
            len(uncached),
            len(self._symbols),
        )
        return cache_dict.get(symbol_key)

    def get_financial(self, symbol, table, period="quarterly", **kwargs):
        symbol_key = str(symbol).lower()
        columns = kwargs.pop("columns", None)
        raw_table_map = {
            "income": "financial_income",
            "balance": "financial_balance",
            "cashflow": "financial_cashflow",
        }
        raw_table = raw_table_map.get(table)

        if raw_table:
            cached = self._raw_cache.get(raw_table, {}).get(symbol_key)
            if cached is not None:
                self._cache_stats["financial"]["hit"] += 1
                return self._process_financial_cache_hit(
                    cached, table, symbol_key, period, columns
                )

        # 首次 miss → batch 加载全表
        if raw_table:
            self._cache_stats["financial"]["miss"] += 1
            batch_cached = self._batch_load_financial_table(raw_table, symbol_key)
            if batch_cached is not None and not batch_cached.empty:
                self._cache_stats["financial"]["hit"] += 1
                return self._process_financial_cache_hit(
                    batch_cached, table, symbol_key, period, columns
                )

        self._cache_stats["financial"]["miss"] += 1
        logger.warning(
            "Session cache: get_financial miss table=%s symbol=%s, returning empty",
            table,
            symbol_key,
        )
        return pd.DataFrame(columns=columns) if columns else pd.DataFrame()

    def get_financial_batch(
        self,
        symbols: list[str],
        table: FinancialTable,
        period: ReportPeriod = "quarterly",
    ) -> dict[str, pd.DataFrame]:
        result = {}
        for sym in symbols:
            df = self.get_financial(sym, table=table, period=period)
            if not df.empty:
                result[sym] = df
        return result

    def get_north_money(self, start_date=None, end_date=None):
        key = "north_money"
        cached = self._misc_cache.get(key)
        if cached is not None:
            return _slice_by_date(cached, start_date, end_date)
        df = self._ds.get_north_money(start_date=start_date, end_date=end_date)
        if df is not None and not df.empty:
            self._misc_cache[key] = df
        return df

    def get_industry_classification(self, symbols, level="sw_l1"):
        key = f"ind_{level}_{len(symbols)}"
        cached = self._misc_cache.get(key)
        if cached is not None:
            return cached
        df = self._ds.get_industry_classification(symbols, level=level)
        if df is not None and not df.empty:
            self._misc_cache[key] = df
        return df

    def get_restricted_release(self, symbol=None, start_date=None, end_date=None):
        if symbol is not None:
            return self._get_from_raw_cache(
                "restricted_release", symbol, start_date, end_date
            )
        df = self._rebuild_full_table("restricted_release", "get_restricted_release")
        return _slice_by_date(df, start_date, end_date) if df is not None else df

    def get_news_sentiment_daily(self, symbol=None, start_date=None, end_date=None):
        if symbol is not None:
            return self._get_from_raw_cache(
                "news_sentiment_daily", symbol, start_date, end_date
            )
        df = self._rebuild_full_table(
            "news_sentiment_daily", "get_news_sentiment_daily"
        )
        return _slice_by_date(df, start_date, end_date) if df is not None else df

    def get_shareholder_data(self, symbol, start_date=None, end_date=None):
        return self._get_from_raw_cache("shareholder", symbol, start_date, end_date)

    def get_equity_pledge(self, symbol, start_date=None, end_date=None):
        return self._get_from_raw_cache("equity_pledge", symbol, start_date, end_date)

    def get_performance_forecast(self, symbol, start_date=None, end_date=None):
        return self._get_from_raw_cache(
            "performance_forecast", symbol, start_date, end_date
        )

    def get_repurchase_data(self, symbol, start_date=None, end_date=None):
        return self._get_from_raw_cache("repurchase", symbol, start_date, end_date)

    def get_audit_opinion(self, symbol, start_date=None, end_date=None):
        return self._get_from_raw_cache("audit_opinion", symbol, start_date, end_date)

    def get_dividend(self, symbol):
        return self._get_from_raw_cache("dividend", symbol)

    def get_analyst_forecast(self, symbol, start_date=None, end_date=None):
        return self._get_from_raw_cache(
            "analyst_forecast", symbol, start_date, end_date
        )

    def get_finance_indicators(self, symbol, start_date=None, end_date=None):
        return self._get_from_raw_cache(
            "finance_indicators", symbol, start_date, end_date
        )

    def get_stock_industry(self, symbol):
        sym_str = str(symbol).lower()
        cached = self._industry.get(sym_str)
        if cached is not None:
            self._cache_stats["industry"]["hit"] += 1
            return cached
        self._cache_stats["industry"]["miss"] += 1
        result = self._ds.get_stock_industry(symbol)
        self._industry[sym_str] = result if result is not None else {}
        return result

    def get_trading_calendar(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
        count: int | None = None,
    ) -> pd.DatetimeIndex:
        """Return cached trading calendar, lazy-loaded from base DS on first call."""
        if self._trading_calendar is None:
            self._trading_calendar = self._ds.get_trading_calendar()
        cal = self._trading_calendar
        if start_date is not None:
            cal = cal[cal >= pd.Timestamp(start_date)]
        if end_date is not None:
            cal = cal[cal <= pd.Timestamp(end_date)]
        if count is not None:
            cal = cal[-count:]
        return cal

    def get_cached_symbols(self) -> list[str]:
        """返回当前缓存中有行情数据（非空）的所有 symbol 列表。"""
        return [
            sym
            for sym, cache_dict in self._daily.items()
            if any(not df.empty for df in cache_dict.values())
        ]

    # ── 其余方法透传 ──────────────────────────────────────────────────

    def __getattr__(self, name):
        if name.startswith("_") or "_ds" not in self.__dict__:
            raise AttributeError(name)
        _map = self.__dict__.get("_raw_method_map")
        raw_table = _map.get(name) if _map else None
        if raw_table:
            # Methods whose first parameter is NOT 'symbol' (e.g. get_dragon_tiger_list(date))
            # cannot be indexed by symbol in _raw_cache — forward directly to base DS.
            import inspect as _inspect

            _base_fn = getattr(self._ds, name, None)
            if _base_fn is not None:
                _params = [p for p in _inspect.signature(_base_fn).parameters if p != "self"]
                if _params and _params[0] != "symbol":
                    raw_table = None
        if raw_table:
            _empty = self.__dict__.get("_empty_tables")

            def _reader(symbol=None, start_date=None, end_date=None, **kwargs):
                if _empty and raw_table in _empty:
                    self._cache_stats[raw_table]["hit"] += 1
                    return pd.DataFrame()
                if symbol:
                    sym_str = str(symbol).lower()
                    cache_dict = self._raw_cache.get(raw_table)
                    if cache_dict is not None:
                        cached = cache_dict.get(sym_str)
                        if cached is None and "." in sym_str:
                            cached = cache_dict.get(sym_str.split(".")[0])
                        if cached is not None:
                            self._cache_stats[raw_table]["hit"] += 1
                            if cached.empty:
                                return cached
                            return _slice_by_date(cached, start_date, end_date)

                    self._cache_stats[raw_table]["miss"] += 1
                    # 首次 miss → batch 加载全表
                    batch_result = self._batch_load_table_on_miss(
                        raw_table, symbol, start_date, end_date
                    )
                    if batch_result is not None:
                        self._cache_stats[raw_table]["hit"] += 1
                        return batch_result

                if symbol is not None:
                    logger.warning(
                        "Session cache: %s miss for %s, returning empty (should not happen)",
                        name,
                        symbol,
                    )
                    return pd.DataFrame()
                # symbol=None: cross-symbol query, fall back to base DS
                if name not in self._warned_no_symbol:
                    self._warned_no_symbol.add(name)
                    logger.warning(
                        "Session cache: %s() called without symbol, falling back to disk",
                        name,
                    )
                # 不硬传 start_date/end_date — 新闻/热度等接口有自己独特的参数名 (date/sources 等)
                fn = getattr(self._ds, name)
                try:
                    return fn(**kwargs)
                except TypeError:
                    # 极少数方法仍需要 start_date/end_date 位置参数
                    return fn(start_date=start_date, end_date=end_date, **kwargs)

            object.__setattr__(self, name, _reader)
            return _reader

        if name in _KNOWN_MACRO_NO_SYMBOL:

            def _macro_reader(*args, **kwargs):
                df = self._macro_cache.get(name)
                if df is not None:
                    result = df
                    end_date = kwargs.get("end_date")
                    start_date = kwargs.get("start_date")
                    if end_date:
                        if isinstance(result.index, pd.DatetimeIndex):
                            result = result[result.index <= pd.Timestamp(end_date)]
                        elif "date" in result.columns:
                            result = result[result["date"] <= pd.Timestamp(end_date)]
                    if start_date:
                        if isinstance(result.index, pd.DatetimeIndex):
                            result = result[result.index >= pd.Timestamp(start_date)]
                        elif "date" in result.columns:
                            result = result[result["date"] >= pd.Timestamp(start_date)]
                    return result
                return getattr(self._ds, name)(*args, **kwargs)

            object.__setattr__(self, name, _macro_reader)
            return _macro_reader

        try:
            logger.warning(
                "Session cache: %s() not cached, forwarding to base DS", name
            )
            result = getattr(self._ds, name)
            object.__setattr__(self, name, result)
            return result
        except AttributeError:
            logger.warning(
                "Session cache: unknown attribute '%s', returning empty",
                name,
            )

            def _empty(*args, **kwargs):
                return pd.DataFrame()

            return _empty
