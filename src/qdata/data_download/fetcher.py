"""数据采集器 — Router 下载原始数据 → 持久化 Parquet 存储

Usage:
    # 每日增量（推荐）
    python -m qdata.data_download.cli --date 2026-04-28

    # 指定区间
    python -m qdata.data_download.cli --start 2026-03-01 --end 2026-03-15

    # 全量回填
    python -m qdata.data_download.cli --backfill --years 5

    # 只处理指定表
    python -m qdata.data_download.cli --date 2026-04-28 --table stock_daily

    # 强制刷新
    python -m qdata.data_download.cli --date 2026-04-28 --force
"""

from __future__ import annotations

import argparse
import logging
import os
import re
import sys
import threading
import time
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor, TimeoutError, as_completed
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import pandas as pd
import requests

from ..core.config import ALL_SYMBOLS_FILE, INDICES
from qdata.schemas import (
    TABLES,
    get_provider_method,
    get_table_schema,
    list_tables,
)
from ..core.store import StoreManager
from ..core.symbols import get_symbols_for_universe
from ..data.router import AutoDataSource, ErrorType, classify_error
from .config import (
    ADJUST_TYPES,
    BACKFILL_MAX_WORKERS,
    BACKFILL_YEARS,
    CORE_TABLES,
    DEFAULT_BASE_DIR,
    DEFAULT_COUNT_FALLBACK,
    DEFAULT_SYMBOLS,
    FETCH_MAX_WORKERS,
    FETCH_TRADING_DAYS_PER_YEAR,
    INDEX_VALUATION_CODES,
    INDUSTRY_LEVEL,
)
from .normalizers import DataNormalizer

logger = logging.getLogger(__name__)

_rate_lock = threading.Lock()
_rate_last: float = 0.0
_RATE_INTERVAL = 0.25
_tencent_session_local = threading.local()
_sina_session_local = threading.local()


def _tencent_session() -> requests.Session:
    session = getattr(_tencent_session_local, "session", None)
    if session is None:
        session = requests.Session()
        session.headers.update({"User-Agent": "Mozilla/5.0"})
        _tencent_session_local.session = session
    return session


def _sina_session() -> requests.Session:
    session = getattr(_sina_session_local, "session", None)
    if session is None:
        session = requests.Session()
        session.headers.update({"User-Agent": "Mozilla/5.0"})
        _sina_session_local.session = session
    return session


def _fetch_tencent_daily(
    symbol: str,
    start_date: str | None,
    end_date: str | None,
    adjust: str,
) -> pd.DataFrame:
    """轻量腾讯日线客户端。

    AKShare 的腾讯封装会经过多层 fallback 和进度条，在全市场回补时吞吐量
    很低。腾讯接口本身支持明确的区间和三种复权字段，直接调用可用于大批量
    下载；调用方通过 QDATA_FAST_TENCENT=1 显式启用，默认仍走 AutoDataSource。
    """
    from qdata.core.market_rules import market_prefix

    raw_symbol = str(symbol).upper().strip()
    code = raw_symbol.split(".", 1)[0]
    prefix = market_prefix(raw_symbol)
    field = {"qfq": "qfqday", "hfq": "hfqday", "none": "day"}.get(adjust, "qfqday")
    params = {
        "param": (
            f"{prefix}{code},day,{(start_date or '1990-01-01')},"
            f"{(end_date or '2050-01-01')},500,{'' if adjust == 'none' else adjust}"
        )
    }
    last_error: Exception | None = None
    for attempt in range(int(os.environ.get("QDATA_TENCENT_RETRIES", "2")) + 1):
        try:
            response = _tencent_session().get(
                "https://web.ifzq.gtimg.cn/appstock/app/fqkline/get",
                params=params,
                timeout=float(os.environ.get("QDATA_TENCENT_TIMEOUT", "5")),
            )
            response.raise_for_status()
            payload = response.json()
            rows = payload.get("data", {}).get(f"{prefix}{code}", {}).get(field, [])
            if not rows:
                return pd.DataFrame()
            frame = pd.DataFrame([row[:6] for row in rows], columns=[
                "date", "open", "close", "high", "low", "volume"
            ])
            frame["date"] = pd.to_datetime(frame["date"], errors="coerce")
            frame = frame.dropna(subset=["date"])
            for col in ["open", "close", "high", "low", "volume"]:
                frame[col] = pd.to_numeric(frame[col], errors="coerce")
            # 腾讯 volume 单位为手，canonical schema 使用股；成交额为估算值。
            frame["volume"] = frame["volume"] * 100.0
            frame["amount"] = (frame["volume"] * frame["close"]).round(2)
            return frame.set_index("date").sort_index()
        except Exception as exc:  # pragma: no cover - 网络瞬态错误
            last_error = exc
            if attempt < int(os.environ.get("QDATA_TENCENT_RETRIES", "2")):
                time.sleep(0.5 * (attempt + 1))
    if last_error is not None:
        raise last_error
    return pd.DataFrame()


def _fetch_sina_daily(
    symbol: str,
    start_date: str | None,
    end_date: str | None,
) -> pd.DataFrame:
    """新浪未复权日线接口，作为腾讯 WAF/东财不可用时的可用底座。"""
    from qdata.core.market_rules import market_prefix

    raw_symbol = str(symbol).upper().strip()
    code = raw_symbol.split(".", 1)[0]
    prefix = market_prefix(raw_symbol)
    params = {"symbol": f"{prefix}{code}", "scale": "240", "ma": "no", "datalen": "1000"}
    last_error: Exception | None = None
    sina_retries = int(os.environ.get("QDATA_SINA_RETRIES", "2"))
    for attempt in range(sina_retries + 1):
        try:
            response = _sina_session().get(
                "https://quotes.sina.cn/cn/api/jsonp_v2.php/var%20_data=/CN_MarketData.getKLineData",
                params=params,
                timeout=float(os.environ.get("QDATA_SINA_TIMEOUT", "10")),
            )
            response.raise_for_status()
            text = response.text.strip()
            if text.startswith("["):
                rows = response.json()
            else:
                match = re.search(r"var\s+_data\s*=\s*\((.*)\);?\s*$", text, re.S)
                rows = __import__("json").loads(match.group(1)) if match else []
            if not rows:
                return pd.DataFrame()
            frame = pd.DataFrame(rows)
            frame = frame.rename(columns={"day": "date"})
            frame["date"] = pd.to_datetime(frame["date"], errors="coerce")
            frame = frame.dropna(subset=["date"])
            for col in ["open", "high", "low", "close", "volume"]:
                if col in frame.columns:
                    frame[col] = pd.to_numeric(frame[col], errors="coerce")
            if start_date:
                frame = frame[frame["date"] >= pd.Timestamp(start_date)]
            if end_date:
                frame = frame[frame["date"] <= pd.Timestamp(end_date)]
            if "volume" in frame.columns and "close" in frame.columns:
                frame["amount"] = (frame["volume"] * frame["close"]).round(2)
            return frame.set_index("date").sort_index()
        except Exception as exc:  # pragma: no cover - 网络瞬态错误
            last_error = exc
            if attempt < sina_retries:
                time.sleep(0.5 * (attempt + 1))
    if last_error is not None:
        raise last_error
    return pd.DataFrame()


def _rate_limit():
    """跨线程请求频率限制，确保 API 调用间隔不小于 _RATE_INTERVAL 秒。"""
    global _rate_last
    with _rate_lock:
        now = time.time()
        wait = _RATE_INTERVAL - (now - _rate_last)
        if wait > 0:
            time.sleep(wait)
            _rate_last = time.time()
        else:
            _rate_last = now


_ALL_TABLES = frozenset(list_tables())



from ..core.date_utils import normalize_date_str as _normalize_date


@dataclass
class FetchContext:
    """统一的 fetch 上下文参数。"""

    symbols: list[str]
    start_date: datetime | None
    end_date: datetime
    force: bool

    @property
    def is_single_day(self) -> bool:
        return self.start_date is not None and self.start_date == self.end_date

    @property
    def end_date_str(self) -> str:
        return self.end_date.strftime("%Y-%m-%d")

    @property
    def start_date_str(self) -> str | None:
        return self.start_date.strftime("%Y-%m-%d") if self.start_date else None


TableHandler = Callable[[Any, FetchContext], int]
_table_handlers: dict[str, TableHandler] = {}


def register_handler(table_name: str):
    """装饰器注册表处理函数。"""

    def decorator(fn: TableHandler):
        _table_handlers[table_name] = fn
        return fn

    return decorator


class DataFetcher:
    def __init__(self, base_dir: str = DEFAULT_BASE_DIR, merge_mode: bool = False):
        self._manager = StoreManager(base_dir, table_registry=TABLES)
        self._ds = AutoDataSource()
        # 当前 fetch 调用的日期边界。所有分区写入统一经过这个边界，防止
        # 某些供应商接口忽略 start/end 参数时把历史全量数据写进回补目录。
        self._active_context: FetchContext | None = None
        # 下载诊断：保留失败标的，供下载报告判断覆盖率，而不是只看 handler 是否抛异常。
        self._fetch_failures: dict[str, list[str]] = {}
        self._trading_days_cache: list[str] | None = None
        if merge_mode and hasattr(self._ds, "set_merge_mode"):
            self._ds.set_merge_mode(enabled=True)
        self._normalizer = DataNormalizer()
        self._st_set_cache: set[str] | None = None

    def _get_st_set(self) -> set[str]:
        """懒加载 ST/*ST 股票集合,按代码大写返回。

        优先级:
          1. 尝试 ``core.symbols`` / adapter 的 ST 列表(如 Lixinger ``get_st_stocks``)
          2. 退化到 ``st_history`` 表的当日 is_st 标志
          3. 全部失败时返回空集(等同于无 ST,涨跌停按 10% 计算)
        """
        if self._st_set_cache is not None:
            return self._st_set_cache
        result: set[str] = set()
        # 路径 1: 通过 ds.get_st_stocks 获取
        try:
            getter = getattr(self._ds, "get_st_stocks", None)
            if callable(getter):
                st_list = getter() or []
                result = {str(s).upper() for s in st_list}
        except Exception as e:
            logger.debug("get_st_stocks failed: %s", e)
        # 路径 2: 退化到 st_history 表
        if not result:
            try:
                from datetime import datetime as _dt

                today = _dt.now().strftime("%Y-%m-%d")
                st_df = self._manager.read(
                    "st_history", where={"date": today}, columns=["symbol", "is_st"]
                )
                if st_df is not None and not st_df.empty:
                    result = {
                        str(s).upper()
                        for s, is_st in zip(st_df["symbol"], st_df["is_st"])
                        if bool(is_st)
                    }
            except Exception as e:
                logger.debug("st_history fallback failed: %s", e)
        self._st_set_cache = result
        return result

    def get_fetch_diagnostics(self) -> dict[str, list[str]]:
        """返回最近一次 fetch 的失败标的（去重并保持稳定顺序）。"""
        return {
            table: sorted(set(symbols))
            for table, symbols in self._fetch_failures.items()
            if symbols
        }

    def _get_trading_days(self) -> list[str] | None:
        """懒加载交易日历列表。

        使用 AutoDataSource.get_trading_calendar() 获取实际交易日，
        避免用 pd.bdate_range（含法定假日导致 false positive 缺口）。
        失败时返回 None，由调用方回退到 pd.bdate_range。
        """
        if self._trading_days_cache is not None:
            return self._trading_days_cache
        try:
            import pandas as pd
            # 先尝试本地 trading_calendar 表
            try:
                cal_df = self._manager.read(
                    "trading_calendar",
                    columns=["date", "is_trading_day"],
                )
                if cal_df is not None and not cal_df.empty:
                    if "is_trading_day" in cal_df.columns:
                        trading = cal_df[
                            cal_df["is_trading_day"].astype("boolean").fillna(False)
                        ]["date"]
                    else:
                        trading = cal_df["date"]
                    self._trading_days_cache = sorted(
                        d.strftime("%Y-%m-%d") if hasattr(d, 'strftime') else str(d)
                        for d in trading
                    )
                    if self._trading_days_cache:
                        return self._trading_days_cache
            except Exception:
                pass

            # Fallback: via AutoDataSource
            cal = self._ds.get_trading_calendar()
            if cal is not None:
                cal_list = list(cal)
                self._trading_days_cache = sorted(
                    d.strftime("%Y-%m-%d") if hasattr(d, 'strftime') else str(d)
                    for d in pd.DatetimeIndex(cal_list)
                )
                if self._trading_days_cache:
                    return self._trading_days_cache
        except Exception as e:
            logger.debug("Failed to load trading calendar: %s", e)
        return None

    def _upsert_write(self, table_name: str, data: pd.DataFrame) -> None:
        if data is None or data.empty:
            return
        data = data.copy()
        schema_def = get_table_schema(table_name)
        partition_col = schema_def.partition_by

        # 强制执行本次 fetch 的时间边界。历史上 north_holdings、部分财务和
        # AkShare fallback 接口会忽略传入的日期参数；若不在统一写入层兜底，
        # 一个三个月回补任务可能静默写入多年历史数据。
        ctx = self._active_context
        if ctx is not None and partition_col and partition_col in data.columns:
            dates = pd.to_datetime(data[partition_col], errors="coerce")
            keep = dates.notna()
            if ctx.start_date is not None:
                keep &= dates >= pd.Timestamp(ctx.start_date).normalize()
            keep &= dates <= pd.Timestamp(ctx.end_date).normalize()
            dropped = int((~keep).sum())
            if dropped:
                logger.warning(
                    "%s: dropped %d rows outside requested range %s~%s",
                    table_name,
                    dropped,
                    ctx.start_date_str or "-inf",
                    ctx.end_date_str,
                )
            data = data.loc[keep].copy()
            if data.empty:
                return

        if partition_col is None:
            self._manager.upsert_write_meta(table_name, data)
            return

        for col in schema_def.schema:
            if col not in data.columns:
                data[col] = None

        # Enforce target types to prevent schema drift (e.g. symbol as double→string)
        target_types = schema_def.schema
        for col in list(target_types):
            if col not in data.columns:
                continue
            target = target_types[col]
            actual = str(data[col].dtype)
            try:
                if target == "string" and actual in ("double", "int64", "float64"):
                    data[col] = data[col].fillna("").apply(
                        lambda x: str(int(float(x))) if isinstance(x, (int, float)) and pd.notna(x) else str(x) if pd.notna(x) else ""
                    )
                elif target == "float64" and actual in ("int64", "int32", "int8"):
                    data[col] = data[col].astype(float)
                elif target == "int64" and actual in ("float64", "float32"):
                    data[col] = data[col].fillna(0).astype("int64")
                elif target == "date" and not pd.api.types.is_datetime64_any_dtype(data[col].dtype):
                    data[col] = pd.to_datetime(data[col], errors="coerce")
            except Exception:
                pass  # best-effort type enforcement

        for pv in data[partition_col].unique():
            if pd.isna(pv):
                continue
            str_pv = (
                pv.strftime("%Y-%m-%d") if isinstance(pv, pd.Timestamp) else str(pv)
            )
            new_part = data[data[partition_col] == pv]
            self._manager.upsert_write(table_name, new_part, partition_value=str_pv)

    def _upsert_write_meta(self, table_name: str, data: pd.DataFrame) -> None:
        """兼容包装，委托给 StoreManager.upsert_write_meta（带锁保护）"""
        self._manager.upsert_write_meta(table_name, data)

    def _should_skip(self, table_name: str, ctx: FetchContext) -> bool:
        """判断是否需要跳过（已有数据且不强制刷新）。

        范围模式语义（全量缺口检查，防止历史缺口被当成"已完成"而永不修复）：
        - 范围内所有预期交易日分区都存在 → 跳过
        - 只要有任一缺口（含最新日缺失）→ 不跳过，交由 handler 补齐
        """
        if ctx.force:
            return False
        schema = get_table_schema(table_name)
        if not schema.partition_by:
            return self._manager.exists(table_name)
        if ctx.is_single_day:
            return self._manager.has_partition(table_name, ctx.end_date_str)
        # 范围模式：检查范围内所有交易日分区是否都存在
        if ctx.start_date is None:
            return False
        existing = set(self._manager.list_partitions(table_name))
        expected_str = self._expected_partition_set(ctx)
        if not expected_str:
            return False
        return expected_str.issubset(existing)

    def _expected_partition_set(self, ctx: FetchContext) -> set[str]:
        """范围内的预期交易日分区集合（YYYY-MM-DD）。

        有交易日历时用日历，否则退化为工作日（含法定假日，可能略多）。
        """
        if ctx.start_date is None:
            return set()
        start_str = ctx.start_date.strftime("%Y-%m-%d")
        trading_days = self._get_trading_day_set()
        if trading_days:
            return {d for d in trading_days if start_str <= d <= ctx.end_date_str}
        expected = pd.bdate_range(ctx.start_date, ctx.end_date)
        return {d.strftime("%Y-%m-%d") for d in expected}

    def _incremental_range(self, table_name: str, ctx: FetchContext) -> tuple[str, str]:
        """返回 handler 应使用的 [start, end] 日期。

        - force / 单日模式 / 无 partition / 无 start_date → 返回原始 range
        - 历史 [start, latest_existing] 存在缺口 → 返回原始 range（全量重拉修复缺口，
          防止把缺口当成"已完成"而永不补齐；配合 _should_skip 全量缺口检查）
        - 历史连续无缺口 → 把 start 裁剪为 latest_existing+1，只增量拉最新，避免
          拉历史全量再逐 partition upsert
        """
        if ctx.force or ctx.is_single_day or ctx.start_date is None:
            # ctx.start_date is None 时直接返回 None，不经过 ctx.start_date_str：
            # 该 property 在真实 FetchContext 上等价（None → None），但在测试用
            # MagicMock(ctx) 时会把 "start_date is None" 和 "start_date_str 是
            # 自动生成的 Mock" 两件事拆开，导致下游把 Mock 当日期解析而崩溃。
            start = ctx.start_date_str if ctx.start_date is not None else None
            return start, ctx.end_date_str
        schema = get_table_schema(table_name)
        if schema is None or not schema.partition_by:
            return ctx.start_date_str, ctx.end_date_str
        existing = set(self._manager.list_partitions(table_name))
        if not existing:
            return ctx.start_date_str, ctx.end_date_str
        latest_existing = max(existing)  # YYYY-MM-DD
        original_start = ctx.start_date.strftime("%Y-%m-%d")
        # 历史缺口检查：[start, latest_existing] 内的预期交易日若未全部存在，
        # 说明有历史缺口，返回全量 range 让 handler 重拉修复（而非只补最新）。
        expected_hist = {
            d for d in self._expected_partition_set(ctx) if d <= latest_existing
        }
        if expected_hist and not expected_hist.issubset(existing):
            return original_start, ctx.end_date_str
        next_day = (pd.Timestamp(latest_existing) + pd.Timedelta(days=1)).strftime(
            "%Y-%m-%d"
        )
        incremental_start = max(original_start, next_day)
        if incremental_start > ctx.end_date_str:
            # 已有最新 partition 等于/晚于 end_date：handler 不需要拉，
            # 给空 [end, end] 让 handler 自行处理
            return ctx.end_date_str, ctx.end_date_str
        return incremental_start, ctx.end_date_str

    def _get_trading_day_set(self) -> set[str]:
        """交易日历（YYYY-MM-DD 集合），进程内缓存；获取失败返回空集。"""
        if self._trading_days_cache is None:
            try:
                cal = self._ds.get_trading_calendar()
                if cal is not None and len(cal) > 0:
                    self._trading_days_cache = [
                        d.strftime("%Y-%m-%d") for d in pd.DatetimeIndex(cal)
                    ]
                else:
                    self._trading_days_cache = []
            except Exception as e:
                logger.debug("trading calendar unavailable: %s", e)
                self._trading_days_cache = []
        return set(self._trading_days_cache)

    def _load_full_symbols(self) -> list[str]:
        """加载全量股票列表。"""
        from ..core.config import ALL_SYMBOLS_FILE

        symbols_file = ALL_SYMBOLS_FILE
        if symbols_file.exists():
            symbols = [
                line.strip()
                for line in symbols_file.read_text().splitlines()
                if line.strip() and not line.startswith("#")
            ]
            if symbols:
                return sorted(symbols)

        from ..data.stock_pools import get_commercial_symbols

        return get_commercial_symbols()

    def get_local_symbols(
        self, table: str, partition_value: str | None = None
    ) -> list[str]:
        """获取本地 parquet 中已有 symbol 列表。"""
        schema_def = get_table_schema(table)
        if schema_def is None:
            return []
        if "symbol" not in schema_def.schema:
            return []
        try:
            return self._manager.distinct(
                table, "symbol", partition_value=partition_value
            )
        except Exception as e:
            logger.debug("Failed to get local symbols for %s: %s", table, e)
            return []

    def find_missing_symbols(
        self, table: str, dates: list[str], full_symbols: list[str] | None = None
    ) -> dict[str, list[str]]:
        """对比全集 vs 本地已有，返回每个日期缺失的 symbol。

        Returns:
            {date: [missing_symbol1, missing_symbol2, ...]}
            空 dict 表示所有日期都是完整的
        """
        if full_symbols is None:
            full_symbols = self._load_full_symbols()

        full_set = set(full_symbols)
        missing: dict[str, list[str]] = {}

        for d in dates:
            if not self._manager.has_partition(table, d):
                missing[d] = sorted(full_set)
                continue
            local = self.get_local_symbols(table, partition_value=d)
            local_set = set(local)
            diff = sorted(full_set - local_set)
            if diff:
                missing[d] = diff

        return missing

    def fill_gaps(
        self,
        dates: list[str] | None = None,
        tables: list[str] | None = None,
        max_missing_per_date: int = 0,
    ) -> dict[str, dict]:
        """补充缺失的股票数据：只下载缺失 symbol，追加到已有分区。

        Args:
            dates: 要检查的日期列表，None = 最近 5 个本地已有分区
            tables: 要检查的表，None = 所有日频分区表（有 symbol 列的）
            max_missing_per_date: 每次最多补 N 个 symbol，0 = 不限制

        Returns:
            {date: {"checked": N, "filled": M, "skipped": K, "failed": F}}
        """

        full_symbols = self._load_full_symbols()
        logger.info("Full symbol set: %d stocks", len(full_symbols))

        if tables is None:
            all_tables = sorted(set(_table_handlers.keys()) | set(list_tables()))
            tables = [
                t
                for t in all_tables
                if t in _table_handlers
                and get_table_schema(t) is not None
                and get_table_schema(t).partition_by is not None
                and "symbol" in get_table_schema(t).schema
            ]

        if dates is None:
            candidates = set()
            for t in tables:
                schema_def = get_table_schema(t)
                pvs = self._manager._partition.list_all_partitions(
                    t,
                    schema_def.storage_layer,
                    schema_def.partition_by,
                )
                candidates.update(pvs)
            dates = sorted(candidates)[-5:]

        report: dict[str, dict] = {}

        for table in tables:
            missing = self.find_missing_symbols(table, dates, full_symbols)

            for d in dates:
                missed = missing.get(d, [])
                if not missed:
                    continue

                if max_missing_per_date > 0 and len(missed) > max_missing_per_date:
                    logger.info(
                        "  %s %s: %d symbols missing (capped at %d)",
                        table,
                        d,
                        len(missed),
                        max_missing_per_date,
                    )
                    missed = missed[:max_missing_per_date]

                logger.info(
                    "  %s %s: filling %d missing symbols ...", table, d, len(missed)
                )

                ok = self.fetch(
                    symbols=missed,
                    start_date=d,
                    end_date=d,
                    tables=[table],
                    force=False,
                    max_workers=FETCH_MAX_WORKERS,
                )

                if d not in report:
                    report[d] = {"checked": 0, "filled": 0, "failed": 0, "skipped": 0}

                report[d]["checked"] += 1
                if ok:
                    report[d]["filled"] += len(missed)
                else:
                    report[d]["failed"] += len(missed)

        return report

    def verify_completeness(
        self, tables: list[str] | None = None, days: int = 5
    ) -> list[dict]:
        """检查最近 N 天本地 symbol 完整性，返回摘要。

        Returns:
            [{table, date, total_full, total_local, missing_count, missing_symbols}]
        """
        full_symbols = self._load_full_symbols()

        if tables is None:
            all_tables = sorted(set(_table_handlers.keys()) | set(list_tables()))
            tables = [
                t
                for t in all_tables
                if t in _table_handlers
                and get_table_schema(t) is not None
                and get_table_schema(t).partition_by is not None
                and "symbol" in get_table_schema(t).schema
            ]

        candidates = set()
        for t in tables:
            schema_def = get_table_schema(t)
            pvs = self._manager._partition.list_all_partitions(
                t, schema_def.storage_layer, schema_def.partition_by
            )
            candidates.update(pvs)
        dates = sorted(candidates)[-days:]

        results: list[dict] = []
        for table in tables:
            for d in dates:
                local = self.get_local_symbols(table, partition_value=d)
                full_set = set(full_symbols)
                local_set = set(local)
                diff = sorted(full_set - local_set)
                results.append(
                    {
                        "table": table,
                        "date": d,
                        "total_full": len(full_symbols),
                        "total_local": len(local),
                        "missing_count": len(diff),
                        "missing_symbols": diff[:10],
                    }
                )

        return results

    def _date_range_to_count(
        self,
        start_date: datetime | None,
        end_date: datetime,
    ) -> int:
        """日期范围估算交易日数（API count 参数）。"""
        if start_date is None:
            return DEFAULT_COUNT_FALLBACK
        delta = end_date - start_date
        years = delta.days / 365.25
        return max(
            DEFAULT_COUNT_FALLBACK, int(years * FETCH_TRADING_DAYS_PER_YEAR + 100)
        )

    def _flatten_symbol_dict(
        self, data: dict[str, pd.DataFrame], table_name: str
    ) -> pd.DataFrame:
        """将 {symbol: DataFrame} 展平为单表，重置索引添加 symbol 列。"""
        from .normalizers import _to_storage_symbol

        frames = []
        for sym, df in data.items():
            if df is None or df.empty:
                continue
            flat = df.copy()
            idx_name = df.index.name
            if idx_name and idx_name not in flat.columns:
                # Index needs to be promoted — only safe when name is NOT a column
                flat = df.reset_index()
            elif idx_name and idx_name in flat.columns:
                # index.name == 'date' but 'date' already a column (pandas 3.x reset_index bug)
                # Skip reset_index, date is already present
                pass
            flat["symbol"] = _to_storage_symbol(sym)
            frames.append(flat)
        if not frames:
            return pd.DataFrame()
        return pd.concat(frames, ignore_index=True)

    @register_handler("stock_daily")
    def _fetch_stock_daily(self, ctx: FetchContext) -> int:
        # NOTE: do NOT call _should_skip here. It only checks partition existence,
        # which would mask missing adjust types or missing symbols inside an
        # existing partition. `_needed_stock_daily_adjusts()` already handles
        # "no partition" by returning all 3 adjusts, and "all adjusts present"
        # by returning [].
        if not ctx.symbols:
            if ctx.symbols is None:
                ctx.symbols = self._load_full_symbols()
            else:
                logger.info("stock_daily: no symbols, skip")
                return 0
        needed = self._needed_stock_daily_adjusts(ctx)
        if not needed:
            logger.info(
                "stock_daily %s: all 3 adjust types (qfq/hfq/none) already cached, skip",
                ctx.end_date_str,
            )
            return 0
        total = 0
        sina_only = os.environ.get("QDATA_FAST_SINA_ONLY", "").lower() in {
            "1", "true", "yes"
        }
        if sina_only:
            # 新浪接口只提供未复权行情，绝不把原始价格伪装成 qfq/hfq。
            needed = ["none"]
        fast_tencent = os.environ.get("QDATA_FAST_TENCENT", "").lower() in {
            "1", "true", "yes"
        }
        inc_start, inc_end = self._incremental_range("stock_daily", ctx)
        from ..core.store.normalize import compute_missing_derived_fields as _cmdf

        for adj in needed:
            if (
                ctx.is_single_day
                and len(ctx.symbols) > 1
                and not sina_only
                and not fast_tencent
            ):
                try:
                    raw = self._ds.get_stock_daily(
                        list(ctx.symbols),
                        start_date=ctx.end_date_str,
                        end_date=ctx.end_date_str,
                        adjust=adj,
                    )
                    if isinstance(raw, dict) and raw:
                        bulk_df = self._flatten_symbol_dict(raw, "stock_daily")
                        if not bulk_df.empty:
                            bulk_df["adjust"] = adj
                            bulk_df = self._normalizer.normalize(
                                "stock_daily", bulk_df, {"adjust": adj}
                            )
                            bulk_df = _cmdf(bulk_df)
                            self._upsert_write("stock_daily", bulk_df)
                            rows = len(bulk_df)
                            total += rows
                            logger.info(
                                "  stock_daily adjust=%s (bulk %s): %d rows",
                                adj,
                                ctx.end_date_str,
                                rows,
                            )
                            continue
                except Exception as e:
                    logger.debug(
                        "  stock_daily bulk fetch adjust=%s failed, falling back: %s",
                        adj,
                        e,
                    )

            # 区间回补也按单标的并发请求，而不是把 30 个标的交给 adapter
            # 内部串行循环。腾讯 fallback 对当前网络可用，吞吐量提升一个数量级；
            # _fetch_and_store_concurrent 会保留失败标的，后续质量报告可判定覆盖率。
            def _fetch_one(sym, sd, ed, _adj=adj):
                if sina_only:
                    return _fetch_sina_daily(sym, sd, ed)
                if fast_tencent:
                    return _fetch_tencent_daily(sym, sd, ed, _adj)
                return self._ds.get_stock_daily(
                    sym, start_date=sd, end_date=ed, adjust=_adj
                )

            stock_workers = int(
                os.environ.get("QDATA_STOCK_DAILY_WORKERS", str(FETCH_MAX_WORKERS))
            )
            rows = self._fetch_and_store(
                "stock_daily",
                _fetch_one,
                ctx.symbols,
                context_data={"adjust": adj},
                start_date=inc_start,
                end_date=inc_end,
                max_workers=max(1, min(ctx.symbols and stock_workers or 1, 32)),
                postprocess=_cmdf,
            )
            total += rows
            logger.info("  stock_daily adjust=%s: %d rows", adj, rows)
        if total:
            logger.info(
                "  stock_daily: total %d rows (adjust=%s)", total, ",".join(needed)
            )
        return total

    @register_handler("adj_factor")
    def _fetch_adj_factor(self, ctx: FetchContext) -> int:
        if self._should_skip("adj_factor", ctx):
            return 0
        symbols = (
            ctx.symbols if ctx.symbols is not None else self._load_full_symbols()
        )
        if not symbols:
            logger.info("adj_factor: no symbols, skip")
            return 0
        if ctx.is_single_day and len(symbols) > 1:
            try:
                raw = self._ds.get_adj_factor(
                    list(symbols),
                    start_date=ctx.end_date_str,
                    end_date=ctx.end_date_str,
                )
                if isinstance(raw, dict) and raw:
                    bulk_df = self._flatten_symbol_dict(raw, "adj_factor")
                    if not bulk_df.empty:
                        bulk_df = self._normalizer.normalize("adj_factor", bulk_df)
                        self._upsert_write("adj_factor", bulk_df)
                        logger.info(
                            "  adj_factor (bulk %s): %d rows",
                            ctx.end_date_str,
                            len(bulk_df),
                        )
                        return len(bulk_df)
            except Exception as e:
                logger.debug(
                    "  adj_factor bulk fetch failed, falling back: %s", e
                )
        inc_start, inc_end = self._incremental_range("adj_factor", ctx)
        return self._fetch_and_store(
            "adj_factor",
            lambda s, sd, ed: self._ds.get_adj_factor(
                s, start_date=sd, end_date=ed
            ),
            symbols,
            start_date=inc_start,
            end_date=inc_end,
        )

    def _needed_stock_daily_adjusts(self, ctx: FetchContext) -> list[str]:
        """Return which adjust types still need to be fetched for stock_daily."""
        if ctx.force:
            return list(ADJUST_TYPES)
        existing = self._existing_stock_daily_adjusts(ctx)
        if existing is None:
            return list(ADJUST_TYPES)
        return [a for a in ADJUST_TYPES if a not in existing]

    def _existing_stock_daily_adjusts(self, ctx: FetchContext) -> set[str] | None:
        """Read existing adjust values from storage for target date(s).

        Only treats an adjust as "existing" when its symbol count is at least
        70% of the none-adjust symbol count.  This prevents a single-digit qfq
        batch from permanently locking out future re-fetches (the 116-day
        adjust-imbalance bug).

        Returns None if no data exists (all adjusts needed)."""
        try:
            target = ctx.end_date_str if ctx.is_single_day else self._manager.latest_partition_value("stock_daily")
            if target is None:
                return None
            if not self._manager.has_partition("stock_daily", target):
                return None
            where = {"date": pd.Timestamp(target).date()}

            df = self._manager.read("stock_daily", where=where, columns=["adjust", "symbol"])
            if df is None or df.empty:
                return None

            symbol_counts = df.groupby("adjust")["symbol"].nunique()
            none_count = symbol_counts.get("none", 0)
            min_required = max(1, int(none_count * 0.70))

            exists: set[str] = set()
            for adj in ADJUST_TYPES:
                cnt = symbol_counts.get(adj, 0)
                if cnt >= min_required and adj != "__NULL__":
                    exists.add(adj)

            return exists or None
        except Exception as e:
            logger.warning("Failed to check stock daily adjust types: %s", e)
            return None

    @register_handler("stock_valuation")
    def _fetch_stock_valuation(self, ctx: FetchContext) -> int:
        if self._should_skip("stock_valuation", ctx):
            return 0
        if ctx.symbols is None:
            symbols_file = ALL_SYMBOLS_FILE
            if symbols_file.exists():
                symbols = symbols_file.read_text().strip().splitlines()
            else:
                logger.warning("No symbols file found at %s", symbols_file)
                return 0
        else:
            symbols = ctx.symbols
        # Bulk 路径：daily_basic(trade_date=d) 一次返回全市场。
        # 单日 / 增量 range（inc_start <= 7 天）都按日循环 bulk 调用，
        # 11047 symbols × 1 天 = 1 次 API（vs. per-symbol 11047 次）。
        inc_start, _ = self._incremental_range("stock_valuation", ctx)
        # inc_start 可能是 None（ctx.start_date 为 None 时的原始语义）。
        # pd.Timestamp(None) 会得到 NaT，之前直接拿 NaT 算 n_days 得到 NaN，
        # 静默跳过 bulk 直落 per-symbol（上万次 API）；这里显式判 None 短路。
        inc_start_dt = pd.Timestamp(inc_start) if inc_start is not None else None
        n_days = (
            (ctx.end_date - inc_start_dt.to_pydatetime()).days + 1
            if inc_start_dt is not None
            else 0
        )
        if inc_start_dt is not None and len(symbols) > 1 and 1 <= n_days <= 7:
            total = 0
            failed_days = 0
            for d in pd.date_range(inc_start_dt, ctx.end_date):
                d_str = d.strftime("%Y-%m-%d")
                try:
                    raw = self._ds.get_valuation(
                        list(symbols), start_date=d_str, end_date=d_str
                    )
                    if isinstance(raw, dict):
                        flat = self._flatten_symbol_dict(raw, "stock_valuation")
                        if not flat.empty:
                            expected_count = len(symbols)
                            min_expected = int(expected_count * 0.7)
                            if len(flat) < min_expected:
                                logger.warning(
                                    "  stock_valuation %s: only %d/%d symbols returned, "
                                    "skipping overwrite to preserve existing data",
                                    d_str, len(flat), expected_count,
                                )
                                failed_days += 1
                            else:
                                self._upsert_write("stock_valuation", flat)
                                total += len(flat)
                except Exception as e:
                    failed_days += 1
                    logger.debug("  stock_valuation bulk day %s: %s", d_str, e)
            if total:
                logger.info(
                    "  stock_valuation: bulk stored %d rows across %d days",
                    total,
                    n_days,
                )
                if failed_days:
                    logger.warning(
                        "  stock_valuation: %d/%d bulk days failed (per-symbol fallback)",
                        failed_days,
                        n_days,
                    )
                if not failed_days:
                    return total
            # 全部 bulk 失败，回退 per-symbol（保留原行为）
        elif ctx.is_single_day and len(symbols) > 1:
            try:
                raw = self._ds.get_valuation(
                    list(symbols),
                    start_date=ctx.end_date_str,
                    end_date=ctx.end_date_str,
                )
                candidate = pd.DataFrame()
                source_label = "bulk"
                if isinstance(raw, dict):
                    candidate = self._flatten_symbol_dict(raw, "stock_valuation")
                elif isinstance(raw, pd.DataFrame):
                    # merge="field" returns one already-canonical DataFrame
                    # instead of the legacy {symbol: DataFrame} shape.
                    candidate = raw
                    source_label = "merged bulk"

                if not candidate.empty:
                    expected_count = len(symbols)
                    observed_count = (
                        candidate["symbol"].nunique()
                        if "symbol" in candidate.columns
                        else len(candidate)
                    )
                    min_expected = int(expected_count * 0.7)
                    if observed_count < min_expected:
                        logger.warning(
                            "  stock_valuation %s: only %d/%d symbols, "
                            "skipping single-day overwrite",
                            ctx.end_date_str,
                            observed_count,
                            expected_count,
                        )
                    else:
                        self._upsert_write("stock_valuation", candidate)
                        logger.info(
                            "  stock_valuation: %s stored %d rows (%s)",
                            source_label,
                            len(candidate),
                            ctx.end_date_str,
                        )
                        return len(candidate)
            except Exception as e:
                logger.debug("  stock_valuation bulk fetch failed: %s", e)
        return self._fetch_and_store(
            "stock_valuation",
            lambda s, sd, ed: self._ds.get_valuation(s, start_date=sd, end_date=ed),
            symbols,
            start_date=inc_start,
            end_date=ctx.end_date,
        )

    @register_handler("index_daily")
    def _fetch_index_daily(self, ctx: FetchContext) -> int:
        if self._should_skip("index_daily", ctx):
            return 0
        if not ctx.symbols:
            return 0
        inc_start, _ = self._incremental_range("index_daily", ctx)
        inc_start_dt = pd.Timestamp(inc_start).to_pydatetime()
        total = 0
        count = self._date_range_to_count(inc_start_dt, ctx.end_date)
        for idx in INDICES:
            df = self._ds.get_index_daily(idx, end_date=ctx.end_date_str, count=count)
            if df is not None and not df.empty:
                normalized = self._normalizer.normalize(
                    "index_daily", df, {"index_code": idx}
                )
                if ctx.is_single_day:
                    target_date = pd.Timestamp(ctx.end_date.date())
                    normalized = (
                        normalized[normalized["date"] == target_date]
                        if "date" in normalized.columns
                        else normalized
                    )
                if not normalized.empty:
                    self._upsert_write("index_daily", normalized)
                    total += len(normalized)
        return total

    @register_handler("index_components")
    def _fetch_index_components(self, ctx: FetchContext) -> int:
        if self._should_skip("index_components", ctx):
            return 0
        if not ctx.symbols:
            return 0
        total = 0
        for idx in INDICES:
            try:
                df = self._ds.get_index_components(idx, ctx.end_date_str)
                if df is not None and (
                    len(df) > 0 if isinstance(df, list) else not df.empty
                ):
                    if isinstance(df, list):
                        df = pd.DataFrame(
                            {
                                "symbol": df,
                                "date": pd.Timestamp(ctx.end_date_str),
                                "index_code": idx,
                            }
                        )
                    df = self._normalizer.normalize(
                        "index_components", df, {"index_code": idx}
                    )
                    self._upsert_write("index_components", df)
                    total += len(df)
            except Exception as e:
                logger.debug("Failed to fetch index_components for %s: %s", idx, e)
        return total

    @register_handler("money_flow")
    def _fetch_money_flow(self, ctx: FetchContext) -> int:
        if self._should_skip("money_flow", ctx):
            return 0
        inc_start, _ = self._incremental_range("money_flow", ctx)
        return self._fetch_and_store(
            "money_flow",
            lambda s, sd, ed: self._ds.get_money_flow(
                s,
                start_date=sd,
                end_date=ed,
            ),
            ctx.symbols,
            start_date=inc_start,
            end_date=ctx.end_date,
        )

    @register_handler("north_money")
    def _fetch_north_money(self, ctx: FetchContext) -> int:
        if self._should_skip("north_money", ctx):
            return 0
        inc_start, _ = self._incremental_range("north_money", ctx)
        try:
            df = self._ds.get_north_money(
                start_date=inc_start, end_date=ctx.end_date_str
            )
        except TypeError:
            df = self._ds.get_north_money()
        if df is not None and not df.empty:
            df = df.reset_index()
            df = df.rename(columns={"net_inflow": "north_net_inflow"})
            south_df = None
            if hasattr(self._ds, "get_south_money"):
                try:
                    south_df = self._ds.get_south_money(
                        start_date=inc_start,
                        end_date=ctx.end_date_str,
                    )
                except TypeError:
                    south_df = self._ds.get_south_money()
                except Exception as e:
                    logger.debug("north_money merge south: %s", e)
            if south_df is not None and not south_df.empty:
                south_df = south_df.reset_index()
                south_df = south_df.rename(columns={"net_inflow": "south_net_inflow"})
                south_df = south_df[
                    [c for c in ["date", "south_net_inflow"] if c in south_df.columns]
                ]
                df = df[
                    [c for c in df.columns if c not in ("buy_amount", "sell_amount")]
                ]
                df = pd.merge(df, south_df, on="date", how="outer")
            elif "south_net_inflow" not in df.columns:
                df["south_net_inflow"] = 0.0
            if "net_inflow" not in df.columns and "north_net_inflow" in df.columns:
                df["net_inflow"] = df["north_net_inflow"]
            if ctx.is_single_day:
                target_date = ctx.end_date
                df = (
                    df[df["date"].dt.date == target_date.date()]
                    if "date" in df.columns
                    else df
                )
            if not df.empty:
                self._upsert_write("north_money", df)
                return len(df)
        return 0

    @register_handler("north_holdings")
    def _fetch_north_holdings(self, ctx: FetchContext) -> int:
        if self._should_skip("north_holdings", ctx):
            return 0
        if not ctx.symbols:
            return 0
        # Filter to A-share symbols only (沪深 SH/SZ/BJ).
        # tushare hk_hold API is used for both 北向 (A 股被外资持有)
        # and 南向 (H 股被内资持有). When symbol is an HK code, the API returns
        # south-bound holdings, which doesn't belong in the north_holdings table
        # and contaminates data (hold_amount is NaN for HK, schema assumes SH/SZ).
        # The HK list is 2000+ symbols; excluding them saves ~30 min per sync.
        a_share_symbols = [
            s for s in ctx.symbols
            if s.upper().endswith(".SH") or s.upper().endswith(".SZ") or s.upper().endswith(".BJ")
        ]
        if not a_share_symbols:
            logger.info("  north_holdings: no A-share symbols in ctx.symbols, skip")
            return 0
        total = 0
        latest_date = None
        for sym in a_share_symbols:
            try:
                raw = self._ds.get_north_money_holdings(sym)
                if raw is not None and not raw.empty:
                    df = self._normalizer.normalize(
                        "north_holdings", raw, {"symbol": sym}
                    )
                    if ctx.is_single_day:
                        target_date = pd.Timestamp(ctx.end_date.date())
                        df = (
                            df[df["date"] == target_date]
                            if "date" in df.columns
                            else df
                        )
                    if not df.empty:
                        try:
                            if isinstance(df.index, pd.DatetimeIndex):
                                sym_latest = df.index.max()
                                if latest_date is None or sym_latest > latest_date:
                                    latest_date = sym_latest
                        except (TypeError, ValueError) as ex:
                            logger.debug(
                                "  north_holdings %s: could not compare latest index: %s",
                                sym,
                                ex,
                            )
                        self._upsert_write("north_holdings", df)
                        total += len(df)
            except Exception as e:
                logger.debug("  north_holdings %s: %s", sym, e)
        if total:
            logger.info("  north_holdings: stored %d rows", total)
        if latest_date is not None:
            try:
                days_stale = (ctx.end_date - latest_date).days
            except Exception as e:
                logger.debug("Failed to compute north_holdings staleness: %s", e)
                days_stale = 999
            if days_stale > 30:
                logger.warning(
                    "  north_holdings: latest data is %d days stale (%s). "
                    "East Money free API stopped updating individual north-bound holdings "
                    "after 2024-08-16. Set TUSHARE_TOKEN for current data via tushare.hk_hold.",
                    days_stale,
                    latest_date.date() if hasattr(latest_date, "date") else latest_date,
                )
        else:
            logger.warning("  north_holdings: no data retrieved for any symbol")
        return total

    @register_handler("industry")
    def _fetch_industry(self, ctx: FetchContext) -> int:
        if self._should_skip("industry", ctx):
            return 0
        if not ctx.symbols:
            return 0
        df = self._ds.get_industry_classification(ctx.symbols)
        if df is not None and not df.empty:
            if "industry" in df.columns and "industry_l1" not in df.columns:
                df = df.rename(columns={"industry": "industry_l1"})
            df["fetch_date"] = datetime.now().date()
            self._upsert_write("industry", df)
            return len(df)
        return 0

    @register_handler("stock_info")
    def _fetch_stock_info(self, ctx: FetchContext) -> int:
        if self._should_skip("stock_info", ctx):
            return 0
        if not ctx.symbols:
            return 0
        total = 0
        rows = []
        for sym in ctx.symbols:
            info = self._ds.get_stock_info(sym)
            if info:
                row = dict(info)
                row["symbol"] = sym
                rows.append(row)
        if rows:
            df = pd.DataFrame(rows)
            df["fetch_date"] = datetime.now().date()
            self._upsert_write("stock_info", df)
            total = len(df)
        if total:
            logger.info("stock_info stored %d symbols", total)
        return total

    @register_handler("trading_calendar")
    def _fetch_trading_calendar(self, ctx: FetchContext) -> int:
        if self._should_skip("trading_calendar", ctx):
            return 0
        df = self._ds.get_trading_calendar()
        if df is not None and len(df) > 0:
            cal_df = pd.DataFrame({"date": df, "is_trading_day": True})
            cal_df["fetch_date"] = datetime.now().date()
            self._upsert_write("trading_calendar", cal_df)
            return len(cal_df)
        return 0

    @register_handler("bond_yield")
    def _fetch_bond_yield(self, ctx: FetchContext) -> int:
        if self._should_skip("bond_yield", ctx):
            return 0
        df = self._ds.get_bond_yield()
        if df is not None and not df.empty:
            df = df.reset_index()
            if ctx.is_single_day:
                target_date = ctx.end_date
                df = (
                    df[df["date"].dt.date == target_date.date()]
                    if "date" in df.columns
                    else df
                )
            if not df.empty:
                try:
                    self._upsert_write("bond_yield", df)
                    return len(df)
                except Exception as e:
                    msg = str(e)
                    # DuckDB merge_storage 路径下偶发主键冲突（同日重复写入），降级为 debug
                    if "already exists" in msg or "cannot insert" in msg:
                        logger.debug("  bond_yield: skip duplicate write for %s: %s", ctx.end_date_str, msg)
                        return 0
                    raise
        return 0

    @register_handler("macro_indicator")
    def _fetch_macro(self, ctx: FetchContext) -> int:
        if self._should_skip("macro_indicator", ctx):
            return 0
        target_date = ctx.end_date.date() if ctx.is_single_day else None
        indicators = ("shibor", "cpi", "ppi", "pmi", "m2")
        if not ctx.is_single_day:
            indicators += ("gdp", "usd_cny", "foreign_trade", "gold", "crude_oil")
        total = 0
        for indicator in indicators:
            try:
                df = self._ds.get_macro_indicator(indicator)
                if df is not None and not df.empty:
                    df = df.reset_index()
                    df["indicator"] = indicator
                    if target_date:
                        df = (
                            df[df["date"].dt.date == target_date]
                            if "date" in df.columns
                            else df
                        )
                    if not df.empty:
                        if "value" not in df.columns:
                            numeric_cols = df.select_dtypes(
                                include="number"
                            ).columns.tolist()
                            value_col = next(
                                (
                                    c
                                    for c in numeric_cols
                                    if c not in ("date", "indicator")
                            ),
                                None,
                            )
                            if value_col:
                                df = df.rename(columns={value_col: "value"})
                        # 统一列名为 (date, indicator, value)，避免不同 indicator 的 schema 冲突
                        keep_cols = {"date", "indicator", "value"}
                        extra = [c for c in df.columns if c not in keep_cols]
                        if extra:
                            df = df.drop(columns=extra)
                        self._upsert_write("macro_indicator", df)
                        total += len(df)
            except Exception as e:
                logger.debug("Failed to fetch macro_indicator %s: %s", indicator, e)
        return total

    def _fetch_and_store(
        self,
        table_name: str,
        fetch_fn,
        symbols: list[str] | None = None,
        context_key: str = "symbol",
        start_date: str | None = None,
        end_date: str | None = None,
        context_data: dict | None = None,
        max_workers: int = 0,
        batch_size: int = 0,
        postprocess: Callable[[pd.DataFrame], pd.DataFrame] | None = None,
    ) -> int:
        """通用的 per-symbol fetch 辅助函数。

        Args:
            table_name: 目标表名
            fetch_fn: 签名 (symbol, start_date, end_date) -> DataFrame
            symbols: 股票代码列表，None 表示无需 per-symbol
            context_key: 上下文键名，默认 "symbol"
            start_date: 开始日期
            end_date: 结束日期
            context_data: 额外上下文字段
            max_workers: symbol 级并发线程数，0=从 schema 读取，1=串行
            batch_size: 并发模式下每批 symbol 数量，0=从 schema 读取

        当 max_workers > 1 时，采用并发下载 + 统一收集后批量写入策略。
        """
        start_date = _normalize_date(start_date)
        end_date = _normalize_date(end_date)
        schema_def = get_table_schema(table_name)
        if max_workers == 0:
            max_workers = (
                schema_def.fetch_workers
                if schema_def and schema_def.concurrent_fetch
                else 1
            )
        if batch_size == 0:
            batch_size = schema_def.fetch_batch_size if schema_def else 500

        if symbols is None:
            try:
                raw = fetch_fn(None, start_date, end_date)
                if raw is not None and not raw.empty:
                    ctx = context_data or {}
                    df = self._normalizer.normalize(table_name, raw, ctx)
                    self._upsert_write(table_name, df)
                    total = len(df)
                    logger.info("  %s: stored %d rows", table_name, total)
                    return total
            except Exception as e:
                logger.warning("  %s: failed: %s", table_name, e)
            return 0

        if max_workers > 1 and len(symbols) > 1:
            return self._fetch_and_store_concurrent(
                table_name,
                fetch_fn,
                symbols,
                context_key,
                start_date,
                end_date,
                context_data,
                max_workers,
                batch_size,
                postprocess,
            )

        total = 0
        _MAX_RETRIES = 2
        failed_syms: list[str] = []
        for sym in symbols:
            for attempt in range(_MAX_RETRIES + 1):
                try:
                    raw = fetch_fn(sym, start_date, end_date)
                    if raw is not None and not raw.empty:
                        df = self._normalizer.normalize(
                            table_name,
                            raw,
                            {**(context_data or {}), context_key: sym},
                        )
                        self._upsert_write(table_name, df)
                        total += len(df)
                    break
                except Exception as e:
                    # 只重试瞬态错误（网络/限频）；解析类错误重试无意义
                    retryable = classify_error(e) is ErrorType.RETRYABLE
                    if retryable and attempt < _MAX_RETRIES:
                        delay = 1.0 + attempt
                        logger.debug(
                            "  %s: %s failed (attempt %d/%d), retrying in %.1fs: %s",
                            table_name, sym, attempt + 1, _MAX_RETRIES + 1, delay, e,
                        )
                        time.sleep(delay)
                    else:
                        failed_syms.append(sym)
                        logger.debug(
                            "  %s: %s failed (%s, attempt %d): %s",
                            table_name, sym, type(e).__name__, attempt + 1, e,
                        )
                        break
        if failed_syms:
            logger.warning(
                "  %s: %d/%d symbols failed (e.g. %s)",
                table_name, len(failed_syms), len(symbols), failed_syms[:5],
            )
        if total:
            logger.info(
                "  %s: stored %d rows (%d symbols)",
                table_name,
                total,
                len(symbols),
            )
        return total

    def _fetch_and_store_concurrent(
        self,
        table_name: str,
        fetch_fn,
        symbols: list[str],
        context_key: str,
        start_date: str | None,
        end_date: str | None,
        context_data: dict | None,
        max_workers: int,
        batch_size: int,
        postprocess: Callable[[pd.DataFrame], pd.DataFrame] | None = None,
    ) -> int:
        """并发 symbol 下载 + 统一收集后批量写入。"""
        start_date = _normalize_date(start_date)
        end_date = _normalize_date(end_date)
        schema_def = get_table_schema(table_name)
        t0 = time.time()
        all_rows: list[pd.DataFrame] = []
        done = 0
        failed = 0
        failed_syms: list[str] = []

        _TIMEOUT = 120
        _MAX_RETRIES = 2

        def _fetch_single(fn, sym, sd, ed):
            for attempt in range(_MAX_RETRIES + 1):
                try:
                    _rate_limit()
                    return fn(sym, sd, ed)
                except Exception as e:
                    # 只重试瞬态错误（网络/限频）；解析类错误重试无意义
                    if (
                        attempt < _MAX_RETRIES
                        and classify_error(e) is ErrorType.RETRYABLE
                    ):
                        delay = 1.0 + attempt
                        time.sleep(delay)
                    else:
                        raise

        logger.info(
            "  %s: concurrent fetch %d symbols (workers=%d, batch=%d)",
            table_name,
            len(symbols),
            max_workers,
            batch_size,
        )

        with ThreadPoolExecutor(max_workers=max_workers) as pool:
            for batch_start in range(0, len(symbols), batch_size):
                batch = symbols[batch_start : batch_start + batch_size]
                future_map = {}
                for sym in batch:
                    future = pool.submit(
                        _fetch_single, fetch_fn, sym, start_date, end_date
                    )
                    future_map[future] = sym

                for future in as_completed(future_map):
                    sym = future_map[future]
                    try:
                        raw = future.result(timeout=_TIMEOUT)
                        if raw is not None and not raw.empty:
                            df = self._normalizer.normalize(
                                table_name,
                                raw,
                                {
                                    **(context_data or {}),
                                    context_key: sym,
                                },
                            )
                            if not df.empty:
                                all_rows.append(df)
                    except TimeoutError:
                        logger.debug(
                            "  %s: %s timed out after %ds", table_name, sym, _TIMEOUT
                        )
                        failed += 1
                        failed_syms.append(sym)
                    except Exception as e:
                        logger.debug("  %s: %s failed: %s", table_name, sym, e)
                        failed += 1
                        failed_syms.append(sym)
                    done += 1

                elapsed = time.time() - t0
                total_rows = sum(len(r) for r in all_rows)
                logger.info(
                    "  %s: [%d/%d] %d rows, %.0fs (%.1f sym/s)%s",
                    table_name,
                    done,
                    len(symbols),
                    total_rows,
                    elapsed,
                    done / elapsed if elapsed > 0 else 0,
                    f", {failed} failed" if failed else "",
                )

        if failed_syms:
            self._fetch_failures.setdefault(table_name, []).extend(failed_syms)
            logger.warning(
                "  %s: %d/%d symbols failed (e.g. %s)",
                table_name, len(failed_syms), len(symbols), failed_syms[:5],
            )

        if not all_rows:
            return 0

        combined = pd.concat(all_rows, ignore_index=True)
        pk_cols = [c for c in schema_def.primary_key if c in combined.columns]
        if pk_cols:
            from qdata.core.store.validator import deduplicate_by_key

            combined = deduplicate_by_key(combined, pk_cols, keep="last")
        if postprocess is not None:
            combined = postprocess(combined)
            if combined is None or combined.empty:
                return 0
        self._upsert_write(table_name, combined)

        elapsed = time.time() - t0
        logger.info(
            "  %s: DONE — %d rows (%d symbols) in %.0fs",
            table_name,
            len(combined),
            combined[context_key].nunique()
            if context_key in combined.columns
            else len(symbols),
            elapsed,
        )
        return len(combined)

    @register_handler("finance_indicators")
    def _fetch_finance_indicators(self, ctx: FetchContext) -> int:
        return self._fetch_and_store(
            "finance_indicators",
            lambda s, sd, ed: self._ds.get_finance_indicators(
                s, start_date=sd, end_date=ed
            ),
            ctx.symbols,
            start_date=ctx.start_date,
            end_date=ctx.end_date,
        )

    @register_handler("financial_income")
    def _fetch_financial_income(self, ctx: FetchContext) -> int:
        return self._fetch_and_store(
            "financial_income",
            lambda s, sd, ed: self._ds.get_financial(s, "income", period="quarterly"),
            ctx.symbols,
        )

    @register_handler("financial_balance")
    def _fetch_financial_balance(self, ctx: FetchContext) -> int:
        return self._fetch_and_store(
            "financial_balance",
            lambda s, sd, ed: self._ds.get_financial(s, "balance", period="quarterly"),
            ctx.symbols,
        )

    @register_handler("financial_cashflow")
    def _fetch_financial_cashflow(self, ctx: FetchContext) -> int:
        return self._fetch_and_store(
            "financial_cashflow",
            lambda s, sd, ed: self._ds.get_financial(s, "cashflow", period="quarterly"),
            ctx.symbols,
        )

    @register_handler("dividend")
    def _fetch_dividend(self, ctx: FetchContext) -> int:
        return self._fetch_and_store(
            "dividend",
            lambda s, sd, ed: self._ds.get_dividend(s),
            ctx.symbols,
            start_date=ctx.start_date,
            end_date=ctx.end_date,
        )

    @register_handler("shareholder")
    def _fetch_shareholder(self, ctx: FetchContext) -> int:
        return self._fetch_and_store(
            "shareholder",
            lambda s, sd, ed: self._ds.get_shareholder_data(
                s, start_date=sd, end_date=ed
            ),
            ctx.symbols,
            start_date=ctx.start_date,
            end_date=ctx.end_date,
        )

    @register_handler("analyst_forecast")
    def _fetch_analyst_forecast(self, ctx: FetchContext) -> int:
        return self._fetch_and_store(
            "analyst_forecast",
            lambda s, sd, ed: self._ds.get_analyst_forecast(
                s, start_date=sd, end_date=ed
            ),
            ctx.symbols,
            start_date=ctx.start_date,
            end_date=ctx.end_date,
        )

    @register_handler("margin_trading")
    def _fetch_margin_trading(self, ctx: FetchContext) -> int:
        return self._fetch_and_store(
            "margin_trading",
            lambda s, sd, ed: self._ds.get_margin_trading(
                s, start_date=sd, end_date=ed
            ),
            ctx.symbols,
            start_date=ctx.start_date,
            end_date=ctx.end_date,
        )

    @register_handler("limit_data")
    def _fetch_limit_data(self, ctx: FetchContext) -> int:
        try:
            calendar = self._ds.get_trading_calendar()
            if calendar is None or len(calendar) == 0:
                logger.warning("  limit_data: no trading calendar available")
                return 0
            if ctx.is_single_day:
                dates = [pd.Timestamp(ctx.end_date_str)]
            else:
                start_ts = (
                    pd.Timestamp(ctx.start_date) if ctx.start_date else pd.Timestamp.min
                )
                end_ts = pd.Timestamp(ctx.end_date_str)
                dates = [d for d in calendar if start_ts <= d <= end_ts]
            dates = sorted(dates, reverse=True)

            date_strs = []
            for dt in dates:
                date_str = dt.strftime("%Y-%m-%d")
                if not ctx.force:
                    schema = get_table_schema("limit_data")
                    if schema.partition_by and self._manager.has_partition(
                        "limit_data", date_str
                    ):
                        continue
                date_strs.append(date_str)
            if not date_strs:
                logger.info("  limit_data: all %d dates already cached", len(dates))
                return 0

            total = 0
            with ThreadPoolExecutor(max_workers=min(8, len(date_strs))) as pool:
                future_map = {}
                for date_str in date_strs:
                    future = pool.submit(self._fetch_limit_data_single, date_str)
                    future_map[future] = date_str
                for future in as_completed(future_map):
                    try:
                        total += future.result()
                    except Exception as e:
                        logger.debug(
                            "  limit_data %s failed: %s", future_map[future], e
                        )
            if total:
                logger.info(
                    "  limit_data: stored %d rows (%d dates)", total, len(date_strs)
                )
            return total
        except Exception as e:
            logger.warning("  limit_data handler failed: %s", e)
            return 0

    def _fetch_limit_data_single(self, date_str: str) -> int:
        try:
            raw = self._ds.get_limit_list(None, start_date=date_str, end_date=date_str)
            if raw is not None and not raw.empty:
                df = self._normalizer.normalize("limit_data", raw, {"date": date_str})
                self._upsert_write("limit_data", df)
                return len(df)
        except Exception as e:
            logger.debug("  limit_data %s failed: %s", date_str, e)
        n = self._compute_limit_data_single(date_str)
        if n:
            logger.debug(
                "  limit_data %s: computed from stock_daily (%d rows)", date_str, n
            )
        return n

    @staticmethod
    def _limit_ratio(symbol: str) -> float:
        """根据股票代码判断涨跌停幅度(忽略 ST 状态)。

        沪市主板 (6XXXXX.SH): 10%
        深市主板/中小板 (0XXXXX.SZ): 10%
        创业板 (300/301XXX.SZ): 20%
        科创板 (688/689XXX.SH): 20%
        北交所 (8XXXXXX.BJ / 4XXXXX.BJ / 920XXX.BJ): 30%
        """
        s = symbol.upper()
        if s.endswith(".BJ"):
            return 0.30
        if s.startswith(("300", "301")) and s.endswith(".SZ"):
            return 0.20
        if s.startswith(("688", "689")) and s.endswith(".SH"):
            return 0.20
        return 0.10

    def _is_st(self, symbol: str) -> bool:
        return str(symbol).upper() in self._get_st_set()

    def _limit_ratio_with_st(self, symbol: str) -> float:
        """ST/*ST 股 5%,否则按代码判断。"""
        if self._is_st(symbol):
            return 0.05
        return self._limit_ratio(symbol)

    def _compute_limit_data_single(self, date_str: str) -> int:
        """自算 limit_data：从 stock_daily 派生涨跌停状态。

        逻辑：基于 pre_close × (1 ± limit_ratio) 计算涨跌停价，
        再判断当日 close 是否触达。limit_type: "up" / "down"。
        若 pre_close 为空，fallback 用前一日 close。
        """
        try:
            daily_df = self._manager.read("stock_daily", where={"date": date_str})
            if daily_df is None or daily_df.empty:
                return 0
            daily_df = (
                daily_df[daily_df["adjust"] == "none"]
                if "adjust" in daily_df.columns
                else daily_df
            )
            if daily_df.empty:
                return 0
            daily_df = (
                daily_df.drop_duplicates("symbol", keep="last")
                if "symbol" in daily_df.columns
                else daily_df
            )
            daily_df = (
                daily_df.set_index("symbol")
                if "symbol" in daily_df.columns
                else daily_df
            )
            if daily_df.empty:
                return 0

            pre_close_map = self._prev_close_map(date_str)

            rows = []
            for sym, r in daily_df.iterrows():
                close = r.get("close")
                if close is None or pd.isna(close):
                    continue
                pre_close = r.get("pre_close")
                if pre_close is None or pd.isna(pre_close) or pre_close <= 0:
                    pre_close = pre_close_map.get(sym)
                if pre_close is None or pre_close <= 0:
                    continue
                ratio = self._limit_ratio_with_st(sym)
                high_limit = round(pre_close * (1 + ratio), 2)
                low_limit = round(pre_close * (1 - ratio), 2)
                if close >= high_limit - 0.005:
                    rows.append(
                        {
                            "date": pd.Timestamp(date_str),
                            "symbol": sym,
                            "limit_type": "up",
                            "limit_times": 0,
                            "first_time": None,
                            "last_time": None,
                            "open_times": 0,
                            "turnover_rate": r.get("turnover_rate"),
                            "float_mkt_cap": None,
                            "_source": "computed:stock_daily",
                        }
                    )
                elif close <= low_limit + 0.005:
                    rows.append(
                        {
                            "date": pd.Timestamp(date_str),
                            "symbol": sym,
                            "limit_type": "down",
                            "limit_times": 0,
                            "first_time": None,
                            "last_time": None,
                            "open_times": 0,
                            "turnover_rate": r.get("turnover_rate"),
                            "float_mkt_cap": None,
                            "_source": "computed:stock_daily",
                        }
                    )

            if not rows:
                return 0
            df = pd.DataFrame(rows)
            self._upsert_write("limit_data", df)
            return len(df)
        except Exception as e:
            logger.debug("  _compute_limit_data %s failed: %s", date_str, e)
            return 0

    def _prev_close_map(self, date_str: str) -> dict[str, float]:
        """返回 {symbol: close} 来自前一个交易日的 stock_daily（adjust=none）。"""
        try:
            cal_df = self._ds.get_trading_calendar()
            if cal_df is None or cal_df.empty:
                return {}
            target = pd.Timestamp(date_str)
            prior = [d for d in pd.DatetimeIndex(cal_df) if d < target]
            if not prior:
                return {}
            prev_date = max(prior).strftime("%Y-%m-%d")
            df = self._manager.read("stock_daily", where={"date": prev_date})
            if df is None or df.empty:
                return {}
            df = df[df["adjust"] == "none"] if "adjust" in df.columns else df
            if df.empty or "close" not in df.columns or "symbol" not in df.columns:
                return {}
            df = df.dropna(subset=["close", "symbol"])
            return dict(zip(df["symbol"], df["close"]))
        except Exception as e:
            logger.debug("  _prev_close_map for %s failed: %s", date_str, e)
            return {}

    def _compute_limit_up_pool_single(self, date_str: str) -> int:
        """自算 limit_up_pool：从 stock_daily 派生涨停股票池。"""
        try:
            daily_df = self._manager.read("stock_daily", where={"date": date_str})
            if daily_df is None or daily_df.empty:
                return 0
            daily_df = (
                daily_df[daily_df["adjust"] == "none"]
                if "adjust" in daily_df.columns
                else daily_df
            )
            if daily_df.empty:
                return 0
            daily_df = (
                daily_df.drop_duplicates("symbol", keep="last")
                if "symbol" in daily_df.columns
                else daily_df
            )
            daily_df = (
                daily_df.set_index("symbol")
                if "symbol" in daily_df.columns
                else daily_df
            )
            if daily_df.empty:
                return 0

            pre_close_map = self._prev_close_map(date_str)

            rows = []
            for sym, r in daily_df.iterrows():
                close = r.get("close")
                if close is None or pd.isna(close):
                    continue
                pre_close = r.get("pre_close")
                if pre_close is None or pd.isna(pre_close) or pre_close <= 0:
                    pre_close = pre_close_map.get(sym)
                if pre_close is None or pre_close <= 0:
                    continue
                ratio = self._limit_ratio_with_st(sym)
                high_limit = round(pre_close * (1 + ratio), 2)
                if close >= high_limit - 0.005:
                    rows.append(
                        {
                            "date": pd.Timestamp(date_str),
                            "symbol": sym,
                            "name": None,
                            "limit_times": 0,
                            "first_limit_time": None,
                            "last_limit_time": None,
                            "open_times": 0,
                            "limit_reason": None,
                            "turnover_rate": r.get("turnover_rate"),
                            "float_mkt_cap": None,
                            "pool_type": "limit_up",
                            "_source": "computed:stock_daily",
                        }
                    )
            if not rows:
                return 0
            df = pd.DataFrame(rows)
            self._upsert_write("limit_up_pool", df)
            return len(df)
        except Exception as e:
            logger.debug("  _compute_limit_up_pool %s failed: %s", date_str, e)
            return 0

    def _compute_limit_down_pool_single(self, date_str: str) -> int:
        """自算 limit_down_pool：从 stock_daily 派生跌停股票池。"""
        try:
            daily_df = self._manager.read("stock_daily", where={"date": date_str})
            if daily_df is None or daily_df.empty:
                return 0
            daily_df = (
                daily_df[daily_df["adjust"] == "none"]
                if "adjust" in daily_df.columns
                else daily_df
            )
            if daily_df.empty:
                return 0
            daily_df = (
                daily_df.drop_duplicates("symbol", keep="last")
                if "symbol" in daily_df.columns
                else daily_df
            )
            daily_df = (
                daily_df.set_index("symbol")
                if "symbol" in daily_df.columns
                else daily_df
            )
            if daily_df.empty:
                return 0

            pre_close_map = self._prev_close_map(date_str)

            rows = []
            for sym, r in daily_df.iterrows():
                close = r.get("close")
                if close is None or pd.isna(close):
                    continue
                pre_close = r.get("pre_close")
                if pre_close is None or pd.isna(pre_close) or pre_close <= 0:
                    pre_close = pre_close_map.get(sym)
                if pre_close is None or pre_close <= 0:
                    continue
                ratio = self._limit_ratio_with_st(sym)
                low_limit = round(pre_close * (1 - ratio), 2)
                if close <= low_limit + 0.005:
                    rows.append(
                        {
                            "date": pd.Timestamp(date_str),
                            "symbol": sym,
                            "name": None,
                            "limit_time": None,
                            "limit_reason": None,
                            "turnover_rate": r.get("turnover_rate"),
                            "_source": "computed:stock_daily",
                        }
                    )
            if not rows:
                return 0
            df = pd.DataFrame(rows)
            self._upsert_write("limit_down_pool", df)
            return len(df)
        except Exception as e:
            logger.debug("  _compute_limit_down_pool %s failed: %s", date_str, e)
            return 0

    @register_handler("limit_up_pool")
    def _fetch_limit_up_pool(self, ctx: FetchContext) -> int:
        try:
            calendar = self._ds.get_trading_calendar()
            if calendar is None or len(calendar) == 0:
                logger.warning("  limit_up_pool: no trading calendar")
                return 0
            if ctx.is_single_day:
                dates = [pd.Timestamp(ctx.end_date_str)]
            else:
                start_ts = (
                    pd.Timestamp(ctx.start_date) if ctx.start_date else pd.Timestamp.min
                )
                end_ts = pd.Timestamp(ctx.end_date_str)
                dates = [d for d in calendar if start_ts <= d <= end_ts]
            dates = sorted(dates, reverse=True)

            total = 0
            if not ctx.symbols:
                return 0
            for dt in dates:
                date_str = dt.strftime("%Y-%m-%d")
                fetched = False
                try:
                    raw = self._ds.get_limit_up_pool(date_str)
                    if raw is not None and not raw.empty:
                        df = self._normalizer.normalize("limit_up_pool", raw)
                        self._upsert_write("limit_up_pool", df)
                        total += len(df)
                        fetched = True
                except Exception as e:
                    logger.debug("  limit_up_pool %s: %s", date_str, e)
                if not fetched:
                    n = self._compute_limit_up_pool_single(date_str)
                    if n:
                        total += n
            if total:
                logger.info(
                    "  limit_up_pool: stored %d rows (%d dates)", total, len(dates)
                )
            return total
        except Exception as e:
            logger.warning("  limit_up_pool handler failed: %s", e)
            return 0

    @register_handler("limit_down_pool")
    def _fetch_limit_down_pool(self, ctx: FetchContext) -> int:
        try:
            calendar = self._ds.get_trading_calendar()
            if calendar is None or len(calendar) == 0:
                logger.warning("  limit_down_pool: no trading calendar")
                return 0
            if ctx.is_single_day:
                dates = [pd.Timestamp(ctx.end_date_str)]
            else:
                start_ts = (
                    pd.Timestamp(ctx.start_date) if ctx.start_date else pd.Timestamp.min
                )
                end_ts = pd.Timestamp(ctx.end_date_str)
                dates = [d for d in calendar if start_ts <= d <= end_ts]
            dates = sorted(dates, reverse=True)

            total = 0
            if not ctx.symbols:
                return 0
            for dt in dates:
                date_str = dt.strftime("%Y-%m-%d")
                fetched = False
                try:
                    raw = self._ds.get_limit_down_pool(date_str)
                    if raw is not None and not raw.empty:
                        df = self._normalizer.normalize("limit_down_pool", raw)
                        self._upsert_write("limit_down_pool", df)
                        total += len(df)
                        fetched = True
                except Exception as e:
                    logger.debug("  limit_down_pool %s: %s", date_str, e)
                if not fetched:
                    n = self._compute_limit_down_pool_single(date_str)
                    if n:
                        total += n
            if total:
                logger.info(
                    "  limit_down_pool: stored %d rows (%d dates)", total, len(dates)
                )
            return total
        except Exception as e:
            logger.warning("  limit_down_pool handler failed: %s", e)
            return 0

    @register_handler("call_auction")
    def _fetch_call_auction(self, ctx: FetchContext) -> int:
        try:
            calendar = self._ds.get_trading_calendar()
            if calendar is None or len(calendar) == 0:
                logger.warning("  call_auction: no trading calendar")
                return 0
            if ctx.is_single_day:
                dates = [pd.Timestamp(ctx.end_date_str)]
            else:
                start_ts = (
                    pd.Timestamp(ctx.start_date) if ctx.start_date else pd.Timestamp.min
                )
                end_ts = pd.Timestamp(ctx.end_date_str)
                dates = [d for d in calendar if start_ts <= d <= end_ts]
            dates = sorted(dates, reverse=True)

            total = 0
            if not ctx.symbols:
                return 0
            for dt in dates:
                date_str = dt.strftime("%Y-%m-%d")
                for sym in ctx.symbols:
                    try:
                        raw = self._ds.get_call_auction(sym, date_str)
                        if raw is not None and not raw.empty:
                            df = self._normalizer.normalize(
                                "call_auction", raw, {"symbol": sym, "date": date_str}
                            )
                            self._upsert_write("call_auction", df)
                            total += len(df)
                    except Exception as e:
                        logger.debug("  call_auction %s %s: %s", sym, date_str, e)
            if total:
                logger.info("  call_auction: stored %d rows", total)
            return total
        except Exception as e:
            logger.warning("  call_auction handler failed: %s", e)
            return 0

    @register_handler("etf_list")
    def _fetch_etf_list(self, ctx: FetchContext) -> int:
        try:
            raw = self._ds.get_etf_list()
            if raw is not None and not raw.empty:
                df = self._normalizer.normalize("etf_list", raw)
                self._upsert_write("etf_list", df)
                logger.info("  etf_list: stored %d etfs", len(df))
                return len(df)
        except Exception as e:
            logger.warning("  etf_list: %s", e)
        return 0

    @register_handler("lof_list")
    def _fetch_lof_list(self, ctx: FetchContext) -> int:
        try:
            raw = self._ds.get_lof_list()
            if raw is not None and not raw.empty:
                df = self._normalizer.normalize("lof_list", raw)
                self._upsert_write("lof_list", df)
                logger.info("  lof_list: stored %d lofs", len(df))
                return len(df)
        except Exception as e:
            logger.warning("  lof_list: %s", e)
        return 0

    @register_handler("fund_list")
    def _fetch_fund_list(self, ctx: FetchContext) -> int:
        """获取全量公募基金列表"""
        try:
            raw = self._ds.get_fund_list()
            if raw is not None and not raw.empty:
                df = self._normalizer.normalize("fund_list", raw)
                self._upsert_write("fund_list", df)
                logger.info("  fund_list: stored %d funds", len(df))
                return len(df)
        except Exception as e:
            logger.warning("  fund_list: %s", e)
        return 0

    @register_handler("fund_nav")
    def _fetch_fund_nav(self, ctx: FetchContext) -> int:
        """基金净值"""
        return self._fetch_and_store(
            "fund_nav",
            lambda s, sd, ed: self._ds.get_fund_nav(
                symbol=s, start_date=sd, end_date=ed
            ),
            ctx.symbols,
            context_key="fund_code",
            start_date=ctx.start_date_str,
            end_date=ctx.end_date_str,
        )

    @register_handler("etf_hist")
    def _fetch_etf_hist(self, ctx: FetchContext) -> int:
        """ETF日线行情"""
        return self._fetch_and_store(
            "etf_hist",
            lambda s, sd, ed: self._ds.get_etf_hist(
                symbol=s, start_date=sd, end_date=ed
            ),
            ctx.symbols,
            context_key="etf_code",
            start_date=ctx.start_date_str,
            end_date=ctx.end_date_str,
        )

    @register_handler("convert_bond_hist")
    def _fetch_convert_bond_hist(self, ctx: FetchContext) -> int:
        """可转债日线；不得使用股票全集作为债券代码。"""
        symbols = ctx.symbols
        try:
            bonds = self._manager.read("convert_bond_list")
            if bonds is not None and not bonds.empty:
                code_col = "symbol" if "symbol" in bonds.columns else "bond_code"
                if code_col in bonds.columns:
                    symbols = bonds[code_col].dropna().astype(str).unique().tolist()
        except Exception as e:
            logger.warning("读取 convert_bond_list 失败，沿用传入代码: %s", e)
        return self._fetch_and_store(
            "convert_bond_hist",
            lambda s, sd, ed: self._ds.get_convert_bond_hist(
                symbol=s, start_date=sd, end_date=ed
            ),
            symbols,
            context_key="symbol",
            start_date=ctx.start_date_str,
            end_date=ctx.end_date_str,
        )

    @register_handler("fund_portfolio")
    def _fetch_fund_portfolio(self, ctx: FetchContext) -> int:
        """基金持仓"""
        return self._fetch_and_store(
            "fund_portfolio",
            lambda s, sd, ed: self._ds.get_fund_portfolio(fund_code=s),
            ctx.symbols,
            context_key="fund_code",
        )

    @register_handler("convert_bond_list")
    def _fetch_convert_bond_list(self, ctx: FetchContext) -> int:
        try:
            raw = self._ds.get_convert_bond_list()
            if raw is not None and not raw.empty:
                df = self._normalizer.normalize("convert_bond_list", raw)
                self._upsert_write("convert_bond_list", df)
                logger.info("  convert_bond_list: stored %d bonds", len(df))
                return len(df)
        except Exception as e:
            logger.warning("  convert_bond_list: %s", e)
        return 0

    @register_handler("block_trade")
    def _fetch_block_trade(self, ctx: FetchContext) -> int:
        return self._fetch_and_store(
            "block_trade",
            lambda s, sd, ed: self._ds.get_block_deal(s, start_date=sd, end_date=ed),
            None,
            start_date=ctx.start_date,
            end_date=ctx.end_date,
        )

    @register_handler("block_deal_summary")
    def _fetch_block_deal_summary(self, ctx: FetchContext) -> int:
        try:
            calendar = self._ds.get_trading_calendar()
            if calendar is None or len(calendar) == 0:
                logger.warning("  block_deal_summary: no trading calendar available")
                return 0
            if ctx.is_single_day:
                dates = [pd.Timestamp(ctx.end_date_str)]
            else:
                start_ts = (
                    pd.Timestamp(ctx.start_date) if ctx.start_date else pd.Timestamp.min
                )
                end_ts = pd.Timestamp(ctx.end_date_str)
                dates = [d for d in calendar if start_ts <= d <= end_ts]

            total = 0
            for d in dates:
                date_str = d.strftime("%Y-%m-%d")
                try:
                    df = self._ds.get_block_deal_summary(date_str)
                    if df is not None and not df.empty:
                        df = self._normalizer.normalize("block_deal_summary", df)
                        if "date" in df.columns:
                            df["date"] = pd.to_datetime(df["date"]).dt.date
                            df = df[df["date"] == pd.Timestamp(date_str).date()]
                        if not df.empty:
                            rows = self._upsert_write("block_deal_summary", df)
                            total += rows or 0
                            logger.debug(
                                "  block_deal_summary [%s]: %d rows", date_str, rows
                            )
                except Exception as e:
                    logger.warning("  block_deal_summary [%s]: %s", date_str, e)
            return total
        except Exception as e:
            logger.warning("  block_deal_summary: %s", e)
            return 0

    @register_handler("dragon_tiger")
    def _fetch_dragon_tiger(self, ctx: FetchContext) -> int:
        try:
            calendar = self._ds.get_trading_calendar()
            if calendar is None or len(calendar) == 0:
                logger.warning("  dragon_tiger: no trading calendar available")
                return 0
            if ctx.is_single_day:
                dates = [pd.Timestamp(ctx.end_date_str)]
            else:
                start_ts = (
                    pd.Timestamp(ctx.start_date) if ctx.start_date else pd.Timestamp.min
                )
                end_ts = pd.Timestamp(ctx.end_date_str)
                dates = [d for d in calendar if start_ts <= d <= end_ts]
            dates = sorted(dates, reverse=True)

            date_strs = []
            for dt in dates:
                date_str = dt.strftime("%Y-%m-%d")
                if not ctx.force:
                    schema = get_table_schema("dragon_tiger")
                    if schema.partition_by and self._manager.has_partition(
                        "dragon_tiger", date_str
                    ):
                        continue
                date_strs.append(date_str)
            if not date_strs:
                return 0

            total = 0
            with ThreadPoolExecutor(max_workers=min(8, len(date_strs))) as pool:
                future_map = {}
                for date_str in date_strs:
                    future = pool.submit(self._fetch_dragon_tiger_single, date_str)
                    future_map[future] = date_str
                for future in as_completed(future_map):
                    try:
                        total += future.result()
                    except Exception as e:
                        logger.debug(
                            "  dragon_tiger %s failed: %s", future_map[future], e
                        )
            if total:
                logger.info(
                    "  dragon_tiger: stored %d rows (%d dates)", total, len(date_strs)
                )
            return total
        except Exception as e:
            logger.warning("  dragon_tiger fetch failed: %s", e)
            return 0

    def _fetch_dragon_tiger_single(self, date_str: str) -> int:
        try:
            raw = self._ds.get_dragon_tiger_list(date_str)
            if raw is not None and not raw.empty:
                df = self._normalizer.normalize("dragon_tiger", raw)
                self._upsert_write("dragon_tiger", df)
                return len(df)
        except Exception as e:
            logger.debug("  dragon_tiger %s failed: %s", date_str, e)
        return 0

    @register_handler("dragon_tiger_detail")
    def _fetch_dragon_tiger_detail(self, ctx: FetchContext) -> int:
        try:
            calendar = self._ds.get_trading_calendar()
            if calendar is None or len(calendar) == 0:
                logger.warning("  dragon_tiger_detail: no trading calendar available")
                return 0
            if ctx.is_single_day:
                dates = [pd.Timestamp(ctx.end_date_str)]
            else:
                start_ts = (
                    pd.Timestamp(ctx.start_date) if ctx.start_date else pd.Timestamp.min
                )
                end_ts = pd.Timestamp(ctx.end_date_str)
                dates = [d for d in calendar if start_ts <= d <= end_ts]
            dates = sorted(dates, reverse=True)

            date_strs = []
            for dt in dates:
                date_str = dt.strftime("%Y-%m-%d")
                if not ctx.force:
                    schema = get_table_schema("dragon_tiger_detail")
                    if schema.partition_by and self._manager.has_partition(
                        "dragon_tiger_detail", date_str
                    ):
                        continue
                date_strs.append(date_str)
            if not date_strs:
                return 0

            total = 0
            for date_str in date_strs:
                try:
                    dt_list = self._ds.get_dragon_tiger_list(date_str)
                    if dt_list is None or dt_list.empty:
                        continue
                    sym_col = next(
                        (
                            c
                            for c in ["code", "symbol", "代码", "CODE"]
                            if c in dt_list.columns
                        ),
                        None,
                    )
                    if not sym_col:
                        continue
                    syms = [str(s) for s in dt_list[sym_col].dropna().tolist()]
                    if ctx.symbols:
                        syms = [s for s in syms if s in set(ctx.symbols)]
                    if not syms:
                        continue
                    with ThreadPoolExecutor(max_workers=min(4, len(syms))) as pool:
                        future_map = {}
                        for sym in syms:
                            future = pool.submit(
                                self._fetch_dragon_tiger_detail_single,
                                sym,
                                date_str,
                                date_str,
                            )
                            future_map[future] = sym
                        for future in as_completed(future_map):
                            try:
                                total += future.result()
                            except Exception as e:
                                logger.debug(
                                    "  dragon_tiger_detail %s %s failed: %s",
                                    future_map[future],
                                    date_str,
                                    e,
                            )
                except Exception as e:
                    logger.debug(
                        "  dragon_tiger_detail %s symbol scan failed: %s", date_str, e
                    )
            if total:
                logger.info("  dragon_tiger_detail: stored %d rows", total)
            return total
        except Exception as e:
            logger.warning("  dragon_tiger_detail fetch failed: %s", e)
            return 0

    def _fetch_dragon_tiger_detail_single(
        self, symbol: str, start_date: str | None, end_date: str
    ) -> int:
        try:
            raw = self._ds.get_dragon_tiger_summary(
                symbol, start_date=start_date, end_date=end_date
            )
            if raw is not None and not raw.empty:
                df = self._normalizer.normalize(
                    "dragon_tiger_detail", raw, {"symbol": symbol}
                )
                self._upsert_write("dragon_tiger_detail", df)
                return len(df)
        except Exception as e:
            logger.debug("  dragon_tiger_detail for %s failed: %s", symbol, e)
        return 0

    @register_handler("equity_pledge")
    def _fetch_equity_pledge(self, ctx: FetchContext) -> int:
        return self._fetch_and_store(
            "equity_pledge",
            lambda s, sd, ed: self._ds.get_equity_pledge(s, start_date=sd, end_date=ed),
            ctx.symbols,
            start_date=ctx.start_date,
            end_date=ctx.end_date,
        )

    @register_handler("restricted_release")
    def _fetch_restricted_release(self, ctx: FetchContext) -> int:
        return self._fetch_and_store(
            "restricted_release",
            lambda s, sd, ed: self._ds.get_restricted_release(
                s, start_date=sd, end_date=ed
            ),
            ctx.symbols,
            start_date=ctx.start_date,
            end_date=ctx.end_date,
        )

    @register_handler("goodwill")
    def _fetch_goodwill(self, ctx: FetchContext) -> int:
        return self._fetch_and_store(
            "goodwill",
            lambda s, sd, ed: self._ds.get_goodwill_data(s, start_date=sd, end_date=ed),
            ctx.symbols,
            start_date=ctx.start_date,
            end_date=ctx.end_date,
        )

    @register_handler("repurchase")
    def _fetch_repurchase(self, ctx: FetchContext) -> int:
        return self._fetch_and_store(
            "repurchase",
            lambda s, sd, ed: self._ds.get_repurchase_data(
                s, start_date=sd, end_date=ed
            ),
            None,
            start_date=ctx.start_date,
            end_date=ctx.end_date,
        )

    @register_handler("performance_forecast")
    def _fetch_performance_forecast(self, ctx: FetchContext) -> int:
        return self._fetch_and_store(
            "performance_forecast",
            lambda s, sd, ed: self._ds.get_performance_forecast(
                s, start_date=sd, end_date=ed
            ),
            ctx.symbols,
            start_date=ctx.start_date,
            end_date=ctx.end_date,
        )

    @register_handler("performance_express")
    def _fetch_performance_express(self, ctx: FetchContext) -> int:
        return self._fetch_and_store(
            "performance_express",
            lambda s, sd, ed: self._ds.get_performance_express(
                s, start_date=sd, end_date=ed
            ),
            ctx.symbols,
            start_date=ctx.start_date,
            end_date=ctx.end_date,
        )

    @register_handler("institutional_research")
    def _fetch_institutional_research(self, ctx: FetchContext) -> int:
        try:
            return self._fetch_and_store(
                "institutional_research",
                lambda s, sd, ed: self._ds.get_institutional_research(
                    s, start_date=sd, end_date=ed
                ),
                None,
                start_date=ctx.start_date,
            end_date=ctx.end_date_str,
            )
        except Exception as e:
            logger.warning("  institutional_research handler failed: %s", e)
            return 0

    @register_handler("concept_list")
    def _fetch_concept_list(self, ctx: FetchContext) -> int:
        try:
            raw = self._ds.get_concept_list()
            if raw is not None and not raw.empty:
                raw["fetch_date"] = datetime.now().date()
                df = self._normalizer.normalize("concept_list", raw)
                self._upsert_write("concept_list", df)
                logger.info("  concept_list: stored %d concepts", len(df))
                concept_col = (
                    "concept_code" if "concept_code" in df.columns else df.columns[0]
                )
                codes = df[concept_col].dropna().tolist()
                total = 0
                for code in codes:
                    if not isinstance(code, str) or pd.isna(code):
                        continue
                    try:
                        member_raw = self._ds.get_concept_constituents(code)
                        if member_raw is not None and not member_raw.empty:
                            ctx_data = {
                                "concept_code": code,
                                "fetch_date": datetime.now().date(),
                            }
                            member_df = self._normalizer.normalize(
                                "concept_member", member_raw, ctx_data
                            )
                            self._upsert_write("concept_member", member_df)
                            total += len(member_df)
                    except Exception as e:
                        logger.debug("  concept_member %s: %s", code, e)
                logger.info(
                    "  concept_member: stored %d rows (%d concepts)", total, len(codes)
                )
                return total
        except Exception as e:
            logger.warning("  concept_list: %s", e)
        return 0

    @register_handler("concept_member")
    def _fetch_concept_member(self, ctx: FetchContext) -> int:
        existing_concepts = self._manager.read("concept_list")
        if existing_concepts is None or existing_concepts.empty:
            logger.info(
                "  concept_member: no concept_list found, fetching concept_list first"
            )
            self._fetch_concept_list(ctx)
            existing_concepts = self._manager.read("concept_list")
            if existing_concepts is None or existing_concepts.empty:
                logger.warning("  concept_member: still no concept_list data, skipping")
                return 0
        try:
            concept_col = (
                "concept_code"
                if "concept_code" in existing_concepts.columns
                else existing_concepts.columns[0]
            )
            codes = existing_concepts[concept_col].dropna().tolist()
            total = 0
            for code in codes:
                if not isinstance(code, str) or pd.isna(code):
                    continue
                try:
                    member_raw = self._ds.get_concept_constituents(code)
                    if member_raw is not None and not member_raw.empty:
                        ctx_data = {
                            "concept_code": code,
                            "fetch_date": datetime.now().date(),
                        }
                        member_df = self._normalizer.normalize(
                            "concept_member", member_raw, ctx_data
                        )
                        self._upsert_write("concept_member", member_df)
                        total += len(member_df)
                except Exception as e:
                    logger.debug("  concept_member %s: %s", code, e)
            logger.info(
                "  concept_member: stored %d rows (%d concepts)", total, len(codes)
            )
            return total
        except Exception as e:
            logger.warning("  concept_member: %s", e)
            return 0

    @register_handler("name_history")
    def _fetch_name_history(self, ctx: FetchContext) -> int:
        return self._fetch_and_store(
            "name_history", lambda s, sd, ed: self._ds.get_name_history(s), ctx.symbols
        )

    @register_handler("st_history")
    def _fetch_st_history(self, ctx: FetchContext) -> int:
        """写入 ST/*ST「当前快照」一行/股（partition date 为运行日）；非摘帽历史。"""
        try:
            raw = self._ds.get_st_stocks()
            if raw is None:
                return 0
            st_list = (
                raw
                if isinstance(raw, list)
                else (raw.tolist() if hasattr(raw, "tolist") else [])
            )
            if st_list:
                today = datetime.now().date()
                rows = []
                for s in st_list:
                    rows.append(
                        {"symbol": s, "date": today, "st_type": "ST", "is_st": True}
                    )
                df = pd.DataFrame(rows)
                df = self._normalizer.normalize("st_history", df)
                self._upsert_write("st_history", df)
                logger.info("  st_history: stored %d ST stocks", len(df))
                return len(df)
        except Exception as e:
            logger.warning("  st_history: %s", e)
        return 0

    @register_handler("top_shareholders")
    def _fetch_top_shareholders(self, ctx: FetchContext) -> int:
        return self._fetch_and_store(
            "top_shareholders",
            lambda s, sd, ed: self._ds.get_top_shareholders(
                s, start_date=sd, end_date=ed
            ),
            ctx.symbols,
        )

    @register_handler("institution_holdings")
    def _fetch_institution_holdings(self, ctx: FetchContext) -> int:
        return self._fetch_and_store(
            "institution_holdings",
            lambda s, sd, ed: self._ds.get_institution_holdings(
                s, start_date=sd, end_date=ed
            ),
            ctx.symbols,
            start_date=ctx.start_date,
            end_date=ctx.end_date,
        )

    @register_handler("ah_premium")
    def _fetch_ah_premium(self, ctx: FetchContext) -> int:
        raw = self._ds.get_ah_premium(None)
        if raw is not None and not raw.empty:
            df = self._normalizer.normalize("ah_premium", raw)
            self._upsert_write("ah_premium", df)
            return len(df)
        return 0

    @register_handler("industry_daily")
    def _fetch_industry_daily(self, ctx: FetchContext) -> int:
        try:
            industries = self._ds.get_industry_list(level=INDUSTRY_LEVEL)
        except Exception:
            logger.warning("  industry_daily: failed to get industry list")
            return 0
        total = 0
        for ind in industries:
            try:
                raw = self._ds.get_industry_daily(ind)
                if raw is not None and not raw.empty:
                    df = self._normalizer.normalize(
                        "industry_daily", raw, {"industry_name": ind}
                    )
                    if "industry_code" not in df.columns and "code" in raw.columns:
                        df["industry_code"] = raw["code"].iloc[0]
                    self._upsert_write("industry_daily", df)
                    total += len(df)
            except Exception as e:
                logger.debug("  industry_daily %s: %s", ind, e)
        logger.info(
            "  industry_daily: stored %d rows (%d industries)", total, len(industries)
        )
        return total

    @register_handler("index_valuation")
    def _fetch_index_valuation(self, ctx: FetchContext) -> int:
        if self._should_skip("index_valuation", ctx):
            return 0
        inc_start, _ = self._incremental_range("index_valuation", ctx)
        total = 0
        for idx in INDEX_VALUATION_CODES:
            df = self._ds.get_index_valuation(
                idx, start_date=inc_start, end_date=ctx.end_date_str
            )
            if df is not None and not df.empty:
                normalized = self._normalizer.normalize(
                    "index_valuation", df, {"index_code": idx}
                )
                if ctx.is_single_day:
                    target_date = pd.Timestamp(ctx.end_date.date())
                    normalized = (
                        normalized[normalized["date"] == target_date]
                        if "date" in normalized.columns
                        else normalized
                    )
                if not normalized.empty:
                    self._upsert_write("index_valuation", normalized)
                    total += len(normalized)
        return total

    @register_handler("index_weight")
    def _fetch_index_weight(self, ctx: FetchContext) -> int:
        if self._should_skip("index_weight", ctx):
            return 0
        total = 0
        for idx in INDEX_VALUATION_CODES:
            try:
                df = self._ds.get_index_weight(idx, "2000-01-01")
                if df is not None and not df.empty:
                    df["index_code"] = idx
                    normalized = self._normalizer.normalize("index_weight", df)
                    self._upsert_write("index_weight", normalized)
                    total += len(normalized)
            except Exception as e:
                logger.debug("index_weight %s: %s", idx, e)
        return total

    @register_handler("shareholder_changes")
    def _fetch_shareholder_changes(self, ctx: FetchContext) -> int:
        return self._fetch_and_store(
            "shareholder_changes",
            lambda s, sd, ed: self._ds.get_shareholder_changes(
                s, start_date=sd, end_date=ed
            ),
            ctx.symbols,
            start_date=ctx.start_date,
            end_date=ctx.end_date,
        )

    @register_handler("market_spot")
    def _fetch_market_spot(self, ctx: FetchContext) -> int:
        """Convenience snapshot of daily market data (close/volume/pe/pb/market_cap).
        Overlaps with stock_daily + stock_valuation; kept as independent fetch for
        cross-validation and API-level consistency checks.
        """
        if self._should_skip("market_spot", ctx):
            return 0
        df = self._ds.get_market_spot(ctx.end_date_str)
        if df is not None and not df.empty:
            df = df.reset_index()
            if ctx.is_single_day:
                target_date = ctx.end_date
                df = (
                    df[df["date"].dt.date == target_date.date()]
                    if "date" in df.columns
                    else df
                )
            if not df.empty:
                self._upsert_write("market_spot", df)
                return len(df)
        return 0

    # ══════════════════════════════════════════════════════════════
    # 新闻与事件表 handlers
    # ══════════════════════════════════════════════════════════════

    @register_handler("stock_news")
    def _fetch_stock_news(self, ctx: FetchContext) -> int:
        return self._fetch_and_store(
            "stock_news",
            lambda s, sd, ed: self._ds.get_stock_news(
                symbol=s, start_date=sd, end_date=ed, limit=500
            ),
            ctx.symbols,
            start_date=ctx.start_date_str,
            end_date=ctx.end_date_str,
        )

    @register_handler("news_flash")
    def _fetch_news_flash(self, ctx: FetchContext) -> int:
        if self._should_skip("news_flash", ctx):
            return 0
        try:
            df = self._ds.get_news_flash(
                start_date=ctx.start_date_str, end_date=ctx.end_date_str
            )
            if df is not None and not df.empty:
                if ctx.is_single_day and "pub_date" in df.columns:
                    df = df[df["pub_date"] == pd.Timestamp(ctx.end_date.date())]
                self._upsert_write("news_flash", df)
                return len(df)
        except Exception as e:
            logger.warning("  news_flash: %s", e)
        return 0

    @register_handler("insider_trade")
    def _fetch_insider_trade(self, ctx: FetchContext) -> int:
        if self._should_skip("insider_trade", ctx):
            return 0
        try:
            df = self._ds.get_insider_trade()
            if df is not None and not df.empty and "trade_date" in df.columns:
                df["trade_date"] = pd.to_datetime(df["trade_date"]).dt.normalize()
                if ctx.is_single_day:
                    df = df[df["trade_date"] == pd.Timestamp(ctx.end_date.date())]
                if not df.empty:
                    self._upsert_write("insider_trade", df)
                    return len(df)
        except Exception as e:
            logger.warning("  insider_trade: %s", e)
        return 0

    @register_handler("major_contract")
    def _fetch_major_contract(self, ctx: FetchContext) -> int:
        if self._should_skip("major_contract", ctx):
            return 0
        try:
            sd = ctx.start_date_str or "20180101"
            ed = ctx.end_date_str
            df = self._ds.get_major_contract(start_date=sd, end_date=ed)
            if df is not None and not df.empty:
                if ctx.is_single_day and "announce_date" in df.columns:
                    df["announce_date"] = pd.to_datetime(
                        df["announce_date"]
                    ).dt.normalize()
                    df = df[df["announce_date"] == pd.Timestamp(ctx.end_date.date())]
                if not df.empty:
                    self._upsert_write("major_contract", df)
                    return len(df)
        except Exception as e:
            logger.warning("  major_contract: %s", e)
        return 0

    @register_handler("stock_hot_rank")
    def _fetch_stock_hot_rank(self, ctx: FetchContext) -> int:
        if self._should_skip("stock_hot_rank", ctx):
            return 0
        try:
            df = self._ds.get_stock_hot_rank(date=ctx.end_date_str)
            if df is not None and not df.empty:
                if ctx.is_single_day and "date" in df.columns:
                    df["date"] = pd.to_datetime(df["date"]).dt.normalize()
                    df = df[df["date"] == pd.Timestamp(ctx.end_date.date())]
                if not df.empty:
                    self._upsert_write("stock_hot_rank", df)
                    return len(df)
        except Exception as e:
            logger.warning("  stock_hot_rank: %s", e)
        return 0

    @register_handler("analyst_report")
    def _fetch_analyst_report(self, ctx: FetchContext) -> int:
        # Batch fetch by date (tushare supports symbol=None → all reports)
        n = self._fetch_and_store(
            "analyst_report",
            lambda s, sd, ed: self._ds.get_analyst_report(
                symbol=s, start_date=sd, end_date=ed, limit=50000
            ),
            symbols=None,
            start_date=ctx.start_date,
            end_date=ctx.end_date,
        )
        if n > 0 or not ctx.symbols:
            return n
        # Fallback: per-symbol (akshare etc.)
        return self._fetch_and_store(
            "analyst_report",
            lambda s, sd, ed: self._ds.get_analyst_report(symbol=s, limit=200),
            ctx.symbols,
        )

    @register_handler("stock_announcement")
    def _fetch_stock_announcement(self, ctx: FetchContext) -> int:
        return self._fetch_and_store(
            "stock_announcement",
            lambda s, sd, ed: self._ds.get_stock_announcement(symbol=s, limit=500),
            ctx.symbols,
        )

    @register_handler("eco_calendar")
    def _fetch_eco_calendar(self, ctx: FetchContext) -> int:
        if self._should_skip("eco_calendar", ctx):
            return 0
        try:
            df = self._ds.get_eco_calendar(date=ctx.end_date_str)
            if df is not None and not df.empty:
                if ctx.is_single_day and "date" in df.columns:
                    df = df[df["date"] == pd.Timestamp(ctx.end_date.date())]
                self._upsert_write("eco_calendar", df)
                return len(df)
        except Exception as e:
            logger.warning("  eco_calendar: %s", e)
        return 0

    @register_handler("industry_news_sentiment")
    def _fetch_industry_news_sentiment(self, ctx: FetchContext) -> int:
        if self._should_skip("industry_news_sentiment", ctx):
            return 0
        try:
            from ..data.news.sector_aggregator import aggregate_industry_sentiment

            date_str = ctx.end_date_str
            for level in ("sw_l1", "sw_l2"):
                df = aggregate_industry_sentiment(date=date_str, level=level)
                if df is not None and not df.empty:
                    df["level"] = level
                    self._upsert_write("industry_news_sentiment", df)
            return 1
        except Exception as e:
            logger.warning("  industry_news_sentiment: %s", e)
        return 0

    @register_handler("concept_sentiment")
    def _fetch_concept_sentiment(self, ctx: FetchContext) -> int:
        if self._should_skip("concept_sentiment", ctx):
            return 0
        try:
            from ..data.news.concept_extractor import compute_concept_heat

            date_str = ctx.end_date_str
            df = compute_concept_heat(date=date_str)
            if df is not None and not df.empty:
                self._upsert_write("concept_sentiment", df)
                return len(df)
        except Exception as e:
            logger.warning("  concept_sentiment: %s", e)
        return 0

    @register_handler("news_sentiment_daily")
    def _fetch_news_sentiment_daily(self, ctx: FetchContext) -> int:
        if self._should_skip("news_sentiment_daily", ctx):
            return 0
        try:
            from ..data.news.news_sentiment_pipeline import get_daily_news_sentiment

            date_str = ctx.end_date_str
            df = get_daily_news_sentiment(date=date_str)
            if df is not None and not df.empty:
                self._upsert_write("news_sentiment_daily", df)
                return len(df)
        except Exception as e:
            logger.warning("  news_sentiment_daily: %s", e)
        return 0

    @register_handler("commodity_futures_daily")
    def _fetch_commodity_futures_daily(self, ctx: FetchContext) -> int:
        if self._should_skip("commodity_futures_daily", ctx):
            return 0
        return self._fetch_and_store(
            "commodity_futures_daily",
            lambda s, sd, ed: self._ds.get_commodity_futures_daily(
                symbol=s, start_date=sd, end_date=ed
            ),
            ctx.symbols,
            start_date=ctx.start_date_str,
            end_date=ctx.end_date_str,
        )

    def _auto_handler(self, table_name: str) -> TableHandler | None:
        """根据 schema 的 provider_method 自动创建 handler。

        对标准模式的表（调一个方法、normalize、写入）自动生成 handler，
        无需手动注册。
        """
        method_name = get_provider_method(table_name)
        if method_name is None:
            return None
        method = getattr(self._ds, method_name, None)
        if method is None:
            return None

        import inspect as _inspect

        sig = _inspect.signature(method)
        params = set(sig.parameters.keys())
        entity_param = (
            "symbol"
            if "symbol" in params
            else ("index_symbol" if "index_symbol" in params else None)
        )
        has_varargs = any(
            p.kind == _inspect.Parameter.VAR_POSITIONAL
            for p in sig.parameters.values()
        )

        def handler(_, ctx: FetchContext) -> int:
            if self._should_skip(table_name, ctx):
                return 0
            try:
                kwargs = {}
                if "start_date" in params:
                    kwargs["start_date"] = ctx.start_date_str
                if "end_date" in params:
                    kwargs["end_date"] = ctx.end_date_str

                if entity_param is not None or (has_varargs and not params):
                    base_kwargs = {
                        k: v for k, v in kwargs.items() if k != entity_param
                    }
                    if entity_param is not None:
                        _ep = entity_param
                        fetch_fn = lambda s, sd, ed: method(  # noqa: E731
                            **{
                                _ep: s,
                                **base_kwargs,
                                **(
                                    {"start_date": sd}
                                    if "start_date" in params
                                    else {}
                                ),
                                **(
                                    {"end_date": ed}
                                    if "end_date" in params
                                    else {}
                                ),
                            }
                        )
                    else:
                        fetch_fn = lambda s, sd, ed: method(  # noqa: E731
                            s, **{**base_kwargs, "start_date": sd, "end_date": ed}
                        )
                    inc_start, inc_end = self._incremental_range(table_name, ctx)
                    return self._fetch_and_store(
                        table_name,
                        fetch_fn,
                        ctx.symbols,
                        start_date=inc_start,
                        end_date=inc_end,
                    )

                inc_start_no_sym, inc_end_no_sym = self._incremental_range(
                    table_name, ctx
                )
                if "start_date" in params:
                    kwargs["start_date"] = inc_start_no_sym
                if "end_date" in params:
                    kwargs["end_date"] = inc_end_no_sym
                raw = method(**kwargs)
                if raw is None:
                    return 0
                if isinstance(raw, dict):
                    if not raw:
                        return 0
                    normalized = self._flatten_symbol_dict(raw, table_name)
                else:
                    normalized = self._normalizer.normalize(table_name, raw)
                if normalized.empty:
                    return 0
                self._upsert_write(table_name, normalized)
                return len(normalized)
            except Exception as e:
                logger.debug("%s auto-handler failed: %s", table_name, e)
                return 0

        return handler

    def _get_handler(self, table_name: str) -> TableHandler | None:
        """获取 handler：优先已注册的，其次自动生成。"""
        if table_name in _table_handlers:
            return _table_handlers[table_name]
        return self._auto_handler(table_name)

    def fetch(
        self,
        symbols: list[str] | None,
        start_date: str | None = None,
        end_date: str | None = None,
        tables: list[str] | None = None,
        force: bool = False,
        max_workers: int = FETCH_MAX_WORKERS,
    ) -> bool:
        """统一的数据获取入口。

        Args:
            symbols: 股票代码列表
            start_date: 开始日期 YYYY-MM-DD，None 表示只下载 end_date 当天
            end_date: 结束日期 YYYY-MM-DD，None 表示今天
            tables: 只处理指定表，None 表示所有表
            force: 强制刷新（忽略缓存）
            max_workers: 并行线程数

        Returns:
            是否成功（核心数据源均下载成功）
        """
        # 解析日期
        end_dt = pd.Timestamp(end_date).to_pydatetime() if end_date else datetime.now()
        start_dt = pd.Timestamp(start_date).to_pydatetime() if start_date else None

        if symbols is None:
            symbols = self._load_full_symbols()

        ctx = FetchContext(
            symbols=symbols,
            start_date=start_dt,
            end_date=end_dt,
            force=force,
        )
        self._active_context = ctx
        self._fetch_failures = {}

        all_tables = set(_table_handlers.keys()) | set(list_tables())
        target_tables = tables or sorted(all_tables)

        # 验证表名：检查是否有 handler（注册的或自动生成的）
        def _has_handler(name: str) -> bool:
            return self._get_handler(name) is not None

        invalid_tables = [t for t in target_tables if not _has_handler(t)]
        if invalid_tables:
            logger.warning("Unknown tables: %s (skipped)", invalid_tables)
            for t in invalid_tables:
                self._fetch_failures[t] = "no_handler"
            target_tables = [t for t in target_tables if _has_handler(t)]

        # 单天模式（每日增量）走并行，范围模式也并行
        logger.info(
            "=== Fetch mode: start=%s, end=%s, tables=%s ===",
            start_date,
            ctx.end_date_str,
            target_tables or "all",
        )

        total_tables = len(target_tables)
        completed = 0
        if total_tables == 0:
            self._active_context = None
            return not bool(invalid_tables)
        failed_core = []

        with ThreadPoolExecutor(max_workers=min(max_workers, total_tables)) as ex:
            future_to_name = {}
            for table_name in target_tables:
                handler = self._get_handler(table_name)
                if handler is None:
                    logger.warning("No handler for table %s, skipping", table_name)
                    completed += 1
                    continue
                future = ex.submit(handler, self, ctx)
                future_to_name[future] = table_name

            for future in as_completed(future_to_name):
                table_name = future_to_name[future]
                completed += 1
                try:
                    future.result(timeout=600)
                    logger.info("[%d/%d] %s done", completed, total_tables, table_name)
                except Exception as e:
                    logger.warning(
                        "[%d/%d] %s failed: %s", completed, total_tables, table_name, e
                    )
                    if table_name in CORE_TABLES:
                        failed_core.append(table_name)

        if failed_core:
            logger.error("Core data sources failed: %s", failed_core)
            self._active_context = None
            return False

        logger.info("=== All done ===")
        self._active_context = None
        return True

    # ===== 兼容性接口（为了不破坏现有代码）=====
    def backfill(
        self,
        symbols: list[str],
        years: int = BACKFILL_YEARS,
        tables: list[str] | None = None,
        force: bool = False,
    ) -> bool:
        """旧接口：全量回填（兼容）。"""
        end_date = datetime.now()
        start_date = end_date - timedelta(days=years * 365)
        return self.fetch(
            symbols=symbols,
            start_date=start_date.strftime("%Y-%m-%d"),
            end_date=end_date.strftime("%Y-%m-%d"),
            tables=tables,
            force=force,
            max_workers=BACKFILL_MAX_WORKERS,
        )

    def fetch_daily(
        self,
        date: str,
        symbols: list[str] | None = None,
        force: bool = False,
        tables: list[str] | None = None,
    ) -> bool:
        """旧接口：每日增量（兼容）。"""
        return self.fetch(
            symbols=symbols,
            start_date=date,
            end_date=date,
            tables=tables,
            force=force,
        )

    def auto_update(
        self,
        symbols: list[str] | None = None,
        force: bool = False,
        max_workers: int = FETCH_MAX_WORKERS,
        daily_only: bool = False,
        repair_gaps: bool = False,
        tables: list[str] | None = None,
    ) -> bool:
        """自动增量更新：探测缺失数据，只下载新增部分。

        策略：
        - 日频分区表 → 对比交易日历，补缺失日期
        - repair_gaps=True → 额外扫描历史缺口（earliest→latest 中间的缺失日）
        - 非分区表 (meta/quarterly) → 检查 TTL，过期则重拉
        - 事件分区表 → 检查最新分区 TTL，过期则补新增
        - daily_only=True → 跳过 Pass 2/3（event/meta 表），只补日频表
        """
        from ..core.config import ALL_SYMBOLS_FILE

        from zoneinfo import ZoneInfo

        end_dt = datetime.now(ZoneInfo("Asia/Shanghai"))
        yesterday = (end_dt - timedelta(days=1)).strftime("%Y-%m-%d")

        if symbols is None:
            symbols_file = ALL_SYMBOLS_FILE
            if symbols_file.exists():
                symbols = symbols_file.read_text().strip().splitlines()
            else:
                existing = self._manager.read("stock_info")
                if existing is not None and not existing.empty:
                    symbols = existing["symbol"].tolist()
                else:
                    symbols = DEFAULT_SYMBOLS
            logger.info("Loaded %d symbols", len(symbols))

        # 获取交易日历
        try:
            calendar_df = self._ds.get_trading_calendar()
            calendar = (
                sorted(pd.DatetimeIndex(calendar_df)) if calendar_df is not None else []
            )
        except Exception:
            logger.warning("Failed to get trading calendar, using weekdays")
            calendar = None

        if calendar:
            trading_days = {
                d.strftime("%Y-%m-%d") for d in calendar if d <= pd.Timestamp(yesterday)
            }
        else:
            trading_days = None

        all_tables = sorted(set(_table_handlers.keys()) | set(list_tables()))
        if tables is not None:
            table_filter = set(tables)
            all_tables = [t for t in all_tables if t in table_filter]
        overall_ok = True

        # ─── Pass 1: 日频分区表 → 填充缺失日期 ─────────────────
        daily_partitioned = [
            t
            for t in all_tables
            if self._get_handler(t) is not None
            and get_table_schema(t) is not None
            and get_table_schema(t).partition_by is not None
            and get_table_schema(t).frequency == "daily"
        ]

        # daily_only 模式跳过 event 表（需 per-symbol 迭代）以及有 TTL 的日频表
        if daily_only:
            daily_partitioned = [
                t for t in daily_partitioned if get_table_schema(t).ttl_hours == 0
            ]

        for table in daily_partitioned:
            schema = get_table_schema(table)
            latest = self._manager.latest_partition_value(table)
            if latest is None:
                logger.info(
                    "  %s: no data yet — auto-initializing with last 3 years "
                    "of data (override with --start-date or --backfill)",
                    table,
                )
                initial_start = (datetime.now() - timedelta(days=1095)).strftime(
                    "%Y-%m-%d"
                )
                table_symbols = symbols
                schema_t = get_table_schema(table)
                if schema_t is not None and schema_t.universe != "stocks":
                    table_symbols = get_symbols_for_universe(schema_t.universe, market_data_dir=Path(self._base_dir))
                self.fetch(
                    symbols=table_symbols,
                    start_date=initial_start,
                    end_date=yesterday,
                    tables=[table],
                    force=True,
                    max_workers=min(max_workers, 4),
                )
                continue

            if trading_days is None:
                logger.info("  %s: latest=%s, no calendar", table, latest)
                continue

            missing_dates = [
                d for d in sorted(trading_days) if d > latest and d <= yesterday
            ]
            if not missing_dates:
                logger.info("  %s: up-to-date (latest=%s)", table, latest)
                continue

            logger.info(
                "  %s: latest=%s, %d missing dates: %s .. %s",
                table,
                latest,
                len(missing_dates),
                missing_dates[0],
                missing_dates[-1],
            )
            table_symbols = symbols
            schema_t = get_table_schema(table)
            if schema_t is not None and schema_t.universe != "stocks":
                table_symbols = get_symbols_for_universe(schema_t.universe)

            for dt_str in missing_dates:
                ok = self.fetch(
                    symbols=table_symbols,
                    start_date=dt_str,
                    end_date=dt_str,
                    tables=[table],
                    force=force,
                    max_workers=min(max_workers, 4),
                )
                if not ok:
                    overall_ok = False
                    logger.warning("    %s: fetch for %s failed", table, dt_str)

        # ─── Pass 1.5: 日频分区表 → stock 完整性校验 + 补漏 ────
        stock_tables = [
            t
            for t in daily_partitioned
            if "symbol" in get_table_schema(t).schema
            and get_table_schema(t).universe == "stocks"
        ]
        if stock_tables:
            if symbols is None:
                symbols = self._load_full_symbols()
            full_set = set(symbols)
            for table in stock_tables:
                pvs = self._manager._partition.list_all_partitions(
                    table,
                    get_table_schema(table).storage_layer,
                    get_table_schema(table).partition_by,
                )
                recent_dates = sorted(pvs)[-5:]
                for d in recent_dates:
                    local = self.get_local_symbols(table, partition_value=d)
                    local_set = set(local)
                    diff = sorted(full_set - local_set)
                    if diff:
                        logger.info(
                            "  %s %s: %d/%d stocks missing, filling ...",
                            table,
                            d,
                            len(diff),
                            len(full_set),
                        )
                        self.fetch(
                            symbols=diff,
                            start_date=d,
                            end_date=d,
                            tables=[table],
                            force=False,
                            max_workers=min(max_workers, 4),
                        )

        # ─── Pass 1.8: 日频分区表 → schema drift 检测 + 修复 ────
        from ..data_download.data_writer import fix_all_schema_drift

        drift_results = fix_all_schema_drift(tables=daily_partitioned, dry_run=False, base_dir=str(self._base_dir))
        total_drift = sum(drift_results.values())
        if total_drift > 0:
            logger.info(
                "  Schema drift: fixed %d partitions across %d tables",
                total_drift,
                len(drift_results),
            )

        # ─── Pass 2: 非分区表 → 检查 TTL ──────────────────
        if daily_only:
            return overall_ok
        non_partitioned = [
            t
            for t in all_tables
            if self._get_handler(t) is not None
            and get_table_schema(t) is not None
            and get_table_schema(t).partition_by is None
            and get_table_schema(t).ttl_hours > 0
        ]
        for table in non_partitioned:
            schema = get_table_schema(table)
            mtime = self._manager.last_modified(table)
            if mtime is None:
                logger.info("  %s: no data, fetching", table)
                ok = self.fetch(
                    symbols=symbols,
                    start_date=None,
                    end_date=yesterday,
                    tables=[table],
                    force=True,
                    max_workers=min(max_workers, BACKFILL_MAX_WORKERS),
                )
                if not ok:
                    overall_ok = False
                continue

            age_hours = (datetime.now().timestamp() - mtime) / 3600
            if age_hours >= schema.ttl_hours:
                logger.info(
                    "  %s: TTL expired (%.1f / %d hours), refetching",
                    table,
                    age_hours,
                    schema.ttl_hours,
                )
                ok = self.fetch(
                    symbols=symbols,
                    start_date=None,
                    end_date=yesterday,
                    tables=[table],
                    force=True,
                    max_workers=min(max_workers, BACKFILL_MAX_WORKERS),
                )
                if not ok:
                    overall_ok = False
            else:
                logger.info(
                    "  %s: TTL valid (%.1f / %d hours)",
                    table,
                    age_hours,
                    schema.ttl_hours,
                )

        # ─── Pass 3: 事件分区表 (partitioned + TTL > 0) → 检查最新分区 ──
        event_partitioned = [
            t
            for t in all_tables
            if self._get_handler(t) is not None
            and get_table_schema(t) is not None
            and get_table_schema(t).partition_by is not None
            and get_table_schema(t).ttl_hours > 0
            and get_table_schema(t).frequency != "daily"
        ]
        for table in event_partitioned:
            schema = get_table_schema(table)
            latest = self._manager.latest_partition_value(table)
            if latest is None:
                logger.info("  %s: no data, fetching", table)
                ok = self.fetch(
                    symbols=symbols,
                    start_date=None,
                    end_date=yesterday,
                    tables=[table],
                    force=True,
                    max_workers=min(max_workers, BACKFILL_MAX_WORKERS),
                )
                if not ok:
                    overall_ok = False
                continue

            mtime = self._manager.partition_modified_time(table, latest)
            if mtime is None:
                logger.info("  %s: latest=%s, no mtime", table, latest)
                continue

            age_hours = (datetime.now().timestamp() - mtime) / 3600
            if age_hours >= schema.ttl_hours:
                logger.info(
                    "  %s: latest=%s, TTL expired (%.1f / %d hours), refetching",
                    table,
                    latest,
                    age_hours,
                    schema.ttl_hours,
                )
                ok = self.fetch(
                    symbols=symbols,
                    start_date=None,
                    end_date=yesterday,
                    tables=[table],
                    force=True,
                    max_workers=min(max_workers, BACKFILL_MAX_WORKERS),
                )
                if not ok:
                    overall_ok = False
            else:
                logger.info(
                    "  %s: latest=%s, TTL valid (%.1f / %d hours)",
                    table,
                    latest,
                    age_hours,
                    schema.ttl_hours,
                )

        # ─── Pass 1.9: 历史缺口检测 + 修复 ──────────────────
        if repair_gaps:
            for table in daily_partitioned:
                schema = get_table_schema(table)
                parts = self._manager._partition.list_all_partitions(
                    table, schema.storage_layer, schema.partition_by
                )
                earliest = parts[0] if parts else None
                latest = parts[-1] if parts else None
                if earliest is None or latest is None or trading_days is None:
                    continue
                all_expected = sorted(
                    d for d in trading_days if earliest <= d <= yesterday
                )
                existing = set(parts)
                missing = sorted(set(all_expected) - existing)
                if not missing:
                    continue
                logger.info(
                    "  %s: %d historical gaps (earliest=%s, latest=%s), repairing...",
                    table, len(missing), earliest, latest,
                )
                # Repair in small batches to avoid API rate limits
                symbols_rg = (
                    get_symbols_for_universe(schema.universe)
                    if schema.universe != "stocks"
                    else symbols
                )
                batch_size = 5
                for i in range(0, len(missing), batch_size):
                    batch = missing[i:i + batch_size]
                    self.fetch(
                        symbols=symbols_rg,
                        start_date=batch[0],
                        end_date=batch[-1],
                        tables=[table],
                        force=True,
                        max_workers=min(max_workers, 4),
                    )

        logger.info("=== Auto update done ===")
        return overall_ok

    # ===== Maintenance =====

    def clean(self, dry_run: bool = False) -> dict:
        """清理垃圾数据：part 残留文件、错位数据、过期锁文件。

        Returns:
            清理统计 {removed_files, freed_bytes, removed_dirs}
        """
        base = Path(self._manager.base_dir)
        stats = {"removed_files": 0, "freed_bytes": 0, "removed_dirs": 0}

        # ── 1. 清理 part_*.parquet 残留 ──
        for part_file in base.rglob("part_*.parquet"):
            if part_file.suffix == ".parquet" and part_file.name.startswith("part_"):
                size = part_file.stat().st_size
                stats["freed_bytes"] += size
                stats["removed_files"] += 1
                if dry_run:
                    logger.info(
                        "[dry-run] Would remove: %s (%d bytes)", part_file, size
                    )
                else:
                    part_file.unlink()
                    logger.debug("Removed stale part file: %s", part_file)

        # ── 2. 清理错位数据目录：schema 定义 storage_layer 与实际目录不符 ──
        known_layers = {"daily", "event", "quarterly", "meta", "snapshot"}
        table_layer_map = {}
        for table_name, schema_def in TABLES.list_all().items():
            table_layer_map[table_name] = schema_def.storage_layer

        for layer in known_layers:
            layer_dir = base / layer
            if not layer_dir.exists():
                continue
            for entry in layer_dir.iterdir():
                if not entry.is_dir():
                    continue
                table_name = entry.name
                expected_layer = table_layer_map.get(table_name)
                if expected_layer is not None and expected_layer != layer:
                    size = sum(f.stat().st_size for f in entry.rglob("*.parquet"))
                    stats["freed_bytes"] += size
                    stats["removed_dirs"] += 1
                    if dry_run:
                        logger.info(
                            "[dry-run] Would remove misplaced: %s (%d bytes)",
                            entry,
                            size,
                        )
                    else:
                        import shutil

                        shutil.rmtree(entry)
                        logger.info(
                            "Removed misplaced data: %s -> should be in %s/",
                            entry,
                            expected_layer,
                        )

        # ── 3. 清理过期锁文件（> 1 小时，且原进程已不存在） ──
        lock_dir = base / "_locks"
        if lock_dir.exists():
            cutoff = time.time() - 3600
            for lock_file in lock_dir.glob("*.lock"):
                if lock_file.stat().st_mtime < cutoff:
                    try:
                        pid_str = lock_file.read_text().strip()
                        pid = int(pid_str)
                        os.kill(pid, 0)
                        logger.debug(
                            "Lock %s still held by PID %d, skipping cleanup",
                            lock_file,
                            pid,
                        )
                        continue
                    except (ValueError, OSError):
                        pass
                    size = lock_file.stat().st_size
                    stats["freed_bytes"] += size
                    stats["removed_files"] += 1
                    if dry_run:
                        logger.info("[dry-run] Would remove stale lock: %s", lock_file)
                    else:
                        lock_file.unlink()
                        logger.debug("Removed stale lock: %s", lock_file)

        # ── 4. 清理根目录下的孤立 .parquet 文件（不在任何表目录下） ──
        for orphan_file in base.glob("*.parquet"):
            size = orphan_file.stat().st_size
            stats["freed_bytes"] += size
            stats["removed_files"] += 1
            if dry_run:
                logger.info(
                    "[dry-run] Would remove orphan: %s (%d bytes)", orphan_file, size
                )
            else:
                orphan_file.unlink()
                logger.info("Removed orphan file: %s", orphan_file)

        if dry_run:
            logger.info(
                "[dry-run] Would clean: %d files, %d dirs, %.1f MB",
                stats["removed_files"],
                stats["removed_dirs"],
                stats["freed_bytes"] / (1024 * 1024),
            )
        else:
            logger.info(
                "Clean complete: %d files, %d dirs, %.1f MB freed",
                stats["removed_files"],
                stats["removed_dirs"],
                stats["freed_bytes"] / (1024 * 1024),
            )
        return stats

    def migrate(self, dry_run: bool = False) -> dict:
        """迁移旧 flat 格式数据到新分区格式。

        Returns:
            {table: {old_rows, new_rows, status}}
        """
        results = {}
        base = Path(self._manager.base_dir)

        tables_to_migrate = {
            "quarterly": {
                "finance_indicators": "report_date",
                "financial_income": "report_date",
                "financial_balance": "report_date",
                "financial_cashflow": "report_date",
                "shareholder": "report_date",
                "analyst_forecast": "report_date",
            },
            "meta": {
                "stock_info": "fetch_date",
                "industry": "fetch_date",
                "trading_calendar": "fetch_date",
                "concept_list": "fetch_date",
                "concept_member": "fetch_date",
                "dividend": "ex_date",
                "name_history": "effective_date",
                "st_history": "date",
            },
        }

        for layer, table_map in tables_to_migrate.items():
            for table_name, part_col in table_map.items():
                old_path = base / layer / table_name / "data.parquet"
                if not old_path.exists():
                    continue

                if dry_run:
                    df = pd.read_parquet(old_path)
                    results[table_name] = {
                        "old_rows": len(df),
                        "new_rows": len(df),
                        "status": "ready",
                    }
                    logger.info(
                        "[dry-run] %s: %d rows -> partition by %s (%s partitions)",
                        table_name,
                        len(df),
                        part_col,
                        df[part_col].nunique()
                        if part_col in df.columns
                        else "<column missing>",
                    )
                    continue

                try:
                    df = pd.read_parquet(old_path)
                    old_rows = len(df)

                    if part_col not in df.columns or df[part_col].isna().all():
                        if part_col == "fetch_date":
                            df["fetch_date"] = pd.Timestamp(
                                os.path.getmtime(old_path), unit="s"
                            ).date()
                        else:
                            logger.warning(
                                "%s: partition column '%s' missing or all-NaN, skipping",
                                table_name,
                                part_col,
                            )
                            results[table_name] = {
                                "old_rows": old_rows,
                                "new_rows": 0,
                                "status": "skipped: partition column missing",
                            }
                            continue

                    df[part_col] = pd.to_datetime(df[part_col], errors="coerce").dt.date
                    df = df.dropna(subset=[part_col])

                    for _pv, group in df.groupby(part_col):
                        pv_str = str(_pv).split(" ")[0]
                        self._manager.upsert_write(
                            table_name, group, partition_value=pv_str
                        )

                    bak_path = old_path.with_suffix(".parquet.bak")
                    old_path.rename(bak_path)

                    results[table_name] = {
                        "old_rows": old_rows,
                        "new_rows": len(df),
                        "status": "ok",
                        "partitions": df[part_col].nunique(),
                    }
                    logger.info(
                        "%s: %d rows -> %d partitions (%s), backup: %s",
                        table_name,
                        old_rows,
                        df[part_col].nunique(),
                        part_col,
                        bak_path,
                    )
                except Exception as e:
                    results[table_name] = {
                        "old_rows": 0,
                        "new_rows": 0,
                        "status": f"error: {e}",
                    }
                    logger.error("%s migration failed: %s", table_name, e)

        ok = sum(1 for r in results.values() if r["status"] == "ok")
        err = sum(1 for r in results.values() if r["status"] != "ok")
        logger.info(
            "Migration complete: %d ok, %d skipped/error, %d total",
            ok,
            err,
            len(results),
        )
        return results

    def fetch_staged(
        self,
        stages: list[dict],
        symbols: list[str] | None = None,
    ) -> dict:
        """分阶段下载数据，每阶段可独立配置 table/symbols/workers/日期范围。

        每个 stage dict 可包含:
            tables (list[str]):        表名列表 (必需)
            symbols (list[str]|int):   股票列表，或整数表示 symbols[:N] (默认 all)
            start_date (str):          起始日期 (默认 "2020-01-01")
            end_date (str):            结束日期 (默认 today)
            workers (int):             并发线程数 (默认 2)
            force (bool):              强制刷新 (默认 True)

        Args:
            stages: 阶段配置列表
            symbols: 全量股票列表 (如果 stage 中 symbols 是整数，从此列表切片)

        Returns:
            {stage_idx: {"ok": [table, ...], "fail": [{"table": ..., "error": ...}], ...}}
        """

        today = datetime.now().strftime("%Y-%m-%d")
        results: dict[int, dict] = {}

        for si, stage in enumerate(stages):
            tables = stage["tables"]
            stage_symbols = stage.get("symbols", symbols or DEFAULT_SYMBOLS)
            if isinstance(stage_symbols, int):
                if stage_symbols == -1:
                    if symbols is None:
                        from ..core.config import ALL_SYMBOLS_FILE

                        if ALL_SYMBOLS_FILE.exists():
                            symbols = [
                                s.strip()
                                for s in ALL_SYMBOLS_FILE.read_text().splitlines()
                                if s.strip()
                            ]
                        else:
                            symbols = DEFAULT_SYMBOLS
                    stage_symbols = symbols
                else:
                    if symbols is None:
                        from ..core.config import ALL_SYMBOLS_FILE

                        if ALL_SYMBOLS_FILE.exists():
                            symbols = [
                                s.strip()
                                for s in ALL_SYMBOLS_FILE.read_text().splitlines()
                                if s.strip()
                            ]
                        else:
                            symbols = DEFAULT_SYMBOLS
                    stage_symbols = symbols[:stage_symbols]

            start_date = stage.get("start_date", "2020-01-01")
            end_date = stage.get("end_date", today)
            workers = stage.get("workers", 2)
            force = stage.get("force", True)

            logger.info("=" * 60)
            logger.info(
                "Stage %d/%d: %d tables, %d symbols, workers=%d, %s ~ %s",
                si + 1,
                len(stages),
                len(tables),
                len(stage_symbols),
                workers,
                start_date,
                end_date,
            )

            stage_result = {"ok": [], "fail": []}
            for table in tables:
                try:
                    self.fetch(
                        symbols=stage_symbols,
                        start_date=start_date,
                        end_date=end_date,
                        tables=[table],
                        force=force,
                        max_workers=workers,
                    )
                    stage_result["ok"].append(table)
                    logger.info("  [%d/%d] %s: OK", si + 1, len(stages), table)
                except Exception as e:
                    stage_result["fail"].append({"table": table, "error": str(e)})
                    logger.error(
                        "  [%d/%d] %s: FAILED — %s", si + 1, len(stages), table, e
                    )

            results[si] = stage_result

        total_ok = sum(len(r["ok"]) for r in results.values())
        total_fail = sum(len(r["fail"]) for r in results.values())
        logger.info("=" * 60)
        logger.info("Staged download complete: %d ok, %d fail", total_ok, total_fail)
        return results


# ===== DEFAULT STAGED PLAN (based on download_all_final.py) =====
def default_staged_plan(today: str) -> list[dict]:
    """生成默认分阶段下载计划，覆盖所有主要数据表。"""
    return [
        # Batch 1: Weekly/Monthly Kline
        {
            "tables": [
                "stock_weekly",
                "stock_monthly",
                "index_weekly",
                "index_monthly",
            ],
            "symbols": 500,
            "start_date": "2020-01-01",
            "workers": 2,
        },
        # Batch 2: adj_factor / index_weight
        {
            "tables": ["adj_factor"],
            "symbols": 500,
            "start_date": "2020-01-01",
            "workers": 2,
        },

        # Batch 2.5: daily_basic (基础指标：换手率/量比/流通股等 19 列)
        {
            "tables": ["daily_basic"],
            "symbols": 500,
            "start_date": "2020-01-01",
            "workers": 2,
        },
        {
            "tables": ["index_weight"],
            "symbols": 100,
            "start_date": "2026-01-01",
            "workers": 1,
        },
        # Batch 3: limit pools
        {
            "tables": ["limit_up_pool", "limit_down_pool"],
            "symbols": -1,
            "start_date": "2026-01-01",
            "workers": 1,
        },
        # Batch 4: call_auction -- disabled. EastMoney/AKShare 集合竞价接口对单标的可用，
        # 对全市场只有 7% 覆盖率，加 2 个 schema-外字段 (datetime/trade_type)，
        # 默认 daily sync 会死循环。推荐按需 (analysis-v2 data event call_auction --symbol X --date D)。
        {
            "tables": [],
            "symbols": 200,
            "start_date": "2026-04-01",
            "workers": 1,
        },
        # Batch 5: ETF/LOF/ConvertBond lists
        {
            "tables": ["etf_list", "lof_list", "convert_bond_list"],
            "symbols": -1,
            "start_date": today,
            "workers": 1,
        },
        # Batch 6: ETF/Fund/ConvertBond history (slow)
        {
            "tables": ["etf_hist", "fund_nav", "convert_bond_hist", "fund_portfolio"],
            "symbols": 300,
            "start_date": "2024-01-01",
            "workers": 1,
        },
        # Batch 7: name_history
        {
            "tables": ["name_history"],
            "symbols": 500,
            "start_date": "2024-01-01",
            "workers": 2,
        },
        # Batch 8: Corporate/Event tables
        {
            "tables": [
                "audit_opinion",
                "disclosure_date",
                "dividend_plan",
                "management_holdings",
                "revenue_composition",
                "share_structure",
            ],
            "symbols": 500,
            "start_date": "2024-01-01",
            "workers": 2,
        },
        # Batch 9: block_deal_summary
        {
            "tables": ["block_deal_summary"],
            "symbols": -1,
            "start_date": "2026-04-01",
            "workers": 1,
        },
        # Batch 10: index_spot
        {"tables": ["index_spot"], "symbols": -1, "start_date": today, "workers": 1},
        # Batch 11: top10_float_shareholders
        {
            "tables": ["top10_float_shareholders"],
            "symbols": 500,
            "start_date": "2024-01-01",
            "workers": 2,
        },
        # Batch 12: Macro tables
        {
            "tables": [
                "cpi_data",
                "ppi_data",
                "pmi_index",
                "gdp_data",
                "m2_supply",
                "foreign_trade",
                "social_financing",
                "shibor_rate",
                "gold_price",
                "crude_oil",
                "currency_exchange_rate",
                "macro_series",
            ],
            "symbols": -1,
            "start_date": "2024-01-01",
            "workers": 1,
        },
    ]


# ===== CLI =====
def main():
    parser = argparse.ArgumentParser(description="数据采集器 — Router → Parquet")
    parser.add_argument("--date", type=str, help="日期 YYYY-MM-DD（单日模式）")
    parser.add_argument("--start", type=str, help="开始日期 YYYY-MM-DD（范围模式）")
    parser.add_argument("--end", type=str, help="结束日期 YYYY-MM-DD（范围模式）")
    parser.add_argument("--backfill", action="store_true", help="全量回填模式")
    parser.add_argument("--years", type=int, default=5, help="回填年数（默认5年）")
    parser.add_argument("--table", type=str, help="只处理指定表")
    parser.add_argument("--force", action="store_true", help="强制刷新（忽略缓存）")
    parser.add_argument(
        "--symbols", type=str, nargs="*", help="股票代码列表，默认全市场"
    )
    parser.add_argument("--verbose", action="store_true", help="详细日志")
    args = parser.parse_args()

    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )

    fetcher = DataFetcher()
    symbols = args.symbols or ["000001.SZ", "000002.SZ", "600000.SH"]
    start_time = time.time()

    tables = [args.table] if args.table else None

    if args.backfill:
        # 全量回填
        logger.info(
            "=== Backfill mode: years=%d, tables=%s ===", args.years, tables or "all"
        )
        fetcher.backfill(symbols, years=args.years, tables=tables, force=args.force)
    elif args.date:
        # 单日模式
        logger.info("=== Daily fetch mode: date=%s ===", args.date)
        success = fetcher.fetch_daily(
            args.date, symbols, force=args.force, tables=tables
        )
        if not success:
            logger.error("Daily fetch failed for %s", args.date)
            sys.exit(1)
    elif args.start or args.end:
        # 范围模式
        logger.info("=== Range fetch mode: start=%s, end=%s ===", args.start, args.end)
        success = fetcher.fetch(
            symbols,
            start_date=args.start,
            end_date=args.end,
            tables=tables,
            force=args.force,
        )
        if not success:
            logger.error("Range fetch failed")
            sys.exit(1)
    else:
        parser.print_help()
        sys.exit(1)

    elapsed = time.time() - start_time
    logger.info("=== Done in %.1fs ===", elapsed)


if __name__ == "__main__":
    sys.exit(main())
