"""事件驱动数据按需实时拉取 helper.

低频使用 + 时效性高的 10 类数据，由分析师需要时实时拉取：
    - 涨停 / 跌停池（盘中实时）
    - 集合竞价（盘中实时）
    - 龙虎榜（盘后披露）
    - 基金持仓（季频披露）
    - 行业每日表现
    - 盘中快照
    - 经济日历

默认返回内存 DataFrame（不落本地缓存），
因为这类数据变化快、本地缓存价值低。
如需跨进程复用，可用 ``write_cache=True`` 写入标准 Parquet 路径。

典型用法:
    analysis-v2 data event --list
    analysis-v2 data event dragon_tiger --date 2026-07-08 --json
    from qdata.data.event_live import EventLive
    df = EventLive().limit_up_pool("2026-07-08", write_cache=True)
"""

from __future__ import annotations

import logging

from datetime import datetime, timedelta, timezone
from typing import Any

import pandas as pd

from qdata.core.config import MARKET_DATA_DIR
from qdata.data.router import AutoDataSource

# A 股交易时区 (UTC+8)
logger = logging.getLogger(__name__)

_SH_TZ = timezone(timedelta(hours=8), name="Asia/Shanghai")


# AutoDataSource 方法名映射（事件表 → 方法）
_TABLE_TO_METHOD: dict[str, str] = {
    "limit_up_pool": "get_limit_up_pool",
    "limit_down_pool": "get_limit_down_pool",
    "dragon_tiger": "get_dragon_tiger_list",
    "dragon_tiger_detail": "get_dragon_tiger_summary",
    "block_deal_summary": "get_block_deal_summary",
    "block_trade": "get_block_trade",
    "fund_portfolio": "get_fund_portfolio",
    "call_auction": "get_call_auction",
    "market_spot": "get_market_spot",
    "industry_daily": "get_industry_daily",
    "eco_calendar": "get_eco_calendar",
    "esg_rating": "get_esg_rating",
}


# 已知缺口（AutoDataSource 当前未暴露）
_UNSUPPORTED: dict[str, str] = {}


def supported_tables() -> list[str]:
    """列出 event_live 当前支持的表（不含未暴露接口的）"""
    return sorted(_TABLE_TO_METHOD)


def _write_to_cache(table: str, date: str, df: pd.DataFrame) -> None:
    """落本地 Parquet（用于 write_cache=True）。

    走 write_atomic_parquet（tmp + os.replace）而不是裸 df.to_parquet：
    裸写没有原子性，两个进程同一天写同一个 table 会互相踩踏成半成品文件。
    这里没有跨进程锁——write_cache=True 是给单次脚本/分析师临时缓存用的
    opt-in 路径，不是给因子批量计算并发场景设计的（那条路径已改为
    write_cache=False，见 factors/defense_panel_base.py）。
    """
    from qdata.core.store.parquet import PartitionManager, write_atomic_parquet  # noqa: PLC0415

    from qdata.schemas import TABLES as _TABLES  # noqa: PLC0415

    schema_def = _TABLES.get(table)
    schema_map = dict(schema_def.schema) if schema_def is not None else {"date": "date"}
    storage_layer = (schema_def.storage_layer if schema_def is not None else None) or "daily"
    pm = PartitionManager(MARKET_DATA_DIR)
    if pm.has_coarse_layout(table, storage_layer):
        bucket = pm.resolve_coarse_bucket_path(table, storage_layer, "date", date)
        bucket.parent.mkdir(parents=True, exist_ok=True)
        out_df = df.copy()
        if "date" not in out_df.columns:
            out_df["date"] = date
        out_df["date"] = pd.to_datetime(out_df["date"], errors="coerce")
        if bucket.exists():
            existing = pd.read_parquet(bucket)
            if "date" in existing.columns:
                existing["date"] = pd.to_datetime(existing["date"], errors="coerce")
                existing = existing[existing["date"].dt.strftime("%Y-%m-%d") != date[:10]]
            if not existing.empty:
                out_df = pd.concat([existing, out_df], ignore_index=True)
        write_atomic_parquet(out_df, bucket, schema=schema_map)
        return
    resolved_layer, _, _ = pm.resolve_table_location(table, storage_layer)
    target = MARKET_DATA_DIR / resolved_layer / table / f"date={date}"
    target.mkdir(parents=True, exist_ok=True)
    write_atomic_parquet(df, target / "data.parquet", schema=schema_map)


def fetch(
    table: str,
    *,
    date: str | None = None,
    write_cache: bool = False,
    source: AutoDataSource | None = None,
    **kwargs: Any,
) -> pd.DataFrame:
    """按需实时拉取事件驱动数据（顶层接口）

    Args:
        table: 表名（见 supported_tables()）
        date: 日期 YYYY-MM-DD。仅用于本地缓存路径；调用 AutoDataSource 时按需传递
        write_cache: True 时落本地 Parquet 缓存（默认纯内存）
        source: 自定义数据源（默认 AutoDataSource()，便于测试时 mock）
        **kwargs: 透传给 AutoDataSource 方法

    Returns:
        DataFrame（无数据时为空表）
    """
    method_name = _TABLE_TO_METHOD.get(table)
    if method_name is None:
        if table in _UNSUPPORTED:
            err_msg = _UNSUPPORTED[table]
            raise NotImplementedError(err_msg)
        err_msg = f"Unknown event table {table!r}. Supported: {supported_tables()}"
        raise ValueError(err_msg)

    ds = source or AutoDataSource()
    method = getattr(ds, method_name)
    if date is not None:
        df = method(date=date, **kwargs)
    else:
        df = method(**kwargs)
    if df is None:
        df = pd.DataFrame()

    if write_cache and not df.empty:
        cache_date = date or datetime.now(_SH_TZ).strftime("%Y-%m-%d")
        _write_to_cache(table, cache_date, df)
    return df


def load_event_panel(  # noqa: C901
    subdir: str,
    start_date: str | None = None,
    end_date: str | None = None,
    columns: list[str] | None = None,
) -> pd.DataFrame | None:
    """从缓存的事件 Parquet 分区加载面板数据，返回 (date, symbol, ...) DataFrame。

    这是上层（factors, evaluation）读取事件缓存的标准入口。
    替代直接 pd.read_parquet / glob / pathlib 遍历 date=* 目录的反模式。

    Args:
        subdir: 子目录名（如 block_trade, dragon_tiger, margin_trading）
        start_date: 起始日期 YYYY-MM-DD，None = 不限制
        end_date: 截止日期 YYYY-MM-DD，None = 不限制
        columns: 需要读取的额外业务列（symbol 和 date 自动添加）

    Returns:
        DataFrame 包含 date, symbol, <columns>；无可读数据时返回 None
    """
    from qdata.core.store.parquet import PartitionManager, is_valid_parquet_file  # noqa: PLC0415

    _, loc, is_flat = PartitionManager(MARKET_DATA_DIR).resolve_table_location(
        subdir, "daily"
    )
    if loc is None or not loc.exists():
        return None

    if is_flat:
        coarse_files = [loc] if is_valid_parquet_file(loc) else []
        dirs = []
    else:
        coarse_files = sorted(
            f for f in loc.glob("*.parquet") if is_valid_parquet_file(f)
        )
        dirs = sorted(d for d in loc.glob("date=*"))
    if start_date:
        dirs = [d for d in dirs if d.name.split("=")[1] >= start_date]
    if end_date:
        dirs = [d for d in dirs if d.name.split("=")[1] <= end_date]
    if not dirs and not coarse_files:
        return None

    read_cols = ["symbol"]
    if columns:
        for c in columns:
            if c not in read_cols:
                read_cols.append(c)

    pieces: list[pd.DataFrame] = []
    for fp in coarse_files:
        try:
            c_cols = read_cols if "date" in read_cols else ["date", *read_cols]
            df = pd.read_parquet(fp, columns=c_cols)
            if df.empty:
                continue
            df["date"] = pd.to_datetime(df["date"], errors="coerce")
            if start_date:
                df = df[df["date"] >= pd.Timestamp(start_date)]
            if end_date:
                df = df[df["date"] <= pd.Timestamp(end_date)]
            if not df.empty:
                pieces.append(df)
        except Exception as e:
            logger.warning("load_event_panel: failed reading coarse %s: %s", fp, e)
    for d in dirs:
        date_str = d.name.split("=")[1]
        for fn in ("data.parquet", "part_0000.parquet", "data_0.parquet"):
            fpath = d / fn
            if fpath.exists():
                try:
                    df = pd.read_parquet(fpath, columns=read_cols)
                    df["date"] = pd.to_datetime(date_str)
                    pieces.append(df)
                except FileNotFoundError:
                    continue
                except PermissionError as e:
                    logger.warning("load_event_panel: permission denied for %s: %s", fpath, e)
                    continue
                except Exception as e:
                    raise RuntimeError(f"corrupt parquet: {fpath}") from e
                break

    if not pieces:
        return None

    result = pd.concat(pieces, ignore_index=True)
    result["symbol"] = result["symbol"].str.lower().str.strip()
    return result


class EventLive:
    """事件驱动数据实时拉取器

    >>> live = EventLive()
    >>> df = live.limit_up_pool("2026-07-08")
    >>> df = live.dragon_tiger("2026-07-08", write_cache=True)
    """

    def __init__(self, source: AutoDataSource | None = None):
        self._ds = source or AutoDataSource()

    @staticmethod
    def supported() -> list[str]:
        return supported_tables()

    @staticmethod
    def _write(table: str, date: str, df: pd.DataFrame) -> None:
        _write_to_cache(table, date, df)

    # ── 单 date 直调（最常用） ─────────────────────────────────────
    def limit_up_pool(
        self, date: str, *, write_cache: bool = False, **kw: Any
    ) -> pd.DataFrame:
        """涨停池（盘中实时）"""
        return fetch(
            "limit_up_pool",
            date=date,
            write_cache=write_cache,
            source=self._ds,
            **kw,
        )

    def limit_down_pool(
        self, date: str, *, write_cache: bool = False, **kw: Any
    ) -> pd.DataFrame:
        """跌停池（盘中实时）"""
        return fetch(
            "limit_down_pool",
            date=date,
            write_cache=write_cache,
            source=self._ds,
            **kw,
        )

    def dragon_tiger(
        self, date: str, *, write_cache: bool = False, **kw: Any
    ) -> pd.DataFrame:
        """龙虎榜（盘后披露）"""
        return fetch(
            "dragon_tiger",
            date=date,
            write_cache=write_cache,
            source=self._ds,
            **kw,
        )

    def dragon_tiger_detail(
        self,
        symbol: str,
        date: str,
        *,
        write_cache: bool = False,
        **kw: Any,
    ) -> pd.DataFrame:
        """个股龙虎榜统计（symbol + 日期范围）"""
        return fetch(
            "dragon_tiger_detail",
            date=date,
            write_cache=write_cache,
            source=self._ds,
            symbol=symbol,
            **kw,
        )

    def block_deal_summary(
        self, date: str, *, write_cache: bool = False, **kw: Any
    ) -> pd.DataFrame:
        """大宗交易汇总"""
        return fetch(
            "block_deal_summary",
            date=date,
            write_cache=write_cache,
            source=self._ds,
            **kw,
        )

    def call_auction(
        self,
        symbol: str,
        date: str,
        *,
        write_cache: bool = False,
        **kw: Any,
    ) -> pd.DataFrame:
        """集合竞价（单标的）"""
        return fetch(
            "call_auction",
            date=date,
            write_cache=write_cache,
            source=self._ds,
            symbol=symbol,
            **kw,
        )

    def market_spot(
        self, date: str, *, write_cache: bool = False, **kw: Any
    ) -> pd.DataFrame:
        """盘中快照（盘中实时）"""
        return fetch(
            "market_spot",
            date=date,
            write_cache=write_cache,
            source=self._ds,
            **kw,
        )

    def industry_daily(
        self,
        industry_name: str,
        start_date: str | None = None,
        end_date: str | None = None,
        *,
        write_cache: bool = False,
    ) -> pd.DataFrame:
        """行业每日表现（按行业名 + 日期范围）"""
        kw: dict[str, Any] = {}
        if start_date is not None:
            kw["start_date"] = start_date
        if end_date is not None:
            kw["end_date"] = end_date
        return fetch(
            "industry_daily",
            date=start_date,
            write_cache=write_cache,
            source=self._ds,
            industry_name=industry_name,
            **kw,
        )

    def eco_calendar(
        self,
        date: str | None = None,
        country: str | None = None,
        *,
        write_cache: bool = False,
    ) -> pd.DataFrame:
        """经济日历（按日期 / 国家过滤）"""
        kw: dict[str, Any] = {}
        if country is not None:
            kw["country"] = country
        return fetch(
            "eco_calendar",
            date=date,
            write_cache=write_cache,
            source=self._ds,
            **kw,
        )

    # ── 异构参数表 ──────────────────────────────────────────────
    def fund_portfolio(
        self,
        fund_code: str,
        *,
        write_cache: bool = False,
        **kw: Any,
    ) -> pd.DataFrame:
        """基金持仓（季频披露，按基金代码）"""
        df = self._ds.get_fund_portfolio(fund_code=fund_code, **kw)
        if df is None:
            df = pd.DataFrame()
        if write_cache and not df.empty:
            cache_date = datetime.now(_SH_TZ).strftime("%Y-%m-%d")
            _write_to_cache("fund_portfolio", cache_date, df)
        return df
