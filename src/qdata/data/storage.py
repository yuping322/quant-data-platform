"""持久化数据读取器 — 从 Parquet 存储读取，实现 AbstractDataSource 接口

用法:
    from qdata.data.storage import StorageDataSource
    from qdata.data.abstract_data_source import DataSourceContext

    DataSourceContext.set_data_source(StorageDataSource())
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import glob
import logging
import os

import pandas as pd

from qdata.core.config import MARKET_DATA_DIR
from qdata.core.store import StoreManager

from .abstract_data_source import (
    CACHE_STUB_TO_EMPTY_METHODS,
    AbstractDataSource,
    AdjustType,
    FinancialTable,
    IndustryLevel,
    MinuteFreq,
    ReportPeriod,
)

logger = logging.getLogger(__name__)


def _norm_symbol(sym: str) -> str | None:
    """Normalize symbol to 6-digit code (remove exchange prefix).

    Handles both storage format (sz000001, sh600000, bj920002)
    and user input format (000001.SZ, 600000.SH, sz.000001).
    """
    if sym is None:
        return None
    sym = str(sym).strip()
    # Storage format: sz000001, sh600000, bj920002 -> 000001, 600000, 920002
    if sym.startswith(("sz", "sh", "bj")):
        return sym[2:].zfill(6)
    # BaoStock format: sz.000001, sh.600000 -> 000001, 600000
    if sym.startswith(("sz.", "sh.")):
        return sym.replace(".", "")
    # User input format: 000001.SZ, 600000.SH -> 000001, 600000
    if "." in sym:
        code, _ = sym.split(".", maxsplit=1)
        return code.zfill(6)
    return sym.zfill(6) if sym.isdigit() else sym


def _symbol_where(sym: str) -> list[str] | None:
    """Build symbol WHERE values matching stored formats (with/without exchange suffix)."""
    if sym is None:
        return None
    return _symbol_variants(sym)


def _add_symbol_where(where: dict, sym: str | None) -> dict:
    """Add symbol filter to where dict, skipping if sym is None."""
    if sym is None:
        return where
    sw = _symbol_where(sym)
    if sw:
        where["symbol"] = sw
    return where


def _symbol_variants(sym: str) -> list[str]:
    """Return all possible formats of a symbol for matching.

    Handles various formats:
    - Storage format: sz000001, sh600000 (lowercase prefix)
    - User input: 000001.SZ, 600000.SH (uppercase suffix)
    - Pure code: 000001, 600000

    Example: 000001.SZ -> [000001.SZ, 000001, sz000001, sh000001, SZ000001, SH600000]
    """
    if sym is None:
        return []
    norm = _norm_symbol(sym)
    variants = [sym, norm]
    if "." in sym:
        code, suffix = sym.split(".", maxsplit=1)
        suffix_upper = suffix.upper()
        suffix_lower = suffix.lower()
        variants.extend([f"sz{code}", f"sh{code}", code])
        variants.extend([f"SZ{code}", f"SH{code}", f"{code}.{suffix_upper}"])
        variants.extend([f"{code}.{suffix_lower}"])
    elif sym.isdigit() and len(sym) == 6:
        variants.extend([f"sz{sym}", f"sh{sym}", f"SZ{sym}", f"SH{sym}"])
        variants.extend([f"{sym}.SZ", f"{sym}.SH", f"{sym}.sz", f"{sym}.sh"])
    # Remove duplicates while preserving order
    seen = set()
    result = []
    for v in variants:
        if v not in seen:
            seen.add(v)
            result.append(v)
    return result


def _index_code_variants(code: str) -> list[str]:
    """Return all possible formats of an index code for matching.

    Handles various formats:
    - Storage format: 000001.SH, 000300.SZ (with uppercase suffix)
    - User input: 000001, 000300 (pure number)

    Example: 000300 -> [000300, 000300.SH, 000300.SZ]
    """
    if code is None:
        return []
    if "." in code:
        # Already has suffix: 000300.SH -> [000300.SH, 000300.SZ]
        code_upper = code.upper()
        if code_upper.endswith(".SH"):
            return [code_upper, f"{code_upper[:-3]}.SZ"]
        if code_upper.endswith(".SZ"):
            return [code_upper, f"{code_upper[:-3]}.SH"]
        return [code_upper]
    # Pure number: 000300 -> [000300, 000300.SH, 000300.SZ]
    return [code, f"{code}.SH", f"{code}.SZ"]


def _etf_code_variants(code: str) -> list[str]:
    """Return all possible formats of an ETF code for matching.

    ETF codes follow the same format as index codes.
    """
    return _index_code_variants(code)


def _set_date_index(df: pd.DataFrame, col: str = "date") -> pd.DataFrame:
    """Normalize to DatetimeIndex."""
    if df.empty or col not in df.columns:
        return df
    dedup_cols = [col]
    if "symbol" in df.columns:
        dedup_cols = ["symbol", col]
    if "adjust" in df.columns:
        dedup_cols.append("adjust")
    if "indicator" in df.columns:
        dedup_cols.append("indicator")
    if "index_code" in df.columns:
        dedup_cols.append("index_code")
    df = df.drop_duplicates(subset=dedup_cols, keep="last")
    return df.set_index(pd.to_datetime(df[col]))


class StorageDataSource(AbstractDataSource):
    def __init__(self, base_dir: str | None = None, table_registry=None):
        base_dir = base_dir or str(MARKET_DATA_DIR)
        if table_registry is None:
            from qdata.schemas import TABLES as _T

            table_registry = _T
        self._manager = StoreManager(base_dir, table_registry=table_registry)
        self._hot_update = False

    def set_hot_update(self, enabled: bool = True):
        self._hot_update = enabled
        self._manager._cache.ttl_seconds = 0 if enabled else 3600
        logger.info(
            "Hot-update mode %s (cache TTL=%d)",
            "enabled" if enabled else "disabled",
            self._manager._cache.ttl_seconds,
        )

    def _query(
        self,
        table: str,
        symbol: str | None = None,
        start: str | None = None,
        end: str | None = None,
        columns: list[str] | None = None,
        order_by: list[str] | None = None,
        limit: int | None = None,
    ) -> pd.DataFrame:
        where = {}
        if symbol:
            where["symbol"] = _symbol_where(symbol)
        if start and end:
            where["date"] = (start, end)
        elif end:
            where["date"] = (None, end)
        elif start:
            where["date"] = (start, None)
        return self._manager.read(
            table,
            where=where,
            columns=columns,
            order_by=order_by,
            limit=limit,
        )

    def _stock_daily_base_dir(self) -> str:
        return str(self._manager.base_dir / "daily" / "stock_daily")

    def get_stock_daily(
        self,
        symbol: str | list[str],
        start_date: str | None = None,
        end_date: str | None = None,
        count: int | None = None,
        adjust: AdjustType = "qfq",
    ) -> pd.DataFrame | dict[str, pd.DataFrame]:
        single = isinstance(symbol, str)
        symbols = [symbol] if single else symbol

        if not single:
            all_variants = []
            for sym in symbols:
                all_variants.extend(_symbol_variants(sym))
            all_variants = list(dict.fromkeys(all_variants))

            start = start_date or "1900-01-01"
            end = end_date or "2099-12-31"

            required_cols = [
                "symbol",
                "date",
                "open",
                "high",
                "low",
                "close",
                "volume",
                "amount",
                "adjust",
                "turnover_rate",
            ]
            where = {"symbol": all_variants, "date": (start, end)}
            df = self._manager.read("stock_daily", where=where, columns=required_cols)
            if df.empty:
                return {s: pd.DataFrame() for s in symbols}

            if "adjust" in df.columns:
                pref = adjust.lower()
                _known = {"none": 1, "hfq": 1, "qfq": 1}
                df["_adj_pr"] = (
                    df["adjust"]
                    .fillna("")
                    .str.lower()
                    .map(lambda a: 0 if a == pref else _known.get(a, 2))
                )
                df = (
                    df.sort_values("_adj_pr")
                    .drop_duplicates(subset=["symbol", "date"], keep="first")
                    .drop(columns=["_adj_pr"], errors="ignore")
                )
            if df.empty:
                return {s: pd.DataFrame() for s in symbols}

            df["date"] = pd.to_datetime(df["date"])
            df = df.sort_values(["symbol", "date"])

            if count:
                last_idx = df.groupby("symbol", sort=False).tail(count).index
                df = df.loc[last_idx].reset_index(drop=True)

            results: dict[str, pd.DataFrame] = {}
            for sym in symbols:
                sym_mask = df["symbol"].isin(_symbol_variants(sym))
                sym_df = df[sym_mask].copy()
                if sym_df.empty:
                    results[sym] = pd.DataFrame()
                else:
                    results[sym] = _set_date_index(sym_df)
            return results

        base = self._stock_daily_base_dir()
        sym_col = "symbol"

        if count and not start_date:
            import datetime

            end_dt = (
                datetime.datetime.strptime(end_date, "%Y-%m-%d")
                if end_date
                and isinstance(end_date, str)
                and end_date.lower() not in ("none", "nan", "")
                else datetime.date.today()
            )
            start_dt = end_dt - datetime.timedelta(days=int(count * 1.5) + 30)
            start_date = start_dt.strftime("%Y-%m-%d")

        end = end_date or "2099-12-31"
        start = start_date or "1900-01-01"

        def _list_date_partitions() -> list[str]:
            all_dirs = sorted(glob.glob(os.path.join(base, "date=*")))
            out = []
            prefix = "date="
            for d in all_dirs:
                dn = os.path.basename(d)
                dt = dn[len(prefix) :]
                if len(dt) == 10 and start <= dt <= end:
                    out.append(dt)
            return out

        date_parts = _list_date_partitions()
        has_coarse = bool(
            self._manager._partition.list_coarse_files("stock_daily", "daily")
        )
        if has_coarse or not date_parts:
            # Coarse or dual (coarse + Hive) layout — read via StoreManager (DuckDB merges both)
            required_cols = [
                sym_col,
                "date",
                "open",
                "high",
                "low",
                "close",
                "volume",
                "amount",
                "adjust",
                "turnover_rate",
            ]
            df = self._manager.read(
                "stock_daily",
                where={sym_col: _symbol_variants(symbol), "date": (start, end)},
                columns=required_cols,
            )
            if df.empty:
                return pd.DataFrame()
            if "adjust" in df.columns:
                pref = adjust.lower()
                _known = {"none": 1, "hfq": 1, "qfq": 1}
                df["_adj_pr"] = (
                    df["adjust"]
                    .fillna("")
                    .str.lower()
                    .map(lambda a: 0 if a == pref else _known.get(a, 2))
                )
                df = (
                    df.sort_values("_adj_pr")
                    .drop_duplicates(subset=[sym_col, "date"], keep="first")
                    .drop(columns=["_adj_pr"], errors="ignore")
                )
            df["date"] = pd.to_datetime(df["date"])
            df = df.sort_values("date")
            if count and len(df) > count:
                df = df.tail(count)
            return _set_date_index(df)

        def _read_partition_frames(part_dir: str, dt: str, sym: str):
            parq = sorted(glob.glob(os.path.join(part_dir, "*.parquet")))
            if not parq:
                return []
            data_parquet = os.path.join(part_dir, "data.parquet")
            if data_parquet in parq:
                parq.sort(key=lambda p: (os.path.basename(p) != "data.parquet", p))
            required_cols = [
                sym_col,
                "date",
                "open",
                "high",
                "low",
                "close",
                "volume",
                "amount",
                "adjust",
            ]
            _alias_map = {
                "ts_code": "symbol",
                "trade_date": "date",
                "sec_code": "symbol",
                "vol": "volume",
                "pct_chg": "change_pct",
                "prev_close": "pre_close",
                "turnover": "turnover_rate",
            }
            valid_syms = _symbol_variants(sym)
            segs = []
            for pf in parq:
                try:
                    seg = pd.read_parquet(pf, columns=required_cols)
                except (ValueError, KeyError, Exception):
                    try:
                        seg = pd.read_parquet(pf)
                    except Exception:
                        continue
                    seg.columns = seg.columns.str.lower().str.strip()
                    for _src, _tgt in _alias_map.items():
                        if _src not in seg.columns:
                            continue
                        if _tgt in seg.columns:
                            seg[_tgt] = seg[_tgt].fillna(seg[_src])
                        else:
                            seg = seg.rename(columns={_src: _tgt})
                        seg = seg.drop(columns=[_src], errors="ignore")
                # Always fill date from partition directory.
                # The parquet schema includes 'date' as a nullable Hive partition column,
                # so we must overwrite it with the actual date from the directory name.
                seg["date"] = pd.to_datetime(dt)
                if sym_col not in seg.columns:
                    continue
                m = seg[sym_col].isin(valid_syms)
                if not m.any():
                    continue
                segs.append(seg[m])
            return segs

        def _one(sym):
            frames: list[pd.DataFrame] = []
            for dt in date_parts:
                part_dir = os.path.join(base, f"date={dt}")
                frames.extend(_read_partition_frames(part_dir, dt, sym))
            if not frames:
                return pd.DataFrame()
            df = pd.concat(frames, ignore_index=True)
            # Dedup by adjust: prefer requested adjust, fall back to others.
            # Mirrors _resolve_daily_adj in session_cache.py.
            if "adjust" in df.columns:
                pref = adjust.lower()
                _known = {"none": 1, "hfq": 1, "qfq": 1}
                df["_adj_pr"] = (
                    df["adjust"]
                    .fillna("")
                    .str.lower()
                    .map(lambda a: 0 if a == pref else _known.get(a, 2))
                )
                df = (
                    df.sort_values("_adj_pr")
                    .drop_duplicates(subset=[sym_col, "date"], keep="first")
                    .drop(columns=["_adj_pr"], errors="ignore")
                )
            df["date"] = pd.to_datetime(df["date"])
            df = df.sort_values("date")
            if count and len(df) > count:
                df = df.tail(count)
            return _set_date_index(df)

        results = {s: _one(s) for s in symbols}
        return results if not single else results[symbols[0]]

    def get_stock_minute(
        self, symbol: str, date: str, freq: MinuteFreq = "5min"
    ) -> pd.DataFrame:
        import glob as _glob

        base = os.path.join(self._manager.base_dir, "daily", "stock_minute")
        date_dir = os.path.join(base, f"date={date}")
        if not os.path.isdir(date_dir):
            return pd.DataFrame()

        from pathlib import Path as _Path
        from qdata.core.store.parquet import is_valid_parquet_file

        parq = sorted(
            p for p in _glob.glob(os.path.join(date_dir, "*.parquet"))
            if is_valid_parquet_file(_Path(p))
        )
        if not parq:
            return pd.DataFrame()
        data_parquet = os.path.join(date_dir, "data.parquet")
        if data_parquet in parq:
            parq.sort(key=lambda p: (os.path.basename(p) != "data.parquet", p))

        segs = []
        for pf in parq:
            try:
                seg = pd.read_parquet(pf)
            except Exception:
                continue
            if seg.empty:
                continue
            if "date" in seg.columns:
                seg["date"] = pd.to_datetime(seg["date"])
            seg.columns = seg.columns.str.lower().str.strip()
            if "ts_code" in seg.columns:
                seg = seg.rename(columns={"ts_code": "symbol"})
            if "symbol" in seg.columns:
                seg["symbol"] = seg["symbol"].str.lower().str.strip()
                valid_syms = {symbol.lower().strip(), symbol.upper().strip()}
                seg = seg[seg["symbol"].isin(valid_syms)]
            if "freq" in seg.columns:
                seg = seg[seg["freq"] == freq]
            segs.append(seg)

        if not segs:
            return pd.DataFrame()
        result = pd.concat(segs, ignore_index=True)
        return result

    def get_call_auction(self, symbol: str, date: str) -> pd.DataFrame:
        return pd.DataFrame()

    def get_stock_news(self, symbol: str | None = None) -> pd.DataFrame:
        return pd.DataFrame()

    def get_valuation(
        self,
        symbol: str | list[str],
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame | dict[str, pd.DataFrame]:
        single = isinstance(symbol, str)
        symbols = [symbol] if single else symbol

        def _one(sym):
            where = _add_symbol_where({}, sym)
            if start_date and end_date:
                where["date"] = (start_date, end_date)
            elif end_date:
                where["date"] = (None, end_date)
            elif start_date:
                where["date"] = (start_date, None)
            df = self._manager.read(
                "stock_valuation", where=where, order_by=["date DESC"]
            )
            if df.empty:
                return df
            return (
                df.sort_values("date")
                .drop_duplicates(subset="date", keep="last")
                .set_index("date")
            )

        results = {s: _one(s) for s in symbols}
        return results if not single else results[symbols[0]]

    def get_index_valuation(
        self,
        index_symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        where = {"index_code": _index_code_variants(index_symbol)}
        if end_date:
            where["date"] = (None, end_date)
        if start_date:
            where["date"] = (start_date, end_date) if end_date else (start_date, None)
        df = self._manager.read("index_valuation", where=where, order_by=["date DESC"])
        return _set_date_index(df)

    def get_financial(
        self, symbol: str, table: FinancialTable, period: ReportPeriod = "quarterly"
    ) -> pd.DataFrame:
        tbl_name = f"financial_{table}"
        where = _add_symbol_where({}, symbol)
        if period != "ttm":
            where["report_type"] = period
        df = self._manager.read(tbl_name, where=where, order_by=["report_date DESC"])
        if df.empty and period != "ttm":
            del where["report_type"]
            df = self._manager.read(
                tbl_name, where=where, order_by=["report_date DESC"]
            )
        return _set_date_index(df, "report_date")

    def get_financial_batch(
        self,
        symbols: list[str],
        table: FinancialTable,
        period: ReportPeriod = "quarterly",
    ) -> dict[str, pd.DataFrame]:
        tbl_name = f"financial_{table}"
        all_variants = []
        for sym in symbols:
            all_variants.extend(_symbol_variants(sym))
        where = {"symbol": list(dict.fromkeys(all_variants))}
        if period != "ttm":
            where["report_type"] = period
        df = self._manager.read(tbl_name, where=where, order_by=["report_date DESC"])
        if df.empty and period != "ttm":
            del where["report_type"]
            df = self._manager.read(
                tbl_name, where=where, order_by=["report_date DESC"]
            )
        if df.empty:
            return {}
        result = {}
        for sym in symbols:
            sym_df = df[df["symbol"].isin(_symbol_variants(sym))]
            if sym_df.empty:
                continue
            sym_df = sym_df.sort_values("report_date").drop_duplicates(
                subset="report_date", keep="last"
            )
            result[sym] = sym_df.set_index(pd.to_datetime(sym_df["report_date"])).drop(
                columns=["symbol", "report_date"], errors="ignore"
            )
        return result

    def get_index_daily(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
        count: int | None = None,
    ) -> pd.DataFrame:
        import datetime as dt

        index_codes = _index_code_variants(symbol)

        if start_date is not None and not isinstance(start_date, str):
            start_date = pd.Timestamp(start_date).strftime("%Y-%m-%d")
        if end_date is not None and not isinstance(end_date, str):
            end_date = pd.Timestamp(end_date).strftime("%Y-%m-%d")

        base = str(self._manager.base_dir / "daily" / "index_daily")
        end = end_date or "2099-12-31"

        if count and not start_date:
            end_dt = (
                dt.datetime.strptime(str(end_date), "%Y-%m-%d")
                if end_date
                else dt.date.today()
            )
            start_dt = end_dt - dt.timedelta(days=int(count * 1.5) + 60)
            start = start_dt.strftime("%Y-%m-%d")
        else:
            start = start_date or "1900-01-01"

        start = str(start) if not isinstance(start, str) else start
        end = str(end) if not isinstance(end, str) else end

        all_dirs = sorted(glob.glob(os.path.join(base, "date=*")))
        date_parts = []
        prefix = "date="
        for d in all_dirs:
            dn = os.path.basename(d)
            dt_str = dn[len(prefix) :]
            if len(dt_str) == 10 and start <= dt_str <= end:
                date_parts.append(dt_str)

        from qdata.core.store.parquet import is_valid_parquet_file

        coarse_idx = sorted(
            fp for fp in Path(base).glob("*.parquet") if is_valid_parquet_file(fp)
        ) if os.path.isdir(base) else []
        if not date_parts and coarse_idx:
            frames = []
            for fp in coarse_idx:
                try:
                    seg = pd.read_parquet(fp)
                except Exception:
                    continue
                if seg.empty:
                    continue
                if "index_code" not in seg.columns or seg["index_code"].isna().all():
                    for alt in ("ts_code", "symbol"):
                        if alt in seg.columns and not seg[alt].isna().all():
                            seg["index_code"] = seg[alt]
                            break
                if "index_code" not in seg.columns or "date" not in seg.columns:
                    continue
                m = seg["index_code"].isin(index_codes)
                if not m.any():
                    continue
                seg = seg[m].copy()
                ds = pd.to_datetime(seg["date"], errors="coerce").dt.strftime("%Y-%m-%d")
                seg = seg[(ds >= start) & (ds <= end)]
                if not seg.empty:
                    frames.append(seg)
            if not frames:
                return pd.DataFrame()
            df = pd.concat(frames, ignore_index=True)
            df["date"] = pd.to_datetime(df["date"])
            df = df.sort_values("date").drop_duplicates(subset="date", keep="last")
            if count and len(df) > count:
                df = df.tail(count)
            df = df.set_index(pd.to_datetime(df["date"]))
            if "date" in df.columns:
                df = df.drop(columns=["date"])
            return df

        if not date_parts:
            return pd.DataFrame()

        for _code in index_codes:
            frames = []
            for dt_str in date_parts:
                from pathlib import Path as _Path
                from qdata.core.store.parquet import is_valid_parquet_file

                part_dir = os.path.join(base, f"date={dt_str}")
                parq = sorted(
                    p for p in glob.glob(os.path.join(part_dir, "*.parquet"))
                    if is_valid_parquet_file(_Path(p))
                )
                if not parq:
                    continue
                # 适配 tushare dump 的 ts_code 列名（schema 期望 index_code，
                # 但历史分区里实际是 ts_code 或 symbol）。先尝试读全部必需列，
                # 若文件不包含 index_code 列则降级为读 ts_code/symbol。
                want_cols = ["index_code", "ts_code", "symbol",
                             "open", "high", "low", "close", "volume", "amount"]
                try:
                    seg = pd.read_parquet(parq[0], columns=want_cols)
                except (KeyError, ValueError, Exception):
                    # 文件缺少部分 columns — 用更宽松的 read 再补
                    seg = pd.read_parquet(parq[0])
                seg["date"] = pd.Timestamp(dt_str)
                # 统一列名到 index_code
                if "index_code" not in seg.columns or seg["index_code"].isna().all():
                    for alt in ("ts_code", "symbol"):
                        if alt in seg.columns and not seg[alt].isna().all():
                            seg["index_code"] = seg[alt]
                            break
                m = seg["index_code"].isin(index_codes)
                if not m.any():
                    continue
                frames.append(seg[m])
            if not frames:
                continue
            df = pd.concat(frames, ignore_index=True)
            df["date"] = pd.to_datetime(df["date"])
            df = df.sort_values("date").drop_duplicates(subset="date", keep="last")
            if count and len(df) > count:
                df = df.tail(count)
            df = df.set_index(pd.to_datetime(df["date"]))
            if "date" in df.columns:
                df = df.drop(columns=["date"])
            return df

        return pd.DataFrame()

    def get_index_components(self, index_symbol: str, date: str) -> list[str]:
        index_codes = [index_symbol]
        if "." not in index_symbol:
            index_codes.append(f"{index_symbol}.SH")
            index_codes.append(f"{index_symbol}.SZ")

        def _read_for_date(query_date: str) -> list[str]:
            for code in index_codes:
                df = self._manager.read(
                    "index_components", where={"index_code": code, "date": query_date}
                )
                if not df.empty:
                    return df["symbol"].tolist()
            return []

        # 如果日期为空或查询结果为空，回退到最新有数据的日期
        if date:
            result = _read_for_date(date)
            if result:
                return result

        latest_date = self._manager.latest_partition_value("index_components")
        if latest_date and latest_date != date:
            logger.warning(
                "No index_components for %s on %s, falling back to %s",
                index_symbol,
                date or "(empty)",
                latest_date,
            )
            result = _read_for_date(latest_date)
            if result:
                return result

        # Fallback: try all partitions in reverse order
        # (handles case where latest partition is incomplete, e.g. only HS300)
        try:
            all_parts = self._manager._partition.list_all_partitions(
                "index_components", "snapshot", "date"
            )
            for part_date in reversed(all_parts):
                if part_date in (date, latest_date):
                    continue
                result = _read_for_date(part_date)
                if result:
                    logger.info(
                        "Found %s components in older partition %s (requested date=%s)",
                        index_symbol,
                        part_date,
                        date or "(none)",
                    )
                    return result
        except Exception as exc:
            logger.debug("Failed to search partitions for %s: %s", index_symbol, exc)

        # Fallback to canonical index_weight table (strict PIT: latest date <= requested date)
        try:
            iw_where: dict[str, Any] = {"index_code": index_codes}
            if date:
                iw_where["date"] = (None, date)
            iw = self._manager.read(
                "index_weight",
                where=iw_where,
                columns=["symbol", "date"],
            )
            if not iw.empty and "symbol" in iw.columns:
                if "date" in iw.columns and iw["date"].notna().any():
                    latest_iw_date = iw["date"].dropna().max()
                    iw = iw[iw["date"] == latest_iw_date]
                return sorted(iw["symbol"].dropna().astype(str).unique().tolist())
        except Exception as exc:
            logger.debug("Fallback index_weight lookup failed for %s: %s", index_symbol, exc)

        return []

    def get_index_weight(self, index_symbol: str, date: str) -> pd.DataFrame:
        """指数成分权重（本地 Parquet 缓存）。

        custom_storage=True 是因为签名是单点日期（index_symbol, date），不是
        start_date/end_date 区间，且要按 index_code（而非默认的 symbol 列）
        过滤——不符合 _make_storage_reader 的通用 autogen 形状，见
        docs/plans/data_layer_workplan_20260729.md 附录 B.2。
        """
        index_codes = _index_code_variants(index_symbol)
        where: dict = {"index_code": index_codes}
        if date:
            where["date"] = date
        df = self._manager.read("index_weight", where=where, order_by=["date DESC"])
        if df.empty and date:
            # Tushare index_weight is rebalanced monthly/semi-monthly; fall back to
            # latest rebalance snapshot <= date (strict PIT, never lookahead).
            pit_df = self._manager.read(
                "index_weight",
                where={"index_code": index_codes, "date": (None, date)},
                order_by=["date DESC"],
            )
            if not pit_df.empty and "date" in pit_df.columns:
                latest_dt = pd.to_datetime(pit_df["date"], errors="coerce").max()
                if pd.notna(latest_dt):
                    df = pit_df[pd.to_datetime(pit_df["date"], errors="coerce") == latest_dt]
        return df

    def get_index_spot(self, symbol: str | None = None) -> pd.DataFrame:
        """指数实时行情快照（本地 Parquet 缓存）。

        custom_storage=True 是因为 symbol 参数语义是"指数类别"（如
        "上证系列指数"），不对应 schema 里任何一列（只有精确的 index_code），
        不符合 _make_storage_reader 默认按 symbol 列做等值/变体过滤的形状。
        这里不做类别过滤，直接返回最新分区全量——语义上与"实时快照"一致
        （frequency=none, ttl_hours=1，本就是取最新状态而非区间查询）。见
        docs/plans/data_layer_workplan_20260729.md 附录 B.2。
        """
        return self._manager.read("index_spot", order_by=["date DESC"])

    def get_industry_daily(
        self,
        industry_name: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        date_filter = None
        if start_date and end_date:
            date_filter = (start_date, end_date)
        elif end_date:
            date_filter = (None, end_date)
        elif start_date:
            date_filter = (start_date, None)
        where: dict[str, Any] = {"industry_name": industry_name}
        if date_filter is not None:
            where["date"] = date_filter
        df = self._manager.read("industry_daily", where=where, order_by=["date DESC"])
        if df.empty and industry_name:
            code_where: dict[str, Any] = {"industry_code": industry_name}
            if date_filter is not None:
                code_where["date"] = date_filter
            df = self._manager.read(
                "industry_daily", where=code_where, order_by=["date DESC"]
            )
        if not df.empty:
            df = df.sort_values("date").drop_duplicates(subset="date", keep="last")
            return df.set_index(pd.to_datetime(df["date"]))
        return df

    def get_industry_list(self, level: IndustryLevel = "sw_l1") -> list[str]:
        df = self._manager.read("industry")
        col = {
            "sw_l1": "industry_l1",
            "sw_l2": "industry_l2",
            "sw_l3": "industry_l3",
        }.get(level, "industry_l1")
        return df[col].unique().tolist() if not df.empty and col in df.columns else []

    def get_industry_classification(
        self, symbols: list[str], level: IndustryLevel = "sw_l1"
    ) -> pd.DataFrame:
        df = self._manager.read("industry")
        if df.empty:
            return df
        # Collect all symbol variants
        all_variants = []
        for sym in symbols:
            all_variants.extend(_symbol_variants(sym))
        matched = df[df["symbol"].isin(all_variants)].copy()
        if matched.empty:
            return matched
        # Return all industry columns for the requested level plus metadata
        cols = ["symbol", "industry_l1", "industry_l2", "industry_l3", "source"]
        available = [c for c in cols if c in matched.columns]
        return matched[available]

    def get_bond_yield(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        where = {}
        if end_date:
            where["date"] = (None, end_date)
        if start_date:
            where["date"] = (start_date, end_date) if end_date else (start_date, None)
        df = self._manager.read("bond_yield", where=where, order_by=["date DESC"])
        return _set_date_index(df)

    def get_market_spot(self, date: str) -> pd.DataFrame:
        spot = self._manager.read(
            "market_spot",
            where={"date": date},
            columns=[
                "symbol",
                "date",
                "close",
                "change_pct",
                "volume",
                "amount",
                "market_cap",
                "circulating_market_cap",
                "pe_ratio",
                "pb_ratio",
                "turnover_rate",
            ],
        )
        if not spot.empty:
            return spot.drop_duplicates(subset="symbol", keep="last").set_index(
                "symbol"
            )

        daily = self._manager.read(
            "stock_daily",
            where={"date": date},
            columns=[
                "symbol",
                "date",
                "open",
                "close",
                "volume",
                "amount",
                "turnover_rate",
            ],
        )
        if daily.empty:
            return pd.DataFrame()

        result = daily.drop_duplicates(subset="symbol", keep="last").set_index("symbol")
        result["change_pct"] = (
            (result["close"] - result["open"])
            / result["open"].replace(0, float("nan"))
            * 100
        ).fillna(0.0)

        val = self._manager.read(
            "stock_valuation",
            where={"date": date},
            columns=["symbol", "pe_ratio", "pb_ratio", "market_cap"],
        )
        if not val.empty:
            val_idx = val.drop_duplicates(subset="symbol", keep="last").set_index(
                "symbol"
            )
            for c in val_idx.columns:
                if c not in result.columns:
                    result[c] = val_idx[c]
        return result

    def get_north_money(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        where = {}
        if end_date:
            where["date"] = (None, end_date)
        if start_date:
            where["date"] = (start_date, end_date) if end_date else (start_date, None)
        df = self._manager.read("north_money", where=where, order_by=["date DESC"])
        return _set_date_index(df)

    def get_macro_indicator(
        self,
        indicator_type: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        where = {"indicator": indicator_type}
        if end_date:
            where["date"] = (None, end_date)
        if start_date:
            where["date"] = (start_date, end_date) if end_date else (start_date, None)
        df = self._manager.read("macro_indicator", where=where, order_by=["date DESC"])
        return _set_date_index(df)

    def get_trading_calendar(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
        count: int | None = None,
    ) -> pd.DatetimeIndex:
        df = self._manager.read("trading_calendar")
        if df.empty:
            return pd.DatetimeIndex([])
        if start_date:
            df = df[df["date"] >= pd.Timestamp(start_date)]
        if end_date:
            df = df[df["date"] <= pd.Timestamp(end_date)]
        result = pd.DatetimeIndex(df["date"])
        if count is not None:
            result = result[-count:]
        return result

    def get_stock_list(self) -> list[str]:
        """全市场上市股票代码列表（标准化格式，如 000001.SZ）。"""
        df = self._manager.read("stock_info", columns=["symbol"])
        if df.empty or "symbol" not in df.columns:
            return []
        return sorted(df["symbol"].dropna().astype(str).unique().tolist())

    def get_stock_info(self, symbol: str) -> dict:
        where = _add_symbol_where({}, symbol)
        df = self._manager.read("stock_info", where=where)
        if df.empty:
            return {}
        row = df.iloc[0]
        return {
            "name": row.get("name", ""),
            "industry": "",
            "list_date": row.get("list_date", None),
            "delist_date": None,
            "special_name": None,
        }

    def get_dragon_tiger_list(self, date: str) -> pd.DataFrame:
        df = self._manager.read("dragon_tiger", where={"date": date})
        if df.empty:
            return df
        df = df.copy()
        if "symbol" in df.columns:
            df["symbol"] = df["symbol"].apply(_infer_exchange_suffix)
        return df

    def get_limit_up_pool(self, date: str, pool_type: str = "today") -> pd.DataFrame:
        try:
            df = self._manager.read("limit_up_pool", where={"date": date})
            if not df.empty:
                return df
        except Exception:
            pass
        df = self._manager.read("limit_data", where={"date": date})
        if df.empty:
            return df
        lt = df["limit_type"].fillna("").astype(str).str.strip().str.lower()
        if str(pool_type).strip().lower() in ("broken", "zb", "zhaban", "z", "炸板"):
            return df[lt.isin(["z", "zb", "broken", "炸板"])]
        return df[lt.isin(["u", "up", "涨停", ""])]

    def get_limit_down_pool(self, date: str) -> pd.DataFrame:
        try:
            df = self._manager.read("limit_down_pool", where={"date": date})
            if not df.empty:
                return df
        except Exception:
            pass
        df = self._manager.read("limit_data", where={"date": date})
        if df.empty:
            return df
        lt = df["limit_type"].fillna("").astype(str).str.strip().str.lower()
        return df[lt.isin(["d", "down", "跌停", ""])]

    def get_analyst_report(
        self, symbol=None, end_date=None, start_date=None, **kwargs
    ) -> pd.DataFrame:
        """
        Load analyst report data with rating string fix.
        Fills empty ratings with '中性' for signal code compatibility.
        """
        where = {}
        if symbol is not None:
            _add_symbol_where(where, symbol)
        if end_date:
            where["pub_date"] = (None, end_date)
        if start_date:
            where["pub_date"] = (
                (start_date, end_date) if end_date else (start_date, None)
            )
        try:
            df = self._manager.read(
                "analyst_report", where=where, order_by=["pub_date DESC"]
            )
        except Exception:
            return pd.DataFrame()
        if df.empty:
            return df
        if "rating" in df.columns:
            df["rating"] = df["rating"].fillna("").astype(str)
            df["rating"] = df["rating"].apply(lambda x: x if x else "中性")
        if "symbol" in df.columns:
            df["symbol"] = df["symbol"].apply(_infer_exchange_suffix)
        if "pub_date" in df.columns:
            return _set_date_index(df, "pub_date")
        return df

    def get_insider_trade(
        self, symbol=None, date=None, end_date=None, start_date=None, **kwargs
    ) -> pd.DataFrame:
        """
        Load insider trade data with change_type mapping and symbol suffix fix.
        """
        where = {}
        if symbol is not None:
            _add_symbol_where(where, symbol)
        dt_col = "trade_date"
        if end_date:
            where[dt_col] = (None, end_date)
        if start_date:
            where[dt_col] = (start_date, end_date) if end_date else (start_date, None)
        if date:
            where[dt_col] = (date, date)
        try:
            df = self._manager.read(
                "insider_trade", where=where, order_by=[f"{dt_col} DESC"]
            )
        except Exception:
            return pd.DataFrame()
        if df.empty:
            return df
        if "change_type" in df.columns:
            df["change_type"] = df["change_type"].apply(
                lambda x: "increase"
                if isinstance(x, str) and "增" in x
                else (
                    "decrease"
                    if isinstance(x, str) and "减" in x
                    else str(x)
                    if pd.notna(x)
                    else ""
                )
            )
        if "symbol" in df.columns:
            df["symbol"] = df["symbol"].apply(_infer_exchange_suffix)
        if dt_col in df.columns:
            return _set_date_index(df, dt_col)
        return df

    def get_equity_pledge(self, symbol=None, end_date=None, **kwargs) -> pd.DataFrame:
        """
        Load equity pledge data, using pandas-parquet fallback for corrupted files.
        """
        where = {}
        if symbol is not None:
            _add_symbol_where(where, symbol)
        if end_date:
            where["announce_date"] = (None, end_date)
        df = _pd_read(
            "equity_pledge",
            "announce_date",
            where,
            base_dir=self._manager.base_dir,
        )
        if df.empty:
            return df
        if "symbol" in df.columns:
            df["symbol"] = df["symbol"].apply(_infer_exchange_suffix)
        if "announce_date" in df.columns:
            return _set_date_index(df, "announce_date")
        return df

    def get_restricted_release(
        self, symbol=None, end_date=None, start_date=None, **kwargs
    ) -> pd.DataFrame:
        """Load restricted release data with symbol suffix fix."""
        where = {}
        if symbol is not None:
            _add_symbol_where(where, symbol)
        dt_col = "release_date"
        if end_date:
            where[dt_col] = (None, end_date)
        if start_date:
            where[dt_col] = (start_date, end_date) if end_date else (start_date, None)
        try:
            df = self._manager.read(
                "restricted_release", where=where, order_by=[f"{dt_col} DESC"]
            )
        except Exception:
            return pd.DataFrame()
        if df.empty:
            return df
        if "symbol" in df.columns:
            df["symbol"] = df["symbol"].apply(_infer_exchange_suffix)
        if dt_col in df.columns:
            return _set_date_index(df, dt_col)
        return df

    def get_repurchase_data(self, symbol=None, end_date=None, **kwargs) -> pd.DataFrame:
        """Load repurchase data with symbol suffix fix."""
        where = {}
        if symbol is not None:
            _add_symbol_where(where, symbol)
        dt_col = "announce_date"
        if end_date:
            where[dt_col] = (None, end_date)
        try:
            df = self._manager.read(
                "repurchase", where=where, order_by=[f"{dt_col} DESC"]
            )
        except Exception:
            return pd.DataFrame()
        if df.empty:
            return df
        if "symbol" in df.columns:
            df["symbol"] = df["symbol"].apply(_infer_exchange_suffix)
        if dt_col in df.columns:
            return _set_date_index(df, dt_col)
        return df

    def get_institutional_research(
        self, symbol=None, end_date=None, start_date=None, **kwargs
    ) -> pd.DataFrame:
        """Load institutional research data with symbol suffix fix."""
        where = {}
        if symbol is not None:
            _add_symbol_where(where, symbol)
        dt_col = "survey_date"
        if end_date:
            where[dt_col] = (None, end_date)
        if start_date:
            where[dt_col] = (start_date, end_date) if end_date else (start_date, None)
        try:
            df = self._manager.read(
                "institutional_research", where=where, order_by=[f"{dt_col} DESC"]
            )
        except Exception:
            return pd.DataFrame()
        if df.empty:
            return df
        if "symbol" in df.columns:
            df["symbol"] = df["symbol"].apply(_infer_exchange_suffix)
        if dt_col in df.columns:
            return _set_date_index(df, dt_col)
        return df

    def get_news_sentiment_daily(
        self, symbol=None, end_date=None, start_date=None, **kwargs
    ) -> pd.DataFrame:
        """Load news sentiment daily data with symbol suffix fix."""
        where = {}
        if symbol is not None:
            _add_symbol_where(where, symbol)
        dt_col = "date"
        if end_date:
            where[dt_col] = (None, end_date)
        if start_date:
            where[dt_col] = (start_date, end_date) if end_date else (start_date, None)
        try:
            df = self._manager.read(
                "news_sentiment_daily", where=where, order_by=[f"{dt_col} DESC"]
            )
        except Exception:
            return pd.DataFrame()
        if df.empty:
            return df
        if "symbol" in df.columns:
            df["symbol"] = df["symbol"].apply(_infer_exchange_suffix)
        if dt_col in df.columns:
            return _set_date_index(df, dt_col)
        return df

    def get_news_raw(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
        source_id: str | None = None,
    ) -> pd.DataFrame:
        """读取原始新闻事件流（news_raw，见 data/news/raw_collector.py）"""
        where: dict = {}
        if end_date:
            where["date"] = (None, end_date)
        if start_date:
            where["date"] = (start_date, end_date) if end_date else (start_date, None)
        if source_id:
            where["source_id"] = source_id
        try:
            df = self._manager.read("news_raw", where=where, order_by=["first_seen_at DESC"])
        except Exception:
            return pd.DataFrame()
        return df

    def get_industry_news_sentiment(
        self,
        industry: str | None = None,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """读取行业级新闻情感聚合表（由 daily_collect.py 写入）。"""
        where: dict = {}
        if industry:
            where["industry"] = industry
        dt_col = "date"
        if end_date:
            where[dt_col] = (None, end_date)
        if start_date:
            where[dt_col] = (start_date, end_date) if end_date else (start_date, None)
        try:
            df = self._manager.read(
                "industry_news_sentiment", where=where, order_by=[f"{dt_col} DESC"]
            )
        except Exception:
            return pd.DataFrame()
        if not df.empty and "date" in df.columns:
            return _set_date_index(df, dt_col)
        return df

    def get_concept_sentiment(
        self,
        concept: str | None = None,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """读取概念级新闻情感聚合表。"""
        where: dict = {}
        if concept:
            where["concept"] = concept
        dt_col = "date"
        if end_date:
            where[dt_col] = (None, end_date)
        if start_date:
            where[dt_col] = (start_date, end_date) if end_date else (start_date, None)
        try:
            df = self._manager.read(
                "concept_sentiment", where=where, order_by=[f"{dt_col} DESC"]
            )
        except Exception:
            return pd.DataFrame()
        if not df.empty and "date" in df.columns:
            return _set_date_index(df, dt_col)
        return df

    def get_limit_stats(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        where: dict = {}
        if end_date:
            where["date"] = (None, end_date)
        if start_date:
            where["date"] = (start_date, end_date) if end_date else (start_date, None)
        df = self._manager.read("limit_data", where=where)
        if df.empty:
            return df
        return (
            df.groupby(["date", "limit_type"])
            .size()
            .unstack(fill_value=0)
            .reset_index()
        )

    def get_block_deal_summary(self, date: str) -> pd.DataFrame:
        return self._manager.read("block_trade", where={"date": date})

    def get_block_deal(
        self, symbol=None, start_date=None, end_date=None, **kwargs
    ) -> pd.DataFrame:
        """Load block trade data with symbol suffix fix."""
        where = {}
        if symbol is not None:
            _add_symbol_where(where, symbol)
        dt_col = "date"
        if end_date:
            where[dt_col] = (None, end_date)
        if start_date:
            where[dt_col] = (start_date, end_date) if end_date else (start_date, None)
        try:
            df = self._manager.read(
                "block_trade", where=where, order_by=[f"{dt_col} DESC"]
            )
        except Exception:
            return pd.DataFrame()
        if df.empty:
            return df
        df = df.copy()
        if "symbol" in df.columns:
            df["symbol"] = df["symbol"].apply(_infer_exchange_suffix)
        return df

    def get_margin_trading(
        self, symbol=None, start_date=None, end_date=None, **kwargs
    ) -> pd.DataFrame:
        """Load margin trading data with date index fix."""
        where = {}
        if symbol is not None:
            _add_symbol_where(where, symbol)
        dt_col = "date"
        if end_date:
            where[dt_col] = (None, end_date)
        if start_date:
            where[dt_col] = (start_date, end_date) if end_date else (start_date, None)
        try:
            return _set_date_index(
                self._manager.read(
                    "margin_trading", where=where, order_by=[f"{dt_col} DESC"]
                ),
                dt_col,
            )
        except Exception:
            return pd.DataFrame()

    def get_concept_list(self) -> pd.DataFrame:
        return self._manager.read("concept_list")

    def get_concept_constituents(self, concept_code: str) -> pd.DataFrame:
        return self._manager.read(
            "concept_member", where={"concept_code": concept_code}
        )

    def get_stock_industry(self, symbol: str) -> dict:
        where = _add_symbol_where({}, symbol)
        df = self._manager.read("industry", where=where)
        if df.empty:
            return {}
        row = df.iloc[0]
        return {
            "industry": row.get("industry_l1", ""),
            "industry_l2": row.get("industry_l2", ""),
            "industry_l3": row.get("industry_l3", ""),
        }

    def get_top_shareholders(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        where = _add_symbol_where({}, symbol)
        if end_date:
            where["report_date"] = (None, end_date)
        if start_date:
            where["report_date"] = (
                (start_date, end_date) if end_date else (start_date, None)
            )
        df = self._manager.read(
            "top_shareholders", where=where, order_by=["report_date DESC"]
        )
        if not df.empty:
            df = df.drop_duplicates(
                subset=["symbol", "report_date", "rank"], keep="last"
            )
        return df

    def get_top10_float_shareholders(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        where = _add_symbol_where({}, symbol)
        if end_date:
            where["report_date"] = (None, end_date)
        if start_date:
            where["report_date"] = (
                (start_date, end_date) if end_date else (start_date, None)
            )
        df = self._manager.read(
            "top_shareholders", where=where, order_by=["report_date DESC"]
        )
        if not df.empty:
            df = df[df["rank"] <= 10]
        return df

    def get_st_stocks(self) -> list[str]:
        df = self._manager.read("st_history")
        if df.empty:
            return []
        return df[df["is_st"]]["symbol"].unique().tolist()

    def get_etf_list(self) -> pd.DataFrame:
        return self._manager.read("etf_list")

    def get_fund_list(self) -> pd.DataFrame:
        return self._manager.read("fund_list")

    def get_block_trade(self, date: str) -> pd.DataFrame:
        return self._manager.read("block_trade", where={"date": date})

    def get_index_daily_basic(
        self,
        index_symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        where: dict[str, Any] = {"index_code": index_symbol}
        if start_date and end_date:
            where["date"] = (start_date, end_date)
        elif start_date:
            where["date"] = (">=", start_date)
        elif end_date:
            where["date"] = ("<=", end_date)
        return self._manager.read("index_daily_basic", where=where)

    def get_etf_hist(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
        count: int | None = None,
    ) -> pd.DataFrame:
        import datetime as dt

        etf_codes = _etf_code_variants(symbol)

        if start_date is not None and not isinstance(start_date, str):
            start_date = pd.Timestamp(start_date).strftime("%Y-%m-%d")
        if end_date is not None and not isinstance(end_date, str):
            end_date = pd.Timestamp(end_date).strftime("%Y-%m-%d")

        base = str(self._manager.base_dir / "daily" / "etf_hist")
        end = end_date or "2099-12-31"

        if count and not start_date:
            end_dt = (
                dt.datetime.strptime(str(end_date), "%Y-%m-%d")
                if end_date
                else dt.date.today()
            )
            start_dt = end_dt - dt.timedelta(days=int(count * 1.5) + 60)
            start = start_dt.strftime("%Y-%m-%d")
        else:
            start = start_date or "1900-01-01"

        start = str(start) if not isinstance(start, str) else start
        end = str(end) if not isinstance(end, str) else end

        all_dirs = sorted(glob.glob(os.path.join(base, "date=*")))
        date_parts = []
        prefix = "date="
        for d in all_dirs:
            dn = os.path.basename(d)
            dt_str = dn[len(prefix) :]
            if len(dt_str) == 10 and start <= dt_str <= end:
                date_parts.append(dt_str)

        from qdata.core.store.parquet import is_valid_parquet_file

        coarse_etf = sorted(
            fp for fp in Path(base).glob("*.parquet") if is_valid_parquet_file(fp)
        ) if os.path.isdir(base) else []
        if not date_parts and coarse_etf:
            keep_cols = [
                "etf_code", "open", "high", "low", "close", "volume", "amount", "date",
            ]
            frames = []
            for fp in coarse_etf:
                try:
                    seg = pd.read_parquet(fp)
                except Exception:
                    continue
                if seg.empty or "etf_code" not in seg.columns or "date" not in seg.columns:
                    continue
                m = seg["etf_code"].isin(etf_codes)
                if not m.any():
                    continue
                seg = seg.loc[m, [c for c in keep_cols if c in seg.columns]].copy()
                ds = pd.to_datetime(seg["date"], errors="coerce").dt.strftime("%Y-%m-%d")
                seg = seg[(ds >= start) & (ds <= end)]
                if not seg.empty:
                    frames.append(seg)
            if not frames:
                return pd.DataFrame()
            df = pd.concat(frames, ignore_index=True)
            df["date"] = pd.to_datetime(df["date"])
            df = df.sort_values("date").drop_duplicates(subset="date", keep="last")
            if count and len(df) > count:
                df = df.tail(count)
            df = df.set_index(pd.to_datetime(df["date"]))
            if "date" in df.columns:
                df = df.drop(columns=["date"])
            return df

        if not date_parts:
            return pd.DataFrame()

        keep_cols = [
            "etf_code",
            "open",
            "high",
            "low",
            "close",
            "volume",
            "amount",
        ]
        for _code in etf_codes:
            frames = []
            for dt_str in date_parts:
                from pathlib import Path as _Path
                from qdata.core.store.parquet import is_valid_parquet_file

                part_dir = os.path.join(base, f"date={dt_str}")
                parq = sorted(
                    p for p in glob.glob(os.path.join(part_dir, "*.parquet"))
                    if is_valid_parquet_file(_Path(p))
                )
                if not parq:
                    continue
                # 不传 columns=[...]: parquet 文件本身不发包含 date 列
                # (parquet.py:373-378 在写入时 drop 分区键列)。这里读出后
                # 从路径注入 date，避免 "No match for FieldRef.Name(date)" 错误。
                seg = pd.read_parquet(parq[0])
                keep = [c for c in keep_cols if c in seg.columns]
                seg = seg[keep].copy()
                seg["date"] = dt_str
                m = seg["etf_code"].isin(etf_codes)
                if not m.any():
                    continue
                frames.append(seg[m])
            if not frames:
                continue
            df = pd.concat(frames, ignore_index=True)
            df["date"] = pd.to_datetime(df["date"])
            df = df.sort_values("date").drop_duplicates(subset="date", keep="last")
            if count and len(df) > count:
                df = df.tail(count)
            df = df.set_index(pd.to_datetime(df["date"]))
            if "date" in df.columns:
                df = df.drop(columns=["date"])
            return df

        return pd.DataFrame()

    def get_fund_nav(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        msg = "Fund nav data not stored yet"
        raise NotImplementedError(msg)

    def get_convert_bond_list(self) -> pd.DataFrame:
        return self._manager.read("convert_bond_list")

    def get_convert_bond_hist(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        where: dict[str, Any] = {"symbol": symbol}
        if start_date and end_date:
            where["date"] = (start_date, end_date)
        elif start_date:
            where["date"] = (">=", start_date)
        elif end_date:
            where["date"] = ("<=", end_date)
        return self._manager.read("convert_bond_hist", where=where)

    def get_fund_portfolio(self, fund_code: str) -> pd.DataFrame:
        msg = "Fund portfolio data not stored yet"
        raise NotImplementedError(msg)

    def get_lof_list(self) -> pd.DataFrame:
        msg = "LOF data not stored yet"
        raise NotImplementedError(msg)

    def get_cpi_data(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        where = {}
        if end_date:
            where["date"] = (None, end_date)
        if start_date:
            where["date"] = (start_date, end_date) if end_date else (start_date, None)
        df = self._manager.read("cpi_data", where=where, order_by=["date DESC"])
        return _set_date_index(df)

    def get_ppi_data(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        where = {}
        if end_date:
            where["date"] = (None, end_date)
        if start_date:
            where["date"] = (start_date, end_date) if end_date else (start_date, None)
        df = self._manager.read("ppi_data", where=where, order_by=["date DESC"])
        return _set_date_index(df)

    def get_pmi_index(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        where = {}
        if end_date:
            where["date"] = (None, end_date)
        if start_date:
            where["date"] = (start_date, end_date) if end_date else (start_date, None)
        df = self._manager.read("pmi_index", where=where, order_by=["date DESC"])
        return _set_date_index(df)

    def get_m2_supply(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        where = {}
        if end_date:
            where["date"] = (None, end_date)
        if start_date:
            where["date"] = (start_date, end_date) if end_date else (start_date, None)
        df = self._manager.read("m2_supply", where=where, order_by=["date DESC"])
        return _set_date_index(df)

    def get_gdp(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        where = {}
        if end_date:
            where["date"] = (None, end_date)
        if start_date:
            where["date"] = (start_date, end_date) if end_date else (start_date, None)
        df = self._manager.read("gdp_data", where=where, order_by=["date DESC"])
        return _set_date_index(df)

    def get_gold_price(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        where = {}
        if end_date:
            where["date"] = (None, end_date)
        if start_date:
            where["date"] = (start_date, end_date) if end_date else (start_date, None)
        df = self._manager.read("gold_price", where=where, order_by=["date DESC"])
        return _set_date_index(df)

    def get_crude_oil(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        where = {}
        if end_date:
            where["date"] = (None, end_date)
        if start_date:
            where["date"] = (start_date, end_date) if end_date else (start_date, None)
        df = self._manager.read("crude_oil", where=where, order_by=["date DESC"])
        return _set_date_index(df)

    def get_shibor_rate(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        where = {}
        if end_date:
            where["date"] = (None, end_date)
        if start_date:
            where["date"] = (start_date, end_date) if end_date else (start_date, None)
        df = self._manager.read("shibor_rate", where=where, order_by=["date DESC"])
        return _set_date_index(df)

    def get_social_financing(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        where = {}
        if end_date:
            where["date"] = (None, end_date)
        if start_date:
            where["date"] = (start_date, end_date) if end_date else (start_date, None)
        df = self._manager.read("social_financing", where=where, order_by=["date DESC"])
        return _set_date_index(df)

    def get_foreign_trade(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        where = {}
        if end_date:
            where["date"] = (None, end_date)
        if start_date:
            where["date"] = (start_date, end_date) if end_date else (start_date, None)
        df = self._manager.read("foreign_trade", where=where, order_by=["date DESC"])
        return _set_date_index(df)

    def get_currency_exchange_rate(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        where = {}
        if end_date:
            where["date"] = (None, end_date)
        if start_date:
            where["date"] = (start_date, end_date) if end_date else (start_date, None)
        df = self._manager.read(
            "currency_exchange_rate", where=where, order_by=["date DESC"]
        )
        return _set_date_index(df)

    def get_macro_series(
        self,
        indicators: list[str],
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        frames = []
        for ind in indicators:
            df = self.get_macro_indicator(ind, start_date, end_date)
            if not df.empty:
                df = df.rename(columns={"value": ind})
                frames.append(df[[ind]])
        if frames:
            result = pd.concat(frames, axis=1, join="outer")
            return result.sort_index()
        return pd.DataFrame()

    def is_available(self) -> bool:
        base = self._manager.base_dir
        if not base.exists():
            return False
        parquet_files = list(base.rglob("*.parquet"))
        return len(parquet_files) > 0

    def get_below_net_asset_stat(self) -> pd.DataFrame:
        return pd.DataFrame()

    def get_dividend_plan(
        self, symbol: str | None = None, year: str | None = None
    ) -> pd.DataFrame:
        return pd.DataFrame()

    def get_esg_rating(
        self, source: str = "sina", date: str | None = None
    ) -> pd.DataFrame:
        return pd.DataFrame()

    def get_management_holdings(self, symbol: str) -> pd.DataFrame:
        return pd.DataFrame()

    def get_market_anomalies(self) -> pd.DataFrame:
        import os

        snapshot_path = os.path.join(
            str(self._manager.base_dir), "snapshot", "market_anomalies.parquet"
        )
        if os.path.exists(snapshot_path):
            try:
                return pd.read_parquet(snapshot_path)
            except Exception:
                pass
        return pd.DataFrame()

    def get_new_high_low_stat(self) -> pd.DataFrame:
        import os

        snapshot_path = os.path.join(
            str(self._manager.base_dir), "snapshot", "new_high_low_stat.parquet"
        )
        if os.path.exists(snapshot_path):
            try:
                return pd.read_parquet(snapshot_path)
            except Exception:
                pass
        return pd.DataFrame()

    def get_revenue_composition(
        self, symbol: str, report_date: str | None = None
    ) -> pd.DataFrame:
        import os

        snapshot_path = os.path.join(
            str(self._manager.base_dir), "snapshot", "revenue_composition.parquet"
        )
        if os.path.exists(snapshot_path):
            try:
                df = pd.read_parquet(snapshot_path)
                if symbol in df["symbol"].values:
                    return self._norm_rev_comp(df[df["symbol"] == symbol])
            except Exception:
                pass
        where = {"symbol": symbol}
        if report_date:
            where["report_date"] = report_date
        try:
            df = self._manager.read("revenue_composition", where=where)
        except Exception:
            df = pd.DataFrame()
        if df.empty:
            return df
        return self._norm_rev_comp(df)

    @staticmethod
    def _norm_rev_comp(df: pd.DataFrame) -> pd.DataFrame:
        df = df.copy()
        if "date" not in df.columns:
            if "report_date" in df.columns:
                df["date"] = pd.to_datetime(df["report_date"])
            elif df.index.name == "report_date":
                df["date"] = pd.to_datetime(df.index)
            elif "date" in df.index.names:
                df["date"] = pd.to_datetime(df.index.get_level_values("date"))
        if "total_revenue" not in df.columns:
            grp = (
                df.groupby("date", group_keys=False)
                if "date" in df.columns
                else df.groupby(df.index.name)
            )
            df["total_revenue"] = grp["revenue"].transform("sum")
        df = df.set_index("date").sort_index()
        return df

    # ═══════════════════════════════════════════════════════════════
    # LLM 驱动另类信息源 — 公告、互动易、业绩预告、新闻
    # ═══════════════════════════════════════════════════════════════

    def get_stock_announcement(
        self,
        symbol: str,
        end_date: str | None = None,
        limit: int = 500,
    ) -> pd.DataFrame:
        """读取个股公告列表（DuckDB stock_announcement 表）。"""
        where = _add_symbol_where({}, symbol)
        if end_date:
            where["announce_date"] = (None, end_date)
        df = self._manager.read(
            "stock_announcement",
            where=where,
            order_by=["announce_date DESC"],
            limit=limit,
        )
        return df

    def get_performance_forecast(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """读取业绩预告（DuckDB performance_forecast 表）。"""
        where = _add_symbol_where({}, symbol)
        if end_date:
            where["announce_date"] = (None, end_date)
        if start_date:
            where["announce_date"] = (
                (start_date, end_date) if end_date else (start_date, None)
            )
        df = self._manager.read(
            "performance_forecast",
            where=where,
            order_by=["announce_date DESC"],
        )
        return df

    def get_news_data(
        self,
        source_id: str = "wallstreetcn-quick",
        limit: int = 50,
    ) -> pd.DataFrame:
        """拉取金融新闻（无本地实时新闻源时返回空 DataFrame）。"""
        logger.debug("get_news_data(%s, limit=%d): no live news adapter configured", source_id, limit)
        return pd.DataFrame()

    def get_peer_comparison(
        self, symbol: str, comparison_type: str = "growth"
    ) -> pd.DataFrame:
        return pd.DataFrame()

    def get_share_structure(self, symbol: str) -> pd.DataFrame:
        return pd.DataFrame()

    def get_stock_comment(self, symbol: str | None = None) -> pd.DataFrame:
        return pd.DataFrame()

    def get_stock_hot_rank(self, date: str | None = None) -> pd.DataFrame:
        return pd.DataFrame()

    def get_technical_ranking(self, ranking_type: str = "cxg") -> pd.DataFrame:
        return pd.DataFrame()


def _infer_exchange_suffix(code: str) -> str:
    """Infer exchange suffix (.SZ/.SH/.BJ) from a 6-digit stock code."""
    code = str(code).strip().upper()
    if "." in code:
        return code
    if code.startswith("8") or code.startswith("4") or code.startswith("92"):
        return f"{code}.BJ"
    if code.startswith(("6", "9")):
        return f"{code}.SH"
    if code.startswith(("0", "3")):
        return f"{code}.SZ"
    return code


def _norm_filter_value(col: pd.Series, value: Any) -> Any:
    """Normalize a filter value to match the column"s dtype."""
    import datetime

    if not isinstance(value, str):
        return value
    if col.dtype.name == "date" or pd.api.types.is_datetime64_any_dtype(col.dtype):
        return pd.Timestamp(value)
    sample = col.dropna().iloc[0] if not col.dropna().empty else None
    if isinstance(sample, (pd.Timestamp, datetime.datetime, datetime.date)):
        return pd.Timestamp(value).to_pydatetime().date()
    if isinstance(sample, str) and len(sample) == 10:
        return value
    return value


def _pd_read(
    table_name: str,
    date_col: str,
    where: dict,
    base_dir: str | Path | None = None,
) -> pd.DataFrame:
    """Fallback pandas-based parquet read when DuckDB fails on corrupted files."""
    import datetime
    import glob
    import os

    from qdata.core.config import MARKET_DATA_DIR
    from qdata.core.store.parquet import PartitionManager, is_valid_parquet_file
    from qdata.schemas import TABLES

    t = TABLES.get(table_name)
    if t is None:
        return pd.DataFrame()
    root = Path(base_dir) if base_dir is not None else MARKET_DATA_DIR
    _, base, is_flat = PartitionManager(root).resolve_table_location(
        table_name, t.storage_layer
    )
    if base is None or not base.exists():
        return pd.DataFrame()

    parts = []
    if is_flat:
        all_groups = [("", [str(base)])]
    else:
        coarse_files = sorted(
            str(fp) for fp in base.glob("*.parquet") if is_valid_parquet_file(fp)
        )
        from pathlib import Path as _Path

        dir_entries = [
            (
                d,
                sorted(
                    p
                    for p in glob.glob(os.path.join(str(base), d, "*.parquet"))
                    if is_valid_parquet_file(_Path(p))
                ),
            )
            for d in sorted(os.listdir(str(base)))
            if os.path.isdir(os.path.join(str(base), d))
        ]
        all_groups = [("", coarse_files)] + dir_entries if coarse_files else dir_entries
    for _d, parq in all_groups:
        for pf in parq:
            try:
                df = pd.read_parquet(pf)
                parts.append(df)
            except Exception:
                continue
    if not parts:
        return pd.DataFrame()
    df = pd.concat(parts, ignore_index=True)
    for key, value in where.items():
        if value is None:
            continue
        col = df[key]
        # Normalize column to a single type for comparisons
        if col.dtype.name == "object" and not col.dropna().empty:
            _sample = col.dropna().iloc[0]
            if isinstance(_sample, (pd.Timestamp, datetime.date)):
                col = pd.to_datetime(col, errors="coerce")
        # Normalize filter values to match column dtype
        if isinstance(value, (list, tuple)):
            _was_list = isinstance(value, list)
            value = tuple(_norm_filter_value(col, v) for v in value)
            if _was_list:
                value = list(value)
        elif isinstance(value, str):
            value = _norm_filter_value(col, value)
        if isinstance(value, list):
            df = df[col.isin(value)]
        elif isinstance(value, tuple) and len(value) == 2:
            lo, hi = value
            if lo is not None:
                df = df[col >= lo]
            if hi is not None:
                df = df[col <= hi]
        else:
            df = df[col == value]
    return df


def _make_storage_reader(table):
    date_col = table.partition_by
    table_name = table.name
    entity_col = table.storage_entity_col

    def _reader(self, symbol=None, start_date=None, end_date=None, **kwargs):
        where = {}
        if entity_col and symbol is not None:
            if entity_col == "symbol":
                _add_symbol_where(where, symbol)
            else:
                where[entity_col] = symbol
        if end_date:
            where[date_col] = (None, end_date)
        if start_date:
            where[date_col] = (start_date, end_date) if end_date else (start_date, None)
        df = self._manager.read(table_name, where=where, order_by=[f"{date_col} DESC"])
        if date_col:
            return _set_date_index(df, date_col)
        return df

    return _reader


# ── Parquet Schema Validation (Bug 28) ────────────────────────────────────────


def validate_parquet_schema(df: "pd.DataFrame", expected_cols: list[str]) -> None:
    """Parquet 写入前 schema 校验 — 检查必需列是否存在。

    Args:
        df: 待写入 DataFrame。
        expected_cols: 必需的列名列表。

    Raises:
        ValueError: 如果任一必需列缺失。
    """
    missing = set(expected_cols) - set(df.columns)
    if missing:
        raise ValueError(
            f"Schema mismatch: missing columns {sorted(missing)}. "
            f"Expected: {expected_cols}"
        )


def validate_date_field_dtype(df: "pd.DataFrame", col: str) -> "pd.DataFrame":
    """日期字段类型校验 — 确保列是 datetime64[ns]，否则自动转换。

    Args:
        df: 包含日期列的 DataFrame。
        col: 日期列名。

    Returns:
        df（原地修改）— 如果 col 非 datetime 类型，自动 `pd.to_datetime` 转换。

    Note:
        自动转换会在 logger warning 中记录。
    """
    import logging

    logger = logging.getLogger(__name__)
    if col in df.columns:
        if not pd.api.types.is_datetime64_any_dtype(df[col]):
            logger.warning(
                "Auto-converting column '%s' from %s to datetime64[ns]",
                col,
                df[col].dtype,
            )
            df[col] = pd.to_datetime(df[col], errors="coerce")
    return df


def _auto_generate_storage_readers():
    from qdata.schemas import TABLES as _T

    # Force import of news_event so its tables are registered before auto-generation
    from qdata.schemas import news_event  # noqa: F401

    auto_methods = set()
    # Methods manually defined in StorageDataSource take precedence
    # over auto-generated readers. Check if a method is already defined
    # and was not dynamically added by a previous auto-gen pass.
    #
    # 不变量：这里的每个名字都必须在 StorageDataSource 类体里真有一个手写
    # 定义。写进来但类里没定义 = autogen 被白白抑制，方法落到基类抛
    # NotImplementedError，对应表的本地缓存读路径直接死掉（写进 parquet
    # 但永远读不出来）。`get_dragon_tiger_summary` 曾是这样的幻影条目，
    # 让 P0 表 dragon_tiger_detail 只写不读。见
    # docs/plans/data_layer_workplan_20260729.md 附录 B.3。
    _manual_methods = {
        "get_analyst_report",
        "get_insider_trade",
        "get_equity_pledge",
        "get_restricted_release",
        "get_repurchase_data",
        "get_institutional_research",
        "get_stock_announcement",
        "get_news_sentiment_daily",
        "get_block_deal",
        "get_margin_trading",
        "get_dragon_tiger_list",
        "get_limit_up_pool",
        "get_limit_down_pool",
        "get_index_weight",
        "get_index_spot",
    }
    for _table in _T.list_all().values():
        if _table.provider_method and not _table.custom_storage:
            if _table.provider_method in _manual_methods:
                continue
            setattr(
                StorageDataSource, _table.provider_method, _make_storage_reader(_table)
            )
            auto_methods.add(_table.provider_method)
    # 对历史上曾是 @abstractmethod 的方法名（CACHE_STUB_TO_EMPTY_METHODS，见
    # abstract_data_source.py），若既非手动实现也未被表注册覆盖，stub 成返回
    # 空 DataFrame —— StorageDataSource 只读本地缓存，无对应表时保持"无数据"
    # 语义而非抛异常。ABC 强制契约已移除（Phase 1），这里显式维持存量行为。
    for m in CACHE_STUB_TO_EMPTY_METHODS:
        if m in _manual_methods or m in auto_methods or m in StorageDataSource.__dict__:
            continue
        setattr(StorageDataSource, m, lambda *a, **kw: pd.DataFrame())
        auto_methods.add(m)


_auto_generate_storage_readers()
