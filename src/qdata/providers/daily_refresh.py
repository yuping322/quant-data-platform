"""Date-scoped stock acquisition adapters. Import vendor SDKs only on demand."""

from __future__ import annotations

import time
from collections.abc import Callable
from dataclasses import dataclass, field
from functools import partial
from typing import Any, TypeVar

import numpy as np
import pandas as pd

from qdata.time_utils import parse_datetime_series

_T = TypeVar("_T")


@dataclass
class TushareDailySource:
    """Thin, injectable adapter over the date-scoped Tushare endpoints."""

    pro: Any
    source_id: str = "tushare_pro"
    max_retries: int = 3
    retry_delay_seconds: float = 1.0
    _sw_members_cache: pd.DataFrame | None = field(default=None, init=False, repr=False)
    _sse_opt_basic_cache: pd.DataFrame | None = field(default=None, init=False, repr=False)

    def _call_with_retry(self, fn: Callable[[], _T]) -> _T:
        last_exc: Exception | None = None
        attempts = max(1, int(self.max_retries))
        for attempt in range(attempts):
            try:
                return fn()
            except OSError as exc:
                last_exc = exc
                response = getattr(exc, "response", None)
                status = getattr(response, "status_code", None)
                if status is not None and status != 429 and status < 500:
                    raise
                if attempt + 1 >= attempts:
                    raise
                time.sleep(self.retry_delay_seconds * (attempt + 1))
        assert last_exc is not None  # pragma: no cover
        raise last_exc  # pragma: no cover

    def _load_sw_members(self) -> pd.DataFrame:
        if self._sw_members_cache is not None:
            return self._sw_members_cache
        classes = self._call_with_retry(lambda: self.pro.index_classify(src="SW2021"))
        if classes is None or classes.empty:
            self._sw_members_cache = pd.DataFrame()
            return self._sw_members_cache
        frames = []
        for row in classes.loc[classes["level"].eq("L1")].itertuples(index=False):
            for is_new in ("Y", "N"):
                members = self._call_with_retry(
                    partial(self.pro.index_member_all, l1_code=row.index_code, is_new=is_new)
                )
                if members is not None and not members.empty:
                    frames.append(members)
        if not frames:
            self._sw_members_cache = pd.DataFrame()
            return self._sw_members_cache
        combined = pd.concat(frames, ignore_index=True)
        combined["_in_dt"] = (
            parse_datetime_series(combined["in_date"], format="%Y%m%d", errors="coerce")
            if "in_date" in combined.columns
            else pd.Series(pd.NaT, index=combined.index, dtype="datetime64[ns]")
        )
        combined["_out_dt"] = (
            parse_datetime_series(combined["out_date"], format="%Y%m%d", errors="coerce")
            if "out_date" in combined.columns
            else pd.Series(pd.NaT, index=combined.index, dtype="datetime64[ns]")
        )
        self._sw_members_cache = combined
        return self._sw_members_cache

    def _load_sse_opt_basic(self) -> pd.DataFrame:
        if self._sse_opt_basic_cache is not None:
            return self._sse_opt_basic_cache
        basic = self._call_with_retry(
            lambda: self.pro.opt_basic(exchange="SSE", fields="ts_code,call_put,name,opt_code")
        )
        if basic is None or basic.empty:
            self._sse_opt_basic_cache = pd.DataFrame()
            return self._sse_opt_basic_cache
        out = basic[["ts_code", "call_put", "opt_code"]].copy()
        out["option_symbol"] = (
            out["opt_code"].fillna("").astype(str).str.replace("OP", "", regex=False).str.split(".").str[0]
        )
        self._sse_opt_basic_cache = out.drop_duplicates("ts_code", keep="last")
        return self._sse_opt_basic_cache

    def fetch(self, dataset_id: str, trade_date: str) -> pd.DataFrame:
        target = pd.Timestamp(trade_date)
        date = target.strftime("%Y%m%d")
        if dataset_id == "industry_pit":
            members = self._load_sw_members()
            if members.empty:
                return pd.DataFrame()
            finish = members["_out_dt"].fillna(target)
            active = members.loc[(members["_in_dt"] <= target) & (finish >= target)]
            if active.empty:
                return pd.DataFrame()
            # Sort deterministically by in_date (and out_date with open-ended last)
            # before deduplicating so industry transitions pick the latest assignment.
            ordered = active.sort_values(
                ["_in_dt", "_out_dt"],
                kind="mergesort",
                na_position="last",
            ).drop(columns=["_in_dt", "_out_dt"], errors="ignore")
            result = ordered.drop_duplicates("ts_code", keep="last").copy()
            result["trade_date"] = target
            return result
        if dataset_id == "option_pcr":
            basic = self._load_sse_opt_basic()
            if basic.empty:
                return pd.DataFrame()
            daily = self._call_with_retry(
                lambda: self.pro.opt_daily(exchange="SSE", trade_date=date, fields="ts_code,trade_date,vol")
            )
            if daily is None or daily.empty:
                return pd.DataFrame()
            merged = daily.merge(basic[["ts_code", "call_put", "option_symbol"]], on="ts_code", how="inner")
            if merged.empty:
                return pd.DataFrame()
            vol_num = pd.to_numeric(merged["vol"], errors="coerce")
            vol_num = vol_num.where(np.isfinite(vol_num) & (vol_num >= 0.0), np.nan)
            merged["vol"] = vol_num.fillna(0.0)
            rows = []
            for sym, grp in merged.groupby("option_symbol", sort=True):
                call_vol = float(grp.loc[grp["call_put"] == "C", "vol"].sum())
                put_vol = float(grp.loc[grp["call_put"] == "P", "vol"].sum())
                total_vol = call_vol + put_vol
                if not np.isfinite(total_vol) or total_vol <= 0.0:
                    continue
                rows.append(
                    {
                        "trade_date": target,
                        "option_symbol": str(sym),
                        "option_name": str(sym),
                        "pcr_volume": (put_vol / call_vol) if call_vol > 0.0 else float("nan"),
                        "call_volume": call_vol,
                        "put_volume": put_vol,
                        "total_volume": total_vol,
                    }
                )
            return pd.DataFrame(rows)
        calls = {
            "stock_daily": lambda: self.pro.daily(trade_date=date),
            "stk_limit": lambda: self.pro.stk_limit(trade_date=date),
            "daily_basic": lambda: self.pro.daily_basic(trade_date=date),
            "moneyflow": lambda: self.pro.moneyflow(trade_date=date),
            "benchmark_csi1000": lambda: self.pro.index_daily(ts_code="000852.SH", trade_date=date),
            "benchmark_zz500": lambda: self.pro.index_daily(ts_code="000905.SH", trade_date=date),
            "repurchase": lambda: self.pro.repurchase(ann_date=date),
            "trade_calendar": lambda: self.pro.trade_cal(
                exchange="SSE",
                start_date=date,
                end_date=(target + pd.Timedelta(days=21)).strftime("%Y%m%d"),
            ),
        }
        if dataset_id not in calls:
            raise KeyError(f"unsupported Tushare daily dataset: {dataset_id}")
        frame = self._call_with_retry(calls[dataset_id])
        return frame.copy() if isinstance(frame, pd.DataFrame) else pd.DataFrame()


@dataclass
class AksharePCRSource:
    """Date-scoped SSE option PCR source."""

    source_id: str = "akshare_sse_option_stats"

    def fetch(self, dataset_id: str, trade_date: str) -> pd.DataFrame:
        if dataset_id != "option_pcr":
            raise KeyError(dataset_id)
        import akshare as ak

        raw = ak.option_daily_stats_sse(date=pd.Timestamp(trade_date).strftime("%Y%m%d"))
        if raw is None or raw.empty:
            return pd.DataFrame()
        return pd.DataFrame(
            {
                "trade_date": pd.Timestamp(trade_date),
                "option_symbol": raw.get("合约标的代码", pd.Series("", index=raw.index))
                .fillna("")
                .astype(str),
                "option_name": raw.get("合约标的名称", pd.Series("", index=raw.index))
                .fillna("")
                .astype(str),
                "pcr_volume": pd.to_numeric(
                    raw.get("认沽/认购", pd.Series(index=raw.index, dtype="float64")),
                    errors="coerce",
                ),
                "call_volume": pd.to_numeric(
                    raw.get("认购成交量", pd.Series(index=raw.index, dtype="float64")),
                    errors="coerce",
                ),
                "put_volume": pd.to_numeric(
                    raw.get("认沽成交量", pd.Series(index=raw.index, dtype="float64")),
                    errors="coerce",
                ),
                "total_volume": pd.to_numeric(
                    raw.get("总成交量", pd.Series(index=raw.index, dtype="float64")),
                    errors="coerce",
                ),
            }
        )


@dataclass
class AkshareLHBSource:
    """Date-scoped Eastmoney LHB detail source.

    The normalizer owns the provider-facing canonical schema.  This adapter
    deliberately returns the vendor payload intact so source-schema changes
    remain visible to validation instead of being silently fabricated.
    """

    source_id: str = "akshare_eastmoney_lhb_detail"

    def fetch(self, dataset_id: str, trade_date: str) -> pd.DataFrame:
        if dataset_id != "lhb_detail_summary":
            raise KeyError(dataset_id)
        import akshare as ak

        date = pd.Timestamp(trade_date).strftime("%Y%m%d")
        frame = ak.stock_lhb_detail_em(start_date=date, end_date=date)
        return frame.copy() if isinstance(frame, pd.DataFrame) else pd.DataFrame()


def tushare_client(token: str | None = None, *, timeout: int = 60) -> Any:
    """Create a client without writing a credential to the local SDK config."""
    import tushare

    return tushare.pro_api(token, timeout=timeout) if token else tushare.pro_api(timeout=timeout)
