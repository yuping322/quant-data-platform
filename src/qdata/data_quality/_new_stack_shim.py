"""Adapter shim wrapping qdata Source.fetch(table, ...) into get_xxx methods (migrated from analysis_v2)."""

from __future__ import annotations

import logging
from datetime import datetime, timedelta, timezone
from typing import TYPE_CHECKING, Any

import pandas as pd

if TYPE_CHECKING:
    from collections.abc import Callable

logger = logging.getLogger(__name__)


def _method_to_table() -> dict[str, str]:
    from qdata.schemas import TABLES

    out: dict[str, str] = {}
    for name, table in sorted(TABLES.list_all().items()):
        if table.provider_method:
            out.setdefault(table.provider_method, name)
    return out


def _infer_start_date(end_date: str | None, count: int) -> str:
    if end_date:
        try:
            end_dt = datetime.strptime(end_date[:10], "%Y-%m-%d").replace(tzinfo=timezone.utc)
        except ValueError:
            end_dt = datetime.now(timezone.utc)
    else:
        end_dt = datetime.now(timezone.utc)
    return (end_dt - timedelta(days=max(int(count) * 3, 14))).strftime("%Y-%m-%d")


class _SourceAdapter:
    def __init__(self, name: str, source: Any) -> None:
        self.name = name
        self._source = source

    def is_available(self) -> bool:
        probe = getattr(self._source, "validate_token", None)
        if probe is None:
            return True
        try:
            probe()
            return True
        except Exception as exc:
            logger.debug("%s unavailable: %s", self.name, exc)
            return False

    def __getattr__(self, method: str) -> Callable[..., pd.DataFrame]:
        if not method.startswith("get_"):
            raise AttributeError(method)
        table = _method_to_table().get(method)
        if table is None:
            raise NotImplementedError(f"{self.name}: no table declares provider_method={method!r}")

        def _call(
            symbol: str | None = None,
            *,
            start_date: str | None = None,
            end_date: str | None = None,
            count: int | None = None,
            adjust: str | None = None,
            **_ignored: Any,
        ) -> pd.DataFrame:
            eff_start = (
                _infer_start_date(end_date, count)
                if (start_date is None and count and count > 0)
                else start_date
            )
            if hasattr(self._source, "fetch"):
                df = self._source.fetch(table, eff_start, end_date, [symbol] if symbol else None, adjust)
            elif hasattr(self._source, method):
                direct = getattr(self._source, method)
                kwargs = {}
                if eff_start is not None:
                    kwargs["start_date"] = eff_start
                if end_date is not None:
                    kwargs["end_date"] = end_date
                if adjust is not None:
                    kwargs["adjust"] = adjust
                df = direct(symbol, **kwargs) if symbol is not None else direct(**kwargs)
            else:
                raise NotImplementedError(f"{self.name}: source implements neither fetch() nor {method}()")
            if df is None:
                return pd.DataFrame()
            return df.tail(count) if (count and count > 0 and len(df) > count) else df

        _call.__name__ = method
        return _call


def build_new_stack_sources() -> dict[str, Callable[[], Any]]:
    """Build lazy constructors for at least two independent market data sources."""
    def _make_akshare() -> _SourceAdapter:
        from qdata.data.akshare_adapter import AKShareDataSource

        return _SourceAdapter("akshare", AKShareDataSource())

    def _make_tushare() -> _SourceAdapter:
        from qdata.data.tushare_adapter import TushareDataSource

        return _SourceAdapter("tushare", TushareDataSource())

    return {
        "akshare": _make_akshare,
        "tushare": _make_tushare,
    }
