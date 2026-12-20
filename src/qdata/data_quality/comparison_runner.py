"""Unified fetch -> compare -> summary pipeline (migrated from analysis_v2)."""

from __future__ import annotations

from typing import Any

from .comparator import ALL_CONFIGS, ComparisonSummary, compare_sources
from .source_registry import registry
from .sources import fetch_from_sources

_STOCK_DAILY_METHOD = "get_stock_daily"
_DATE_RANGE_METHODS = frozenset(
    {
        "get_valuation",
        "get_finance_indicators",
        "get_money_flow",
        "get_index_daily",
        "get_north_money",
        "get_margin_trading",
        "get_industry_daily",
        "get_dragon_tiger_list",
        "get_fund_nav",
    }
)


def _build_kwargs(
    provider_method: str,
    start_date: str | None,
    end_date: str | None,
    count: int | None,
    adjust: str | None,
) -> dict[str, Any]:
    kwargs: dict[str, Any] = {}
    if provider_method == _STOCK_DAILY_METHOD:
        params = (
            ("start_date", start_date),
            ("end_date", end_date),
            ("count", count),
            ("adjust", adjust),
        )
        for k, v in params:
            if v is not None:
                kwargs[k] = v
    elif provider_method in _DATE_RANGE_METHODS:
        for k, v in (("start_date", start_date), ("end_date", end_date)):
            if v is not None:
                kwargs[k] = v
    return kwargs


def run_comparison(
    method: str,
    symbols: list[str],
    sources: list[str] | None = None,
    *,
    start_date: str | None = None,
    end_date: str | None = None,
    count: int | None = None,
    adjust: str | None = None,
    per_source_timeout: int = 25,
) -> list[ComparisonSummary]:
    config = ALL_CONFIGS[method]()
    resolved_sources = sources if sources is not None else registry.get_qa_sources(method)
    kwargs = _build_kwargs(config.method, start_date, end_date, count, adjust)
    summaries: list[ComparisonSummary] = []
    for sym in symbols:
        fetch_results = fetch_from_sources(
            resolved_sources, config.method, sym,
            per_source_timeout=per_source_timeout, **kwargs,
        )
        summaries.append(compare_sources(fetch_results, config, symbol=sym))
    return summaries
