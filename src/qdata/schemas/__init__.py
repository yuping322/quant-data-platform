from __future__ import annotations

from . import daily, event, meta, monthly, news_event, quarterly, snapshot, theme
from .base import TABLES, CacheTable, TableRegistry

# Convention: the partition_by column is the table's primary time dimension.
# Different tables use different field names because the semantics differ:
#   date          - trading date (daily OHLCV, money flow, etc.)
#   report_date   - financial reporting period end (quarterly fundamentals)
#   announce_date - public announcement date (equity pledge, performance forecast, etc.)
#   release_date  - restricted share release date
#   survey_date   - institutional research survey date
#   ex_date       - ex-dividend date
#   effective_date- name change effective date
#   fetch_date    - snapshot date: when metadata was fetched (stock_info, industry, etc.)


def get_table_schema(name: str) -> CacheTable | None:
    return TABLES.get_or_none(name)


def list_tables() -> list[str]:
    return sorted(TABLES.list_all().keys())


def list_tables_by_frequency(freq: str) -> list[str]:
    return sorted(name for name, t in TABLES.list_all().items() if t.frequency == freq)


def list_tables_by_ttl(ttl_hours: int, op: str = ">") -> list[str]:
    results = []
    for name, t in TABLES.list_all().items():
        if (
            (op == ">" and t.ttl_hours > ttl_hours)
            or (op == "==" and t.ttl_hours == ttl_hours)
            or (op == "<" and t.ttl_hours < ttl_hours)
            or (op == ">=" and t.ttl_hours >= ttl_hours)
            or (op == "<=" and t.ttl_hours <= ttl_hours)
        ):
            results.append(name)
    return sorted(results)


def get_provider_method(table_name: str) -> str | None:
    """查询表对应的数据源方法名。

    返回 None 表示该表需要自定义 handler（逻辑复杂，非标准模式）。
    """
    schema = TABLES.get_or_none(table_name)
    if schema is None:
        return None
    return schema.provider_method


def build_method_table_map() -> dict:
    """Build mapping from provider_method -> CacheTable for auto-generated storage readers.

    Only includes tables where custom_storage=False.
    """
    result = {}
    for table in TABLES.list_all().values():
        if table.provider_method and not table.custom_storage:
            result[table.provider_method] = table
    return result


def list_session_cache_tables() -> list:
    """Return list of (table_name, flat_file, extra_where) for session cache preload."""
    result = []
    for table in TABLES.list_all().values():
        if table.session_cache_enabled:
            result.append(
                (
                    table.name,
                    table.session_cache_flat_file,
                    table.session_cache_extra_where,
                )
            )
    return result


# Table name → FLATTEN_CONFIG key mapping (used by raw_formatter)
_FLATTEN_NAME_MAP: dict[str, str] = {
    "stock_daily": "daily",
    "stock_valuation": "valuation",
    "stock_weekly": "weekly",
    "stock_monthly": "monthly",
    "index_weekly": "index_weekly",
    "index_monthly": "index_monthly",
    "money_flow": "money_flow",
    "north_holdings": "north_holdings",
    "industry": "industry",
    "shareholder": "shareholder",
    "analyst_forecast": "analyst_forecast",
    "finance_indicators": "finance_indicators",
    "financial_income": "financial_income",
    "financial_balance": "financial_balance",
    "financial_cashflow": "financial_cashflow",
}


def build_flatten_config() -> dict:
    """Build FLATTEN_CONFIG from CacheTable definitions.

    Returns a dict keyed by short names (e.g. "daily", "valuation")
    for consumption by factor_compute/raw_formatter.py.
    """
    result = {}
    for table in TABLES.list_all().values():
        if table.flatten_enabled:
            key = _FLATTEN_NAME_MAP.get(table.name, table.name)
            entry = {"enabled": True, "max_lag": table.flatten_max_lag}
            if table.flatten_fields is not None:
                entry["fields"] = list(table.flatten_fields)
            result[key] = entry
    return result
