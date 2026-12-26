from __future__ import annotations

from .base import TABLES, CacheTable

STOCK_INFO = CacheTable(
    name="stock_info",
    partition_by="fetch_date",
    ttl_hours=720,
    schema={
        "symbol": "string",
        "name": "string",
        "industry": "string",
        "list_date": "date",
        "delist_date": "date",
        "special_name": "string",
        "fetch_date": "date",
        "_source": "string",
    },
    primary_key=["symbol", "fetch_date"],
    storage_layer="meta",
    frequency="none",
    provider_method="get_stock_info",
    custom_storage=True,
)

INDUSTRY = CacheTable(
    name="industry",
    partition_by="fetch_date",
    ttl_hours=720,
    schema={
        "symbol": "string",
        "industry_l1": "string",
        "industry_l2": "string",
        "industry_l3": "string",
        "source": "string",
        "fetch_date": "date",
        "_source": "string",
    },
    primary_key=["symbol", "fetch_date"],
    storage_layer="meta",
    frequency="none",
    provider_method="get_industry_classification",
    custom_storage=True,
    flatten_enabled=True,
    flatten_max_lag=0,
    # Keep flatten configuration aligned with the canonical schema.  The old names
    # (industry/industry_code) were never columns and made Contract validation fail.
    flatten_fields=["industry_l1", "industry_l2", "industry_l3"],
)

TRADING_CALENDAR = CacheTable(
    name="trading_calendar",
    partition_by="fetch_date",
    ttl_hours=720,
    schema={
        "date": "date",
        "is_trading_day": "bool",
        "fetch_date": "date",
        "_source": "string",
    },
    primary_key=["date", "fetch_date"],
    storage_layer="meta",
    frequency="none",
    provider_method="get_trading_calendar",
    custom_storage=True,
)

DIVIDEND = CacheTable(
    name="dividend",
    partition_by="ex_date",
    ttl_hours=720,
    session_cache_enabled=True,
    schema={
        "symbol": "string",
        "ex_date": "date",
        "cash_dividend": "float64",
        "stock_dividend": "float64",
        "stock_split": "float64",
        "_source": "string",
    },
    primary_key=["symbol", "ex_date"],
    nullable_pk_cols=("ex_date",),
    storage_layer="meta",
    frequency="none",
    provider_method="get_dividend",
    concurrent_fetch=True,
    fetch_workers=8,
    fetch_batch_size=500,
)

CONCEPT_LIST = CacheTable(
    name="concept_list",
    partition_by="fetch_date",
    ttl_hours=720,
    schema={
        "concept_code": "string",
        "concept_name": "string",
        "stock_count": "int64",
        "source": "string",
        "fetch_date": "date",
        "_source": "string",
    },
    primary_key=["concept_code", "fetch_date"],
    storage_layer="meta",
    frequency="none",
    provider_method="get_concept_list",
    custom_storage=True,
)

CONCEPT_MEMBER = CacheTable(
    name="concept_member",
    partition_by="fetch_date",
    ttl_hours=720,
    schema={
        "concept_code": "string",
        "symbol": "string",
        "include_date": "date",
        "fetch_date": "date",
    },
    primary_key=["concept_code", "symbol", "fetch_date"],
    storage_layer="meta",
    frequency="none",
    provider_method="get_concept_constituents",
    custom_storage=True,
)

NAME_HISTORY = CacheTable(
    name="name_history",
    partition_by="effective_date",
    ttl_hours=720,
    schema={
        "symbol": "string",
        "effective_date": "date",
        "old_name": "string",
        "new_name": "string",
        "change_reason": "string",
        "_source": "string",
    },
    primary_key=["symbol", "effective_date"],
    storage_layer="meta",
    frequency="none",
    provider_method="get_name_history",
)

ST_HISTORY = CacheTable(
    name="st_history",
    partition_by="date",
    ttl_hours=720,
    schema={
        "symbol": "string",
        "date": "date",
        "st_type": "string",
        "is_st": "bool",
        "_source": "string",
    },
    primary_key=["symbol", "date"],
    storage_layer="meta",
    frequency="none",
    provider_method="get_st_stocks",
    custom_storage=True,
)

TABLES.register(STOCK_INFO)
TABLES.register(INDUSTRY)
TABLES.register(TRADING_CALENDAR)
TABLES.register(DIVIDEND)
TABLES.register(CONCEPT_LIST)
TABLES.register(CONCEPT_MEMBER)
TABLES.register(NAME_HISTORY)
TABLES.register(ST_HISTORY)

ETF_LIST = CacheTable(
    name="etf_list",
    partition_by="fetch_date",
    ttl_hours=720,
    schema={
        "etf_code": "string",
        "name": "string",
        "fund_type": "string",
        "management": "string",
        "custodian": "string",
        "listing_date": "date",
        "fetch_date": "date",
        "_source": "string",
    },
    primary_key=["etf_code", "fetch_date"],
    storage_layer="meta",
    frequency="none",
    provider_method="get_etf_list",
    custom_storage=True,
)

ETF_HIST = CacheTable(
    name="etf_hist",
    partition_by="date",
    ttl_hours=0,
    schema={
        "etf_code": "string",
        "date": "date",
        "open": "float64",
        "high": "float64",
        "low": "float64",
        "close": "float64",
        "volume": "float64",
        "amount": "float64",
        "adj_factor": "float64",
        "_source": "string",
    },
    primary_key=["etf_code", "date"],
    storage_layer="daily",
    frequency="daily",
    provider_method="get_etf_hist",
    custom_storage=True,
    universe="etf",
)

FUND_NAV = CacheTable(
    name="fund_nav",
    partition_by="date",
    ttl_hours=0,
    schema={
        "fund_code": "string",
        "date": "date",
        "nav": "float64",
        "acc_nav": "float64",
        "daily_return": "float64",
        "iopv": "float64",
        "ann_date": "date",
        "_source": "string",
    },
    primary_key=["fund_code", "date"],
    storage_layer="daily",
    frequency="daily",
    provider_method="get_fund_nav",
    custom_storage=True,
    universe="fund",
)

CONVERT_BOND_LIST = CacheTable(
    name="convert_bond_list",
    partition_by="fetch_date",
    ttl_hours=720,
    schema={
        "bond_code": "string",
        "bond_name": "string",
        "stock_code": "string",
        "stock_name": "string",
        "listing_date": "date",
        "fetch_date": "date",
        "_source": "string",
    },
    primary_key=["bond_code", "fetch_date"],
    storage_layer="meta",
    frequency="none",
    provider_method="get_convert_bond_list",
    custom_storage=True,
)

CONVERT_BOND_HIST = CacheTable(
    name="convert_bond_hist",
    partition_by="date",
    ttl_hours=720,
    schema={
        "symbol": "string",
        "date": "date",
        "open": "float64",
        "high": "float64",
        "low": "float64",
        "close": "float64",
        "volume": "float64",
        "amount": "float64",
        "change": "float64",
        "change_pct": "float64",
        "pre_close": "float64",
    },
    primary_key=["symbol", "date"],
    storage_layer="daily",
    frequency="daily",
    provider_method="get_convert_bond_hist",
    universe="cbond",
)

FUND_PORTFOLIO = CacheTable(
    name="fund_portfolio",
    partition_by="date",
    ttl_hours=720,
    schema={
        "fund_code": "string",
        "date": "date",
        "symbol": "string",
        "weight": "float64",
        "shares": "float64",
        "market_value": "float64",
        "_source": "string",
    },
    primary_key=["fund_code", "date", "symbol"],
    storage_layer="daily",
    frequency="quarterly",
    provider_method="get_fund_portfolio",
    custom_storage=True,
    universe="fund",
)

LOF_LIST = CacheTable(
    name="lof_list",
    partition_by="fetch_date",
    ttl_hours=720,
    schema={
        "lof_code": "string",
        "name": "string",
        "listing_date": "date",
        "fetch_date": "date",
        "_source": "string",
    },
    primary_key=["lof_code", "fetch_date"],
    storage_layer="meta",
    frequency="none",
    provider_method="get_lof_list",
    custom_storage=True,
)

FUND_LIST = CacheTable(
    name="fund_list",
    partition_by="fetch_date",
    ttl_hours=720,
    schema={
        "fund_code": "string",
        "name": "string",
        "fund_type": "string",
        "management": "string",
        "custodian": "string",
        "issue_date": "date",
        "found_date": "date",
        "invest_type": "string",
        "fetch_date": "date",
        "_source": "string",
    },
    primary_key=["fund_code", "fetch_date"],
    storage_layer="meta",
    frequency="none",
    provider_method="get_fund_list",
    custom_storage=True,
)

NEWS_SOURCES = CacheTable(
    name="news_sources",
    partition_by="fetch_date",
    ttl_hours=720,
    schema={
        "source_id": "string",
        "name": "string",
        "fetch_date": "date",
    },
    primary_key=["source_id", "fetch_date"],
    storage_layer="meta",
    frequency="none",
    provider_method="get_news_sources",
    custom_storage=True,
)


ETF_SHARE_FLOW = CacheTable(
    name="etf_share_flow",
    partition_by="date",
    ttl_hours=0,
    schema={
        "etf_code": "string",
        "date": "date",
        "fd_share": "float64",
        "ann_date": "date",
        "_source": "string",
    },
    primary_key=["etf_code", "date"],
    storage_layer="daily",
    frequency="daily",
    provider_method=None,
    custom_storage=True,
    universe="etf",
)

ETF_NAV_PREMIUM = CacheTable(
    name="etf_nav_premium",
    partition_by="date",
    ttl_hours=0,
    schema={
        "etf_code": "string",
        "date": "date",
        "unit_nav": "float64",
        "accum_nav": "float64",
        "close": "float64",
        "premium_rate": "float64",
        "ann_date": "date",
        "_source": "string",
    },
    primary_key=["etf_code", "date"],
    storage_layer="daily",
    frequency="daily",
    provider_method=None,
    custom_storage=True,
    universe="etf",
)

ETF_OPTION_IV_SURFACE = CacheTable(
    name="etf_option_iv_surface",
    partition_by="date",
    ttl_hours=0,
    schema={
        "underlying_code": "string",
        "date": "date",
        "atm_iv": "float64",
        "atm_call_iv": "float64",
        "atm_put_iv": "float64",
        "rr_25d": "float64",
        "put_skew": "float64",
        "pcr_oi": "float64",
        "pcr_vol": "float64",
        "total_oi": "float64",
        "total_vol": "float64",
        "n_contracts": "int64",
        "_source": "string",
    },
    primary_key=["underlying_code", "date"],
    storage_layer="daily",
    frequency="daily",
    provider_method=None,
    custom_storage=True,
    universe="etf",
)

TABLES.register(ETF_LIST)
TABLES.register(ETF_SHARE_FLOW)
TABLES.register(ETF_NAV_PREMIUM)
TABLES.register(ETF_OPTION_IV_SURFACE)
TABLES.register(ETF_HIST)
TABLES.register(FUND_NAV)
TABLES.register(CONVERT_BOND_LIST)
TABLES.register(CONVERT_BOND_HIST)
TABLES.register(FUND_PORTFOLIO)
TABLES.register(LOF_LIST)
TABLES.register(FUND_LIST)
TABLES.register(NEWS_SOURCES)
# news_data 已废弃（无数据源），被 stock_news/nwes_flash 替代


OPTION_LIST = CacheTable(
    name="option_list",
    universe="etf",
    partition_by="fetch_date",
    ttl_hours=168,
    schema={
        "ts_code": "string",
        "exchange": "string",
        "name": "string",
        "underlying": "string",
        "call_put": "string",
        "exercise_price": "float64",
        "list_date": "date",
        "delist_date": "date",
        "maturity_date": "date",
        "fetch_date": "date",
        "_source": "string",
    },
    primary_key=["ts_code", "fetch_date"],
    storage_layer="meta",
    frequency="none",
    provider_method="get_option_list",
    storage_entity_col="ts_code",
    custom_storage=True,
)

TABLES.register(OPTION_LIST)
