from __future__ import annotations

from .base import TABLES, CacheTable

EQUITY_PLEDGE = CacheTable(
    name="equity_pledge",
    partition_by="announce_date",
    ttl_hours=720,
    session_cache_enabled=True,
    schema={
        "symbol": "string",
        "announce_date": "date",
        "pledgor": "string",
        "pledgee": "string",
        "pledge_shares": "float64",
        "pledge_ratio": "float64",
        "total_pledge_ratio": "float64",
        "_source": "string",
    }
,
    primary_key=["symbol", "announce_date", "pledgor"],
    storage_layer="event",
    frequency="daily",
    provider_method="get_equity_pledge",
    concurrent_fetch=True,
    fetch_workers=8,
    fetch_batch_size=500,
)

RESTRICTED_RELEASE = CacheTable(
    name="restricted_release",
    partition_by="release_date",
    ttl_hours=720,
    session_cache_enabled=True,
    flatten_enabled=True,
    flatten_fields=["release_shares", "release_ratio", "release_market_value"],
    schema={
        "symbol": "string",
        "release_date": "date",
        "release_shares": "float64",
        "release_ratio": "float64",
        "release_market_value": "float64",
        "_source": "string",
    }
,
    primary_key=["symbol", "release_date"],
    storage_layer="event",
    frequency="daily",
    provider_method="get_restricted_release",
)

REPURCHASE = CacheTable(
    name="repurchase",
    partition_by="announce_date",
    ttl_hours=720,
    session_cache_enabled=True,
    schema={
        "symbol": "string",
        "announce_date": "date",
        "repurchase_shares": "float64",
        "repurchase_amount": "float64",
        "price_low": "float64",
        "price_high": "float64",
        "status": "string",
        "_source": "string",
    }
,
    primary_key=["symbol", "announce_date"],
    storage_layer="event",
    frequency="daily",
    provider_method="get_repurchase_data",
)

PERFORMANCE_FORECAST = CacheTable(
    name="performance_forecast",
    partition_by="announce_date",
    ttl_hours=720,
    session_cache_enabled=True,
    flatten_enabled=True,
    flatten_fields=["net_profit_lower", "net_profit_upper", "change_ratio_lower", "change_ratio_upper"],
    schema={
        "symbol": "string",
        "announce_date": "date",
        "period": "string",
        "forecast_type": "string",
        "net_profit_lower": "float64",
        "net_profit_upper": "float64",
        "change_ratio_lower": "float64",
        "change_ratio_upper": "float64",
        "_source": "string",
    }
,
    primary_key=["symbol", "announce_date", "period"],
    storage_layer="event",
    frequency="daily",
    provider_method="get_performance_forecast",
)

PERFORMANCE_EXPRESS = CacheTable(
    name="performance_express",
    partition_by="announce_date",
    ttl_hours=720,
    schema={
        "symbol": "string",
        "announce_date": "date",
        "period": "string",
        "operating_revenue": "float64",
        "net_profit": "float64",
        "eps": "float64",
        "roe": "float64",
        "_source": "string",
    }
,
    primary_key=["symbol", "announce_date", "period"],
    storage_layer="event",
    frequency="daily",
    provider_method="get_performance_express",
)

INSTITUTIONAL_RESEARCH = CacheTable(
    name="institutional_research",
    partition_by="survey_date",
    ttl_hours=720,
    schema={
        "symbol": "string",
        "survey_date": "date",
        "institution": "string",
        "num_participants": "int64",
        "summary": "string",
        "_source": "string",
    }
,
    primary_key=["symbol", "survey_date", "institution"],
    priority="P2",
    storage_layer="event",
    frequency="daily",
    provider_method="get_institutional_research",
)

SHAREHOLDER_CHANGES = CacheTable(
    name="shareholder_changes",
    partition_by="announce_date",
    ttl_hours=720,
    schema={
        "symbol": "string",
        "announce_date": "date",
        "shareholder": "string",
        "change_shares": "float64",
        "change_ratio": "float64",
        "change_reason": "string",
        "after_shares": "float64",
        "_source": "string",
    }
,
    primary_key=["symbol", "announce_date", "shareholder"],
    priority="P2",
    storage_layer="event",
    frequency="daily",
    provider_method="get_shareholder_changes",
)

TABLES.register(EQUITY_PLEDGE)
TABLES.register(RESTRICTED_RELEASE)
TABLES.register(REPURCHASE)
TABLES.register(PERFORMANCE_FORECAST)
TABLES.register(PERFORMANCE_EXPRESS)
TABLES.register(INSTITUTIONAL_RESEARCH)
TABLES.register(SHAREHOLDER_CHANGES)

REVENUE_COMPOSITION = CacheTable(
    name="revenue_composition",
    partition_by="report_date",
    ttl_hours=720,
    custom_storage=True,
    schema={
        "symbol": "string",
        "report_date": "date",
        "segment_type": "string",
        "segment_name": "string",
        "revenue": "float64",
        "revenue_ratio": "float64",
        "cost": "float64",
        "profit": "float64",
        "profit_ratio": "float64",
        "_source": "string",
    }
,
    primary_key=["symbol", "report_date", "segment_type", "segment_name"],
    priority="P2",
    storage_layer="event",
    frequency="daily",
    provider_method="get_revenue_composition",
)
TABLES.register(REVENUE_COMPOSITION)

AUDIT_OPINION = CacheTable(
    name="audit_opinion",
    partition_by="report_date",
    ttl_hours=720,
    session_cache_enabled=True,
    flatten_enabled=True,
    flatten_fields=["opinion_type"],
    schema={
        "symbol": "string",
        "report_date": "date",
        "auditor": "string",
        "opinion_type": "string",
        "_source": "string",
    }
,
    primary_key=["symbol", "report_date"],
    priority="P2",
    storage_layer="event",
    frequency="daily",
    provider_method="get_audit_opinion",
)
TABLES.register(AUDIT_OPINION)

DISCLOSURE_DATE = CacheTable(
    name="disclosure_date",
    partition_by="disclosure_date",
    ttl_hours=720,
    schema={
        "symbol": "string",
        "report_date": "date",
        "disclosure_date": "date",
        "actual_date": "date",
        "report_type": "string",
    },
    primary_key=["symbol", "report_date"],
    priority="P2",
    storage_layer="event",
    frequency="daily",
    provider_method="get_disclosure_date",
)
TABLES.register(DISCLOSURE_DATE)

SHARE_STRUCTURE = CacheTable(
    name="share_structure",  # 股本结构: Tushare/AKShare 有实现, BS/JQ/EF 返回空
    partition_by="fetch_date",
    ttl_hours=720,
    schema={
        "symbol": "string",
        "fetch_date": "date",
        "share_type": "string",
        "share_count": "float64",
        "share_ratio": "float64",
        "_source": "string",
    }
,
    primary_key=["symbol", "fetch_date", "share_type"],
    priority="P2",
    storage_layer="event",
    frequency="none",
    provider_method="get_share_structure",
)
TABLES.register(SHARE_STRUCTURE)

# ==================== 新增补充表 ====================

DIVIDEND_DETAIL = CacheTable(
    name="dividend_detail",
    partition_by="ex_date",
    ttl_hours=720,
    schema={
        "symbol": "string",
        "ex_date": "date",
        "record_date": "date",
        "cash_div": "float64",
        "stock_div": "float64",
        "transfer_div": "float64",
        "bonus_distribution": "float64",
        "div_describe": "string",
        "_source": "string",
    }
,
    primary_key=["symbol", "ex_date"],
    nullable_pk_cols=("ex_date",),
    storage_layer="event",
    frequency="none",
    provider_method="get_dividend_detail",
)

STOCK_PLEDGE_DETAIL = CacheTable(
    name="stock_pledge_detail",
    partition_by="announce_date",
    ttl_hours=720,
    schema={
        "symbol": "string",
        "announce_date": "date",
        "pledgor": "string",
        "pledgee": "string",
        "pledge_shares": "float64",
        "pledge_ratio": "float64",
        "total_shares_pledged": "float64",
        "total_shares": "float64",
    },
    primary_key=["symbol", "announce_date", "pledgor"],
    priority="P2",
    storage_layer="event",
    frequency="daily",
    provider_method="get_pledge_detail",
)

TABLES.register(DIVIDEND_DETAIL)
TABLES.register(STOCK_PLEDGE_DETAIL)
