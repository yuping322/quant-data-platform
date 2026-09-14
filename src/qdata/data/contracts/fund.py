"""FundMixin 的 TableDef/OperationDef 契约（由 mixin_schema_unification 迁移生成）。"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

from qdata.schemas.base import OperationDef, RetrySpec, SyncSpec, TableDef

_60D_AGO_UTC = (datetime.now(timezone.utc) - timedelta(days=60)).strftime("%Y-%m-%d")
_60D_AGO_NAIVE = (datetime.now() - timedelta(days=60)).strftime("%Y-%m-%d")

TABLES = [
    TableDef(
        name="convert_bond_hist",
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
        route_category="funds",
        ttl_hours=720,
        universe="cbond",
    ),
    TableDef(
        name="convert_bond_list",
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
        partition_by="fetch_date",
        route_category="funds",
        ttl_hours=720,
        storage_layer="meta",
        frequency="none",
        custom_storage=True,
        retry=RetrySpec(max_retries=1, backoff=0.5, backoff_factor=1.5),
    ),
    TableDef(
        name="etf_hist",
        schema={
            "etf_code": "string",
            "date": "date",
            "open": "float64",
            "high": "float64",
            "low": "float64",
            "close": "float64",
            "volume": "float64",
            "amount": "float64",
            "_source": "string",
        },
        primary_key=["etf_code", "date"],
        sync=(
            SyncSpec(
                plan="daily",
                stage=7,
                symbols="etf_only",
                start=_60D_AGO_NAIVE,
                workers=2,
            ),
        ),
        route_category="funds",
        custom_storage=True,
        universe="etf",
        retry=RetrySpec(max_retries=2, backoff=1.0, backoff_factor=2.0),
    ),
    TableDef(
        name="etf_list",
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
        partition_by="fetch_date",
        sync=(
            SyncSpec(
                plan="funds", stage=1, symbols=None, start="2020-01-01", workers=1
            ),
        ),
        route_category="funds",
        ttl_hours=720,
        storage_layer="meta",
        frequency="none",
        custom_storage=True,
        retry=RetrySpec(max_retries=1, backoff=0.5, backoff_factor=1.5),
    ),
    TableDef(
        name="fund_list",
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
        partition_by="fetch_date",
        sync=(
            SyncSpec(
                plan="funds", stage=1, symbols=None, start="2020-01-01", workers=1
            ),
        ),
        route_category="funds",
        ttl_hours=720,
        storage_layer="meta",
        frequency="none",
        custom_storage=True,
        api_expose=False,
    ),
    TableDef(
        name="fund_nav",
        schema={
            "fund_code": "string",
            "date": "date",
            "nav": "float64",
            "acc_nav": "float64",
            "daily_return": "float64",
            "_source": "string",
        },
        primary_key=["fund_code", "date"],
        sync=(
            SyncSpec(
                plan="daily",
                stage=6,
                symbols="fund_only",
                start=_60D_AGO_NAIVE,
                workers=2,
            ),
        ),
        route_category="funds",
        custom_storage=True,
        universe="fund",
        retry=RetrySpec(max_retries=2, backoff=1.0, backoff_factor=2.0),
    ),
    TableDef(
        name="fund_portfolio",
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
        sync=(
            SyncSpec(
                plan="event",
                stage=5,
                symbols="fund_only",
                start=_60D_AGO_UTC,
                workers=2,
            ),
        ),
        route_category="funds",
        ttl_hours=720,
        frequency="quarterly",
        custom_storage=True,
        universe="fund",
        retry=RetrySpec(max_retries=2, backoff=1.0, backoff_factor=2.0),
    ),
    TableDef(
        name="lof_list",
        schema={
            "lof_code": "string",
            "name": "string",
            "listing_date": "date",
            "fetch_date": "date",
            "_source": "string",
        },
        primary_key=["lof_code", "fetch_date"],
        partition_by="fetch_date",
        sync=(
            SyncSpec(
                plan="funds", stage=1, symbols=None, start="2020-01-01", workers=1
            ),
        ),
        route_category="funds",
        ttl_hours=720,
        storage_layer="meta",
        frequency="none",
        custom_storage=True,
        retry=RetrySpec(max_retries=1, backoff=0.5, backoff_factor=1.5),
    ),
]

OPERATIONS: list[OperationDef] = []
