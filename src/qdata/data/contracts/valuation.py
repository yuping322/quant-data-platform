"""ValuationMixin 的 TableDef/OperationDef 契约（由 mixin_schema_unification 迁移生成）。"""

from __future__ import annotations

from qdata.schemas.base import OperationDef, RetrySpec, SyncSpec, TableDef

TABLES = [
    TableDef(
        name="adj_factor",
        schema={
            "symbol": "string",
            "date": "date",
            "adj_factor": "float64",
            "_source": "string",
        },
        primary_key=["symbol", "date"],
        sync=(
            SyncSpec(
                plan="daily", stage=4, symbols="all", start="2020-01-01", workers=4
            ),
        ),
        concurrent_fetch=True,
        route_category="valuation",
        api_expose=False,
    ),
    TableDef(
        name="daily_basic",
        schema={
            "symbol": "string",
            "date": "date",
            "pe_ttm": "float64",
            "pb": "float64",
            "ps_ttm": "float64",
            "dv_ratio": "float64",
            "dv_ttm": "float64",
            "total_mv": "float64",
            "circ_mv": "float64",
            "turnover_rate": "float64",
            "turnover_rate_f": "float64",
            "volume_ratio": "float64",
            "total_share": "float64",
            "circulating_shares": "float64",
            "free_share": "float64",
            "_source": "string",
        },
        primary_key=["symbol", "date"],
        sync=(
            SyncSpec(
                plan="daily", stage=3, symbols="all", start="2020-01-01", workers=4
            ),
        ),
        route_category="daily",
        # custom_storage=False（不是 True）：signature 完全符合通用 autogen
        # 形状，main 分支修正过这个历史误设——见
        # docs/plans/data_layer_workplan_20260729.md 附录 B.2，原来的
        # True 会导致本地缓存读不出来。
        merge_enabled=True,
        retry=RetrySpec(max_retries=3, backoff=2.0, backoff_factor=2.0),
        api_expose=False,
    ),
    TableDef(
        name="index_daily_basic",
        universe="indices",
        route_category="valuation",
        schema={
            "index_code": "string",
            "date": "date",
            "pe": "float64",
            "pb": "float64",
            "total_mv": "float64",
            "float_mv": "float64",
            "turnover_rate": "float64",
            "volume_ratio": "float64",
        },
        primary_key=["index_code", "date"],
        storage_entity_col="index_code",
        custom_storage=True,
        api_expose=False,
    ),
    TableDef(
        name="index_valuation",
        universe="indices",
        schema={
            "index_code": "string",
            "date": "date",
            "pe": "float64",
            "pe_ttm": "float64",
            "pb": "float64",
            "pb_mrq": "float64",
            "dividend_yield": "float64",
            "_source": "string",
        },
        primary_key=["index_code", "date"],
        sync=(
            SyncSpec(
                plan="daily", stage=5, symbols="indices", start="2020-01-01", workers=2
            ),
        ),
        route_category="valuation",
        storage_entity_col="index_code",
        custom_storage=True,
    ),
    TableDef(
        name="stock_valuation",
        schema={
            "symbol": "string",
            "date": "date",
            "pub_date": "date",
            "pe_ratio": "float64",
            "pe_ttm": "float64",
            "pb_ratio": "float64",
            "ps_ratio": "float64",
            "pcf_ratio": "float64",
            "peg_ratio": "float64",
            "market_cap": "float64",
            "circulating_market_cap": "float64",
            "total_shares": "float64",
            "circulating_shares": "float64",
            "dv_ratio": "float64",
            "dv_ttm": "float64",
            "turnover_ratio": "float64",
            "_source": "string",
        },
        primary_key=["symbol", "date"],
        sync=(
            SyncSpec(
                plan="daily", stage=2, symbols="all", start="2020-01-01", workers=2
            ),
        ),
        route_category="valuation",
        custom_storage=True,
        session_cache_enabled=True,
        merge_enabled=True,
        flatten_enabled=True,
        flatten_max_lag=30,
        flatten_fields=[
            "pe_ratio",
            "pe_ttm",
            "pb_ratio",
            "ps_ratio",
            "pcf_ratio",
            "market_cap",
            "circulating_market_cap",
            "dv_ratio",
            "dv_ttm",
            "turnover_ratio",
        ],
        flatten_key="valuation",
        retry=RetrySpec(max_retries=3, backoff=2.0, backoff_factor=2.0),
        provider_method="get_valuation",
    ),
]

OPERATIONS = [
    OperationDef(
        method="get_peer_comparison",
        route_category="valuation",
        skip_cache=False,
    ),
]
