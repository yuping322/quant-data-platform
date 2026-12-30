"""Consumer projections of FullA contracts. Keep calculations and release decisions downstream."""

from dataclasses import dataclass

from qdata.contracts import DEFAULT_CONTRACTS


@dataclass(frozen=True)
class Profile:
    required: dict[str, str]  # payload fields; storage keys come from DEFAULT_CONTRACTS
    optional: dict[str, str]
    history: str
    gaps: tuple[str, ...] = ()
    since: int | None = None  # historical daily panels only
    sessions: int | None = None


CALENDAR = {"trading_calendar": "is_trading_day"}
STOCKS = {**CALENDAR, "stock_daily": "open high low close volume amount adjust"}
ADJUSTED = {**STOCKS, "adj_factor": "adj_factor"}
INDEX = {"index_daily": "close", "index_weight": "weight"}
LIMITS = {"stk_limit_price": "limit_up_price limit_down_price"}
SECURITIES = {
    "stock_info": "list_date delist_date name",
    "name_history": "new_name",
    "stock_suspend": "suspend_type",
    "st_history": "is_st",
}
REPORTS = {
    "financial_income": "operating_revenue net_profit net_profit_parent",
    "financial_balance": "total_assets total_liabilities inventory accounts_receivable",
    "financial_cashflow": "operating_cf investing_cf financing_cf",
    "fina_indicator": "roe netprofit_yoy",
}
# Factor inputs include raw statement fields from the consumer's mapping.
# Keep calculated factors and unverified aliases out of the source contract.
FACTOR_REPORTS = {
    "financial_income": (
        "adjusted_net_profit admin_expense asset_impairment_loss comprehensive_income "
        "credit_impairment_loss diluted_eps eps fair_value_change_income financial_expense "
        "income_tax_expense interest_expense interest_income invest_income net_profit "
        "net_profit_cut net_profit_parent net_profit_yoy non_operating_expense non_operating_income "
        "operate_net_income operating_cost operating_profit operating_revenue operating_revenue_yoy "
        "research_expense sale_expense total_operating_cost total_operating_revenue "
        "total_profit total_revenue"
    ),
    "financial_balance": (
        "accounts_payable accounts_receivable bonds_payable capital_reserve cash_equivalents "
        "contract_liabilities current_assets current_liabilities deferred_tax_assets "
        "deferred_tax_liabilities "
        "equity_parent fixed_assets goodwill intangible_assets inventory long_term_debt notes_receivable "
        "other_current_assets short_term_loan surplus_reserve total_assets total_current_assets "
        "total_current_liabilities total_equity total_liabilities total_non_current_assets "
        "total_non_current_liabilities total_shares undistributed_profit"
    ),
    "financial_cashflow": (
        "borrow_cash capex depreciation_amortization dividend_interest_cash employee_cash financing_cf "
        "free_cash_flow goods_sale_cash goods_service_cash investing_cf net_increase_cash operating_cf "
        "repay_debt_cash tax_cash"
    ),
    "fina_indicator": "roe or_yoy netprofit_yoy netprofit_cut_yoy profit_dedt inventory_turnover",
}
VALUATION = {"stock_valuation": "market_cap pb_ratio pe_ttm"}
SW = {"industry": "industry_l1 in_date out_date"}
HOLDERS = {
    "shareholder": "num_shareholders pub_date",
    "top10_float_shareholders": "holding_ratio pub_date",
}
EVENTS = {
    "repurchase": "repurchase_amount status",
    "performance_forecast": "period change_ratio_lower change_ratio_upper",
    "audit_opinion": "announce_date opinion_type",
    "equity_pledge": "pledge_ratio total_pledge_ratio",
    "shareholder_changes": "change_shares direction",
    "dragon_tiger_detail": "broker buy_amount sell_amount net_amount",
}
ETF = {"etf_hist": "open high low close volume amount adj_factor"}
ETF_EXTRA = {
    "index_daily": "close",
    "fund_nav": "nav ann_date",
    "etf_share_flow": "fd_share ann_date",
    "etf_nav_premium": "unit_nav premium_rate ann_date",
    "etf_option_iv_surface": "atm_iv pcr_oi pcr_vol",
    "currency_exchange_rate": "usd_cny",
    "bond_yield": "yield_cn_10y yield_us_10y",
    "index_valuation": "pe",
}
LEGACY = Profile(
    {
        **STOCKS,
        **SECURITIES,
        **LIMITS,
        "daily_basic": "circulating_shares_10k turnover_rate",
        "index_daily": "close",
        "industry": "industry_l1 industry_l2 industry_l3 in_date out_date",
    },
    {"adj_factor": "adj_factor"},
    "2016 起的旧 DuckDB 迁移需求",
    since=2016,
)
PROFILES = {
    "qsearch": Profile(
        ADJUSTED,
        {
            **INDEX,
            **SW,
            **REPORTS,
            **VALUATION,
            **LIMITS,
            "daily_basic": "pe_ttm pb total_mv circ_mv turnover_rate turnover_rate_f",
            "north_holdings": "holding_shares holding_ratio",
            "stock_info": "name industry list_date",
            "st_history": "is_st",
            "stock_suspend": "suspend_type",
            "finance_indicators": "roe",
            "news_sentiment_daily": "sentiment_mean",
            "stock_hot_rank": "hot_rank",
            "goodwill": "goodwill",
            "concept_member": "include_date",
            "chip_distribution": "winner_rate",
            "money_flow": "net_inflow",
            "margin_trading": "margin_balance",
            "dragon_tiger": "net_amount",
            "index_components": "date",
        },
        "监控从 2020 年起 / 指数池另需调入前一期成分",
        since=2020,
    ),
    "factor-compute": Profile(
        {**ADJUSTED, "stock_daily": STOCKS["stock_daily"] + " pre_close turnover_rate"},
        {
            **FACTOR_REPORTS,
            **INDEX,
            **SW,
            **EVENTS,
            **HOLDERS,
            **LIMITS,
            "stock_valuation": (
                "market_cap circulating_market_cap pb_ratio pe_ratio pe_ttm turnover_ratio dv_ttm "
                "dv_ratio pcf_ratio peg_ratio ps_ratio total_shares"
            ),
            "analyst_forecast": "forecast_year eps_mean num_analysts",
            "shareholder": "num_shareholders num_shareholders_change num_shareholders_change_pct pub_date",
            "top_shareholders": "holding_ratio pub_date",
            "stock_pledge_detail": "pledge_ratio total_shares_pledged",
            "index_daily_basic": "pe",
            "north_money": "north_net_inflow",
            "north_holdings": "holding_ratio holding_shares hold_amount",
            "money_flow": (
                "net_inflow net_inflow_pct large_net_inflow small_net_inflow super_large_net_inflow"
            ),
            "margin_trading": "margin_balance margin_buy margin_repay",
            "block_trade": "amount premium_rate trade_count volume",
            "dragon_tiger": "buy_amount sell_amount net_amount",
            "bond_yield": "yield_cn_10y yield_cn_spread_10_2 cn_gdp_yoy",
            "currency_exchange_rate": "usd_cny",
            "macro_series": "indicator value",
            "foreign_trade": "export_yoy import_yoy trade_balance",
            "institutional_research": "institution survey_date",
            "goodwill": "goodwill goodwill_impairment",
            "concept_member": "include_date",
            "broker_recommend": "broker month",
            "gold_price": "gold_price_cny gold_price_usd",
            "ah_premium": "premium_rate",
            "chip_distribution": "winner_rate",
            "commodity_futures_daily": "close open_interest",
            "convert_bond_hist": "close",
            "stock_news": "title",
            "news_sentiment_daily": (
                "sentiment_mean sentiment_std news_volume positive_ratio sentiment_zscore source_count"
            ),
            "restricted_release": "release_shares",
        },
        "按因子预热 / 财报与股东再前取 5 年 / 分析师 2 年",
        (
            "回购计划和公告身份",
            "预告更正和撤回状态",
            "分析师真实发布版本与双财年",
            "股东、跨境资金和指数等字段适配",
            "境内一年期国债、期货结算价与转债条款",
            "解禁公告时间",
            "外部 ESG 与文本模型输入",
        ),
    ),
    "short-alpha-admission": Profile(
        {
            **STOCKS,
            **INDEX,
            **LIMITS,
            "daily_basic": "pb circ_mv turnover_rate_f",
            "money_flow": "net_inflow net_mf_volume_shares",
            "option_stats": "pcr_volume",
        },
        {
            **SECURITIES,
            **HOLDERS,
            **ETF,
            **EVENTS,
            **REPORTS,
            "top_shareholders": "holding_ratio pub_date",
            "ah_premium": "premium_rate",
            "stock_valuation": "pb_ratio circulating_market_cap",
            "dragon_tiger": "buy_amount sell_amount net_amount",
            "finance_indicators": "roe net_profit_yoy",
            "industry": "industry_l2 in_date out_date",
            "fina_indicator": "roe_waa netprofit_yoy ocf_to_profit",
            "option_daily": "volume",
            "option_list": "underlying call_put",
            "fund_portfolio": "weight",
        },
        "组合从 2021 年起 / 刷新日历前看 21 天 / 逐策略取相应扩展",
        (
            "指数调整公告及可见时间",
            "美股 SPY 与 CBOE VIX 的开盘前可见版本",
            "龙虎榜事件身份、流通市值与机构标志",
            "SAA 端换手率单位、净额字段和股票池适配",
        ),
        since=2021,
    ),
    "market-risk-engine": Profile(
        {
            **CALENDAR,
            **INDEX,
            "stock_valuation": VALUATION["stock_valuation"] + " turnover_ratio dv_ttm",
            "stock_daily": "amount adjust close pre_close",
            "industry": "industry_l1 fetch_date",
            "fina_indicator": "roe netprofit_yoy",
        },
        {**LIMITS, "money_flow": "net_inflow", "analyst_forecast": "eps_mean"},
        "双池默认 509 个原始交易日 / 至少 433 个 / 财报、行业与权重另取 550 天",
        ("需核实独立历史修订及换手单位",),
        sessions=433,
    ),
    "strategy-builder": Profile(
        {"stock_daily": "close"},
        {**ETF, **SW, "index_daily": "close", "adj_factor": "adj_factor"},
        "默认预热 45 个自然日 / 按资产选择日线",
    ),
    "etf-strategy-admission": Profile(
        ETF,
        ETF_EXTRA,
        "按独立 ETF bundle 的目录与 known_at 验收",
        ("独立 instrument_master 与 bundle 清单", "境内国债曲线", "跨境日历和公司行为"),
    ),
    "etf-bundle-research": Profile(
        {"etf_hist": "high low close"},
        {},
        "按 ETF bundle 指定标的和历史范围",
        ("独立 bundle 的 known_at、标的目录与摘要",),
    ),
    "investment-platform": Profile(
        {},
        {
            **STOCKS,
            **REPORTS,
            **ETF,
            **ETF_EXTRA,
            **SW,
            "stock_announcement": "title",
            "convert_bond_hist": "close",
            "stock_minute": "close volume",
        },
        "研究后端按任务取数",
        ("股指期货合约与结算", "历史期权买卖报价", "港股公司行为与两市日历"),
    ),
    "legacy-forecast": LEGACY,
    "legacy-factors": LEGACY,
    "legacy-ensemble": Profile(
        {**ADJUSTED, **SW, "index_weight": "weight", "fina_indicator": "roe netprofit_yoy"},
        {},
        "中证 500 历史成分面板",
    ),
    "backtest": Profile(
        {**STOCKS, **INDEX, "stock_info": "name list_date"},
        {
            **ETF,
            **SW,
            "stock_minute": "close volume",
            "call_auction": "price volume",
            "north_money": "north_net_inflow",
            "money_flow": "net_inflow",
            "finance_indicators": "roe",
            "convert_bond_hist": "close",
            "option_daily": "close",
        },
        "按回测资产与频率取数",
        ("ETF 与 LOF 分钟行情", "LOF 日线"),
    ),
    "market-diagnostics": Profile(
        {"index_daily": "close", "market_spot": "close", "industry_daily": "close"},
        {"north_money": "north_net_inflow"},
        "市场诊断日行情与快照",
        ("供应商行业资金流排行",),
    ),
    "etf-pool": Profile(
        {"etf_hist": "close amount", "etf_list": "listing_date delist_date"},
        {},
        "ETF 上下市及每日成交额",
    ),
}


def projections(projects=None, datasets=None, *, required_only=False):
    projects = list(PROFILES) if projects is None else list(dict.fromkeys(projects))
    if not projects or set(projects) - PROFILES.keys():
        raise ValueError(f"Unknown or empty projects: {projects}")
    tables = {}
    consumers = {}
    for project in projects:
        profile = PROFILES[project]
        uses = {}
        for kind, needs in (("required", profile.required), ("optional", profile.optional)):
            if kind == "optional" and required_only:
                continue
            for name, projection in needs.items():
                if datasets is not None and name not in datasets:
                    continue
                contract = DEFAULT_CONTRACTS.get(name)
                # Optional event dates can be absent from historical shards.
                # Consumers asking for them explicitly still require evidence.
                identity = set(contract.storage_key) - set(contract.metadata.get("nullable_pk_cols", ()))
                fields = sorted(identity | set(projection.split()))
                contract.validate_columns(fields)
                uses[name] = {"kind": kind, "fields": fields}
                table = tables.setdefault(name, {"fields": [], "required": [], "optional": []})
                table["fields"] = sorted(set(table["fields"]) | set(fields))
                table[kind].append(project)
        if uses:
            consumers[project] = {"history": profile.history, "gaps": list(profile.gaps), "uses": uses}
    if not tables or (datasets and set(datasets) - tables.keys()):
        raise ValueError(f"No matching consumer demand for {sorted(set(datasets or []) - tables.keys())}")
    return consumers, tables
