"""Curated contract metadata for the core datasets.

The 107 legacy tables are projected into contracts mechanically, which gets the
shape right but says nothing about *meaning*: a float column called ``volume``
could be shares or lots, and ``market_cap`` could be yuan or 万元.  This module
is where that meaning is stated by hand for the datasets the platform actually
governs, and it is the only thing that makes a cross-source unit mismatch
detectable instead of invisible.

Everything here is additive: it annotates a projected contract, it never
invents a field the underlying table does not have.
"""
from __future__ import annotations

from dataclasses import replace
from typing import Any, Literal

from .models import AdjustmentPolicy, DatasetContract, QualityPolicy

CNY = "CNY"
SHAREHOLDER_DISCLOSURES = frozenset({"shareholder", "top_shareholders", "top10_float_shareholders"})

# dataset -> field -> annotations applied on top of the projected contract.
FIELD_METADATA: dict[str, dict[str, dict[str, Any]]] = {
    "stock_daily": {
        "symbol": {"description": "Exchange-local instrument code as published by the source"},
        "date": {"description": "Trading day the bar closed on"},
        "open": {"unit": "price", "currency": CNY, "description": "Unadjusted opening price"},
        "high": {"unit": "price", "currency": CNY, "description": "Unadjusted intraday high"},
        "low": {"unit": "price", "currency": CNY, "description": "Unadjusted intraday low"},
        "close": {"unit": "price", "currency": CNY, "description": "Unadjusted closing price"},
        "pre_close": {"unit": "price", "currency": CNY, "description": "Previous close, unadjusted"},
        "change": {"unit": "price", "currency": CNY, "description": "close - pre_close"},
        "change_pct": {"unit": "percent", "description": "Daily return in percent, not a fraction"},
        "amplitude": {"unit": "percent", "description": "(high - low) / pre_close in percent"},
        "volume": {"unit": "shares", "description": "Traded shares, not lots"},
        "amount": {"unit": "currency", "currency": CNY, "description": "Traded turnover in yuan"},
        "turnover_rate": {
            "unit": "ratio",
            "description": "Ordinary turnover, as a fraction (0.05 means 5%)",
        },
        "adjust": {
            "enum": ("none", "qfq", "hfq"),
            "description": "Physical adjustment of the stored row; canonical rows are 'none'",
        },
    },
    "option_stats": {
        "open_interest": {"unit": "contracts", "description": "FullA sum of per-contract reported OI"},
        "exchange_open_interest": {"unit": "contracts", "description": "Separately published exchange total"},
        "exchange_oi_source": {"description": "Source of the verified exchange aggregate"},
    },
    "daily_basic": {
        "turnover_rate": {"unit": "ratio", "description": "Ordinary turnover as a fraction"},
        "turnover_rate_f": {"unit": "ratio", "description": "Free-float turnover as a fraction"},
        "circ_mv": {"unit": "10k_CNY", "currency": CNY, "description": "Circulating market cap in 万元"},
        "total_mv": {"unit": "10k_CNY", "currency": CNY, "description": "Total market cap in 万元"},
        "total_share": {"unit": "10k_shares", "description": "Total shares outstanding in 万股"},
        "circulating_shares_10k": {
            "unit": "10k_shares",
            "description": "Circulating shares in 万股",
            "aliases": ("circulating_shares",),
        },
        "free_share": {"unit": "10k_shares", "description": "Free-float shares in 万股"},
        "pb": {"unit": "ratio", "description": "Price / book"},
    },
    "stock_valuation": {
        "symbol": {"description": "Exchange-local instrument code as published by the source"},
        "date": {"description": "Valuation as of this trading day"},
        "pub_date": {"description": "End-of-day valuation date, not a source publication timestamp"},
        "pe_ratio": {"unit": "ratio", "description": "Price / earnings, static"},
        "pe_ttm": {"unit": "ratio", "description": "Price / trailing twelve month earnings"},
        "pb_ratio": {"unit": "ratio", "description": "Price / book"},
        "ps_ratio": {"unit": "ratio", "description": "Price / sales"},
        "pcf_ratio": {"unit": "ratio", "description": "Price / cash flow"},
        "peg_ratio": {"unit": "ratio", "description": "PE divided by earnings growth"},
        "market_cap": {
            "unit": "currency", "currency": CNY,
            "description": "Total market capitalisation in yuan",
        },
        "circulating_market_cap": {
            "unit": "currency", "currency": CNY,
            "description": "Free-float capitalisation in yuan",
        },
        "total_shares": {"unit": "shares", "description": "Total shares outstanding"},
        "circulating_shares": {"unit": "shares", "description": "Free-float shares"},
        "dv_ratio": {"unit": "percent", "description": "Dividend yield, static, in percent"},
        "dv_ttm": {"unit": "percent", "description": "Dividend yield, trailing twelve months, in percent"},
        "turnover_ratio": {
            "unit": "ratio",
            "description": "Turnover ratio as a fraction (0.05 means 5%)",
        },
    },
    "adj_factor": {
        "symbol": {"description": "Exchange-local instrument code as published by the source"},
        "date": {"description": "Trading day the factor applies to"},
        "adj_factor": {
            "unit": "factor",
            "description": "Cumulative adjustment factor; ratios against an anchor day give qfq/hfq",
        },
    },
    "trading_calendar": {
        "date": {"description": "Calendar day"},
        "is_trading_day": {"description": "True when the exchange traded on this day"},
        "fetch_date": {"description": "When this calendar revision was observed"},
    },
    "financial_income": {
        "report_date": {"description": "Period end the statement covers"},
        "pub_date": {"description": "Disclosure date; the earliest a researcher could have known this"},
        "total_revenue": {"unit": "currency", "currency": CNY, "description": "Total revenue for the period"},
        "operating_revenue": {"unit": "currency", "currency": CNY, "description": "Revenue from operations"},
        "net_profit": {"unit": "currency", "currency": CNY, "description": "Net profit for the period"},
        "net_profit_parent": {
            "unit": "currency", "currency": CNY,
            "description": "Net profit attributable to the parent",
        },
        "eps": {"unit": "currency_per_share", "currency": CNY, "description": "Basic earnings per share"},
        "diluted_eps": {
            "unit": "currency_per_share", "currency": CNY,
            "description": "Diluted earnings per share",
        },
    },
    "financial_balance": {
        "symbol": {"description": "Exchange-local instrument code"},
        "report_date": {"description": "Period end the balance sheet covers"},
        "pub_date": {"description": "Disclosure date; earliest observable time"},
        "total_assets": {"unit": "currency", "currency": CNY, "description": "Total assets"},
        "total_liabilities": {"unit": "currency", "currency": CNY, "description": "Total liabilities"},
        "total_equity": {"unit": "currency", "currency": CNY, "description": "Total shareholders equity"},
        "equity_parent": {
            "unit": "currency", "currency": CNY,
            "description": "Equity attributable to parent company",
        },
        "cash_equivalents": {
            "unit": "currency", "currency": CNY, "description": "Cash and cash equivalents",
        },
        "accounts_receivable": {
            "unit": "currency", "currency": CNY, "description": "Accounts receivable",
        },
        "inventory": {"unit": "currency", "currency": CNY, "description": "Inventory"},
        "goodwill": {"unit": "currency", "currency": CNY, "description": "Goodwill"},
        "total_shares": {"unit": "shares", "description": "Total shares outstanding"},
    },
    "financial_cashflow": {
        "symbol": {"description": "Exchange-local instrument code"},
        "report_date": {"description": "Period end the cashflow statement covers"},
        "pub_date": {"description": "Disclosure date; earliest observable time"},
        "operating_cf": {
            "unit": "currency", "currency": CNY, "description": "Net operating cash flow",
        },
        "investing_cf": {
            "unit": "currency", "currency": CNY, "description": "Net investing cash flow",
        },
        "financing_cf": {
            "unit": "currency", "currency": CNY, "description": "Net financing cash flow",
        },
        "free_cash_flow": {
            "unit": "currency", "currency": CNY, "description": "Free cash flow",
        },
        "capex": {"unit": "currency", "currency": CNY, "description": "Capital expenditure"},
        "cash_and_equivalents_end": {
            "unit": "currency", "currency": CNY,
            "description": "Ending cash and cash equivalents",
        },
    },
    "fina_indicator": {
        "symbol": {"description": "Exchange-local instrument code"},
        "report_date": {"description": "Period end the indicator covers"},
        "pub_date": {"description": "Disclosure date; earliest observable time"},
        "eps": {"unit": "currency_per_share", "currency": CNY, "description": "Earnings per share"},
        "bps": {"unit": "currency_per_share", "currency": CNY, "description": "Book value per share"},
        "roe": {"unit": "percent", "description": "Return on equity in percent"},
        "roe_waa": {"unit": "percent", "description": "Weighted average return on equity in percent"},
        "roa": {"unit": "percent", "description": "Return on assets in percent"},
        "grossprofit_margin": {"unit": "percent", "description": "Gross profit margin in percent"},
        "netprofit_margin": {"unit": "percent", "description": "Net profit margin in percent"},
        "debt_to_assets": {"unit": "percent", "description": "Debt to total assets ratio in percent"},
        "dt_eps": {
            "unit": "currency_per_share",
            "currency": CNY,
            "description": "Diluted earnings per share",
        },
        "profit_dedt": {
            "unit": "currency",
            "currency": CNY,
            "description": "Net profit deducting non-recurring items",
        },
        "ocf_to_profit": {
            "unit": "percent",
            "description": "Operating cash flow to net profit ratio in percent",
        },
        "free_cash_flow": {"unit": "currency", "currency": CNY, "description": "Free cash flow"},
    },
    "money_flow": {
        "symbol": {"description": "Exchange-local instrument code"},
        "date": {"description": "Trading day"},
        "net_inflow": {"unit": "currency", "currency": CNY, "description": "Total net inflow in yuan"},
        "net_mf_volume_shares": {
            "unit": "shares",
            "description": "Signed net inflow volume reported by the provider, in shares",
        },
        "super_large_net_inflow": {
            "unit": "currency", "currency": CNY, "description": "Super-large order net inflow",
        },
        "large_net_inflow": {
            "unit": "currency", "currency": CNY, "description": "Large order net inflow",
        },
        "medium_net_inflow": {
            "unit": "currency", "currency": CNY, "description": "Medium order net inflow",
        },
        "small_net_inflow": {
            "unit": "currency", "currency": CNY, "description": "Small order net inflow",
        },
        "net_inflow_pct": {"unit": "percent", "description": "Net inflow ratio in percent"},
    },
    "stk_limit_price": {
        "symbol": {"description": "Exchange-local instrument code"},
        "date": {"description": "Trading day"},
        "limit_up_price": {"unit": "price", "currency": CNY, "description": "Daily upper price limit"},
        "limit_down_price": {"unit": "price", "currency": CNY, "description": "Daily lower price limit"},
    },
    "index_daily": {
        "index_code": {"description": "Exchange-local index code"},
        "date": {"description": "Trading day"},
        "open": {"unit": "points", "description": "Index opening level in points"},
        "high": {"unit": "points", "description": "Index intraday high in points"},
        "low": {"unit": "points", "description": "Index intraday low in points"},
        "close": {"unit": "points", "description": "Index closing level in points"},
        "volume": {"unit": "shares", "description": "Traded volume"},
        "amount": {"unit": "currency", "currency": CNY, "description": "Turnover in yuan"},
    },
    "etf_hist": {
        "etf_code": {"description": "Exchange-local ETF code"},
        "date": {"description": "Trading day"},
        "open": {"unit": "price", "currency": CNY, "description": "Opening price"},
        "high": {"unit": "price", "currency": CNY, "description": "Intraday high"},
        "low": {"unit": "price", "currency": CNY, "description": "Intraday low"},
        "close": {"unit": "price", "currency": CNY, "description": "Closing price"},
        "volume": {"unit": "shares", "description": "Traded shares, not lots"},
        "amount": {"unit": "currency", "currency": CNY, "description": "Turnover in yuan"},
    },
    "etf_list": {
        "delist_date": {"description": "Exchange delisting date if provided, distinct from maturity"},
    },
    **{
        table: {
            "holding_ratio": {"unit": "ratio", "description": "Holder fraction of outstanding shares"},
            "pledge_ratio": {"unit": "ratio", "description": "Pledged fraction of outstanding shares"},
            "holding_shares": {"unit": "shares", "description": "Shares held by this shareholder"},
            "total_shares_pledged": {"unit": "shares", "description": "Total shares pledged by this holder"},
        }
        for table in ("equity_pledge", "stock_pledge_detail")
    },
    "audit_opinion": {
        "announce_date": {"aliases": ("ann_date",), "description": "Audit disclosure date"},
    },
    "analyst_forecast": {
        "report_date": {"description": "FullA observation date, not an analyst publication time"},
        "forecast_year": {"description": "Fiscal year to which the EPS estimate applies"},
    },
    **{
        table: {
            "report_date": {"description": "Date to which the shareholder observation refers"},
            "pub_date": {"description": "Actual disclosure date, without an intraday timestamp"},
        }
        for table in sorted(SHAREHOLDER_DISCLOSURES)
    },
    "margin_trading": {
        "symbol": {"description": "Exchange-local instrument code"},
        "date": {"description": "Trading day"},
        "margin_balance": {"unit": "currency", "currency": CNY, "description": "Margin financing balance"},
        "margin_buy": {"unit": "currency", "currency": CNY, "description": "Margin buy amount"},
        "margin_repay": {"unit": "currency", "currency": CNY, "description": "Margin repayment amount"},
        "short_balance": {"unit": "currency", "currency": CNY, "description": "Short selling balance"},
        "short_sell": {"unit": "shares", "description": "Short selling volume"},
    },
    "block_trade": {
        "date": {"description": "Trading day"},
        "symbol": {"description": "Exchange-local instrument code"},
        "price": {"unit": "price", "currency": CNY, "description": "Block trade execution price"},
        "close": {"unit": "price", "currency": CNY, "description": "Closing price on trading day"},
        "volume": {"unit": "shares", "description": "Block trade shares"},
        "amount": {"unit": "currency", "currency": CNY, "description": "Block trade turnover in yuan"},
        "premium_rate": {"unit": "percent", "description": "Premium/discount versus close in percent"},
    },
    "dragon_tiger": {
        "date": {"description": "Trading day"},
        "symbol": {"description": "Exchange-local instrument code"},
        "buy_amount": {"unit": "currency", "currency": CNY, "description": "Total LHB buy amount"},
        "sell_amount": {"unit": "currency", "currency": CNY, "description": "Total LHB sell amount"},
        "net_amount": {"unit": "currency", "currency": CNY, "description": "Net LHB amount"},
    },
    "north_money": {
        "date": {"description": "Trading day"},
        "net_inflow": {"unit": "currency", "currency": CNY, "description": "Net flow in yuan"},
        "sh_north_net_inflow": {"unit": "currency", "currency": CNY, "description": "SH Stock Connect net"},
        "sz_north_net_inflow": {"unit": "currency", "currency": CNY, "description": "SZ Stock Connect net"},
        "north_net_inflow": {"unit": "currency", "currency": CNY, "description": "Total Northbound net"},
        "south_net_inflow": {"unit": "currency", "currency": CNY, "description": "Total Southbound net"},
    },
    "north_holdings": {
        "symbol": {"description": "Exchange-local instrument code"},
        "date": {"description": "Trading day"},
        "holding_shares": {"unit": "shares", "description": "Shares held via Stock Connect"},
        "holding_ratio": {"unit": "percent", "description": "Holding percentage of free float"},
        "hold_amount": {"unit": "currency", "currency": CNY, "description": "Market value held in yuan"},
    },
    "stock_info": {
        "symbol": {"description": "Exchange-local instrument code"},
        "name": {"description": "Security short name"},
        "industry": {"description": "Primary industry classification"},
        "list_date": {"description": "Exchange listing date"},
        "delist_date": {"description": "Exchange delisting date if delisted"},
        "fetch_date": {"description": "Snapshot observation date"},
    },
    "industry": {
        "symbol": {"description": "Exchange-local instrument code"},
        "industry_l1": {"description": "Level-1 industry classification"},
        "industry_l2": {"description": "Level-2 industry classification"},
        "industry_l3": {"description": "Level-3 industry classification"},
        "in_date": {"description": "Effective entry date into industry classification"},
        "out_date": {"description": "Effective exit date from industry classification if superseded"},
        "is_new": {"description": "Whether this membership record is the current classification (Y/N)"},
        "fetch_date": {"description": "Snapshot observation date"},
    },
    "st_history": {
        "symbol": {"description": "Exchange-local instrument code"},
        "date": {"description": "Trading day"},
        "st_type": {"description": "Special treatment label (ST, *ST, etc.)"},
        "is_st": {"description": "Whether security carried ST status on date"},
    },
}

# Datasets whose values are restated after first disclosure.  Reading one of
# these without a knowledge_time silently mixes revisions, so the contract makes
# the caller say what they meant.
RESTATABLE = frozenset(
    {
        "financial_income", "financial_balance", "financial_cashflow", "finance_indicators",
        "income_detailed", "balance_detailed", "cashflow_detailed",
        "fina_indicator", "performance_forecast", "analyst_report", "goodwill",
        "stock_valuation", "stock_pledge_detail", "fund_portfolio",
    }
)

# Datasets where a knowledge_time is meaningful but revisions are not expected.
# Analyst estimates are dated observations, without source publication timestamps.
# They must never be backdated to the fiscal period of the estimate.
PIT_OPTIONAL = frozenset({"analyst_forecast"})

QUALITY_OVERRIDES: dict[str, QualityPolicy] = {
    # A trading day either has the whole market or it is not publishable.
    "stock_daily": QualityPolicy(required_coverage=0.999, max_row_change=0.5),
    "adj_factor": QualityPolicy(required_coverage=0.999, max_row_change=0.5),
    "trading_calendar": QualityPolicy(required_coverage=1.0, max_row_change=2.0),
}

AVAILABLE_AT_CANDIDATES = ("available_at", "pub_date", "published_at", "announce_date", "ann_date")


def apply_overlay(contract: DatasetContract) -> DatasetContract:
    """Return the contract enriched with curated semantics."""
    annotations = FIELD_METADATA.get(contract.name, {})
    fields = tuple(
        replace(f, **annotations[f.name]) if f.name in annotations else f for f in contract.fields
    )
    names = {f.name for f in fields}

    available = next((c for c in AVAILABLE_AT_CANDIDATES if c in names), None)
    business = contract.time_semantics.business_time_field
    if contract.name in PIT_OPTIONAL:
        business = None
        available = "report_date"
    elif available and available == business:
        # A single column cannot be both the business period and the moment it
        # became knowable; treating it as both is how look-ahead creeps in.
        available = None

    policy: Literal["required", "optional", "not_applicable"]
    if available and contract.name in RESTATABLE:
        policy = "required"
    elif available:
        policy = "optional"
    else:
        policy = "not_applicable"

    time_semantics = replace(
        contract.time_semantics,
        # Event windows are indexed by the disclosure date itself. Retain
        # availability as well so knowledge_time still bounds visible events.
        business_time_field=business,
        available_at_field=available,
        published_at_field=None if contract.name in PIT_OPTIONAL else (
            contract.time_semantics.published_at_field or available
        ),
        pit_policy=policy,
    )
    quality = QUALITY_OVERRIDES.get(contract.name, contract.quality_policy)
    adjustment = contract.adjustment_policy
    if contract.name in ("stock_daily", "etf_hist"):
        adjustment = AdjustmentPolicy(
            supported=("none", "qfq", "hfq"),
            factor_dataset="adj_factor",
            adjusted_fields=tuple(
                f for f in ("open", "high", "low", "close", "pre_close") if f in names
            ),
        )
    return replace(
        contract,
        fields=fields,
        time_semantics=time_semantics,
        quality_policy=quality,
        adjustment_policy=adjustment,
    )


def documented_field_ratio(contracts: tuple[DatasetContract, ...]) -> float:
    """Share of fields across curated datasets that carry a description."""
    curated = [c for c in contracts if c.name in FIELD_METADATA]
    total = sum(len(c.fields) for c in curated)
    if not total:
        return 0.0
    described = sum(1 for c in curated for f in c.fields if f.description)
    return described / total


__all__ = [
    "AVAILABLE_AT_CANDIDATES",
    "FIELD_METADATA",
    "PIT_OPTIONAL",
    "QUALITY_OVERRIDES",
    "RESTATABLE",
    "apply_overlay",
    "documented_field_ratio",
]
