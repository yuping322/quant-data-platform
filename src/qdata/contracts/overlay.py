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
            "description": "Turnover against free float, as a fraction (0.05 means 5%)",
        },
        "adjust": {
            "enum": ("none", "qfq", "hfq"),
            "description": "Physical adjustment of the stored row; canonical rows are 'none'",
        },
    },
    "stock_valuation": {
        "symbol": {"description": "Exchange-local instrument code as published by the source"},
        "date": {"description": "Valuation as of this trading day"},
        "pub_date": {"description": "When the source made this valuation observable"},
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
}

# Datasets whose values are restated after first disclosure.  Reading one of
# these without a knowledge_time silently mixes revisions, so the contract makes
# the caller say what they meant.
RESTATABLE = frozenset(
    {
        "financial_income", "financial_balance", "financial_cashflow", "finance_indicators",
        "fina_indicator", "performance_forecast", "analyst_forecast", "analyst_report",
        "stock_valuation", "stock_pledge_detail",
    }
)

# Datasets where a knowledge_time is meaningful but revisions are not expected.
PIT_OPTIONAL = frozenset({"stock_announcement", "stock_news", "financial_news", "news_event"})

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
    if available and available == business:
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
        available_at_field=available,
        published_at_field=contract.time_semantics.published_at_field or available,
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
