"""Views of already collected, dated records. No synthetic dates or estimated holdings."""

import re

import numpy as np
import pandas as pd
import pyarrow.parquet as pq

from qdata.contracts import DEFAULT_CONTRACTS
from qdata.providers.tushare_etf import TushareETFProvider, match_option_underlying
from qdata.time_utils import parse_date_series
from scripts.fulla_coverage import files_for, read
from scripts.fulla_derived import recent
from scripts.fulla_option_events import DELISTINGS, SZSE_SESSION_DIGESTS, active_terms, verify_exchange_totals

STATEMENTS = {
    "balance_detailed": "financial_balance",
    "cashflow_detailed": "financial_cashflow",
    "income_detailed": "financial_income",
    "finance_indicators": "fina_indicator",
    "goodwill": "financial_balance",
}
OTHER = ("share_structure", "block_deal_summary", "option_stats", "etf_option_iv_surface")
OPTION_REBUILDS = {"option_stats_rebuild": "option_stats", "option_iv_rebuild": "etf_option_iv_surface"}


# Equivalent source fields only. Asset impairment includes non-goodwill
# losses and cannot populate goodwill_impairment. Read that item directly.
ALIASES = {
    "grossprofit_margin": "gross_profit_margin",
    "netprofit_margin": "net_profit_margin",
    "debt_to_assets": "debt_to_asset",
    "total_current_assets": "current_assets",
    "total_operating_cost": "total_cost",
    "long_term_equity_investment": "long_term_equity",
    "employee_benefits_payable": "employee_payable",
    "long_term_debt": "long_term_loan",
    "income_tax_expense": "income_tax",
    "capex": "fixed_asset_purchase",
    "dt_eps": "eps_diluted",
    "or_yoy": "operating_revenue_yoy",
    "op_yoy": "operating_profit_yoy",
    "netprofit_yoy": "net_profit_yoy",
    "profit_dedt": "net_profit_cut",
    "netprofit_cut_yoy": "net_profit_cut_yoy",
    "ar_turnover": "receivables_turnover",
    "assets_turnover": "total_asset_turnover",
}


def statement_view(source, name, end):
    source_name = STATEMENTS[name]
    cols = set(DEFAULT_CONTRACTS.get(name).field_names)
    aliases = {src: dst for src, dst in ALIASES.items() if dst in cols}
    needed = cols | set(aliases) | {"report_type"}
    parts = []
    for file in files_for(source, source_name):
        fields = pq.read_schema(file).names
        if not {"symbol", "report_date", "pub_date"} <= set(fields):
            continue
        data = pd.read_parquet(file, columns=[c for c in fields if c in needed])
        if source_name != "fina_indicator":
            if "report_type" not in data:
                continue
            data = data.loc[pd.to_numeric(data.report_type, errors="coerce") == 1]
        for key in ("pub_date", "report_date"):
            data[key] = parse_date_series(data[key], errors="coerce")
        parts.append(data.loc[data.pub_date.between(data.report_date, pd.Timestamp(end))])
    if not parts:
        return pd.DataFrame()
    data = pd.concat(parts, ignore_index=True)
    for old, new in aliases.items():
        if old in data:
            data[new] = data[new].fillna(data[old]) if new in data else data[old]
    if name == "goodwill":
        # A subsequent restatement must not replace an earlier filing.
        if "goodwill" not in data:
            return data.iloc[:0]
        data = data.dropna(subset=["goodwill"])
    return data[[c for c in data if c in cols]]


def sealed_view(source, name, frame):
    """Rolling jobs keep published observations. Only an audited rebuild may change them."""
    if frame.empty or not files_for(source, name):
        return frame
    keys = list(DEFAULT_CONTRACTS.get(name).storage_key)
    old = read(source, name, keys)
    old["date"] = parse_date_series(old.date)
    current = frame[keys].assign(date=parse_date_series(frame.date))
    sealed = pd.MultiIndex.from_frame(current).isin(pd.MultiIndex.from_frame(old))
    result = frame.loc[~sealed].copy()
    result.attrs["sealed_rows"] = int(sealed.sum())
    return result


def _reconciled_stats(source, start, stop, *, surface=False):
    from scripts.fulla_gaps import calendar, check_reference

    sessions = check_reference(source, start, stop)
    expected = set(calendar(source, start, stop))
    bars = recent(source, "option_daily", start, stop)
    if bars.empty or set(parse_date_series(bars.date).dt.strftime("%Y-%m-%d")) != expected:
        raise ValueError("Missing option sessions")
    info = read(source, "option_list")
    stats = aggregate_options(info, bars)
    if stats.attrs["coverage"]["missing_by_day"] or stats.date.nunique() != sessions:
        raise ValueError("Incomplete options cannot replace published PCRs")
    if info.ts_code.isin(DELISTINGS).any() and expected.intersection(SZSE_SESSION_DIGESTS):
        prior = recent(source, "option_stats", start, stop)
        if "exchange_open_interest" in prior:
            keys = ["underlying_code", "date"]
            prior["date"] = parse_date_series(prior.date, errors="raise")
            stats = stats.merge(
                prior[[*keys, "exchange_open_interest", "exchange_oi_source"]],
                on=keys,
                how="left",
                validate="1:1",
            )
        if verify_exchange_totals(stats, expected).get("szse_mismatches"):
            raise ValueError("Recomputed options differ from SZSE session totals")
    grouped = stats.groupby("date")
    actual = bars.groupby("date")
    for src, dst in (
        ("volume", "total_volume"),
        ("amount", "total_amount"),
        ("open_interest", "open_interest"),
    ):
        if not np.allclose(actual[src].sum(), grouped[dst].sum(), rtol=1e-10):
            raise ValueError("Option totals changed")
    if not np.array_equal(actual.size(), grouped.contract_count.sum()):
        raise ValueError("Option contract count changed")
    if not surface:
        return stats
    # Keep the historical surface on the same sealed contracts as PCR.
    used = info.loc[info.ts_code.isin(bars.ts_code)].rename(columns={"underlying": "opt_code"})
    inputs = bars.rename(columns={"date": "trade_date", "volume": "vol", "open_interest": "oi"})
    result = TushareETFProvider.option_surface_from_bars(used, inputs)
    keys = ["date", "underlying_code"]
    if result.empty:
        raise ValueError("No dated option surfaces")
    result["date"] = parse_date_series(result.date, errors="raise")
    if not pd.MultiIndex.from_frame(stats[keys]).difference(pd.MultiIndex.from_frame(result[keys])).empty:
        raise ValueError("Missing option surface for a dated underlying")
    return result


def rebuild_view(source, name, start, stop, observed):
    """Reproject selected periods in an isolated backfill, retaining all other rows."""
    from scripts.fulla_backfill import _enrich_quarterly, _table_schema, _write_by_year
    from scripts.fulla_panels import _metadata

    option = name in OPTION_REBUILDS
    if option:
        name = OPTION_REBUILDS[name]
    info = _metadata(source, name)
    schema = _table_schema(name)
    keys = DEFAULT_CONTRACTS.get(name).storage_key
    prior = read(source, name)
    if option:
        fresh = _reconciled_stats(source, start, stop, surface=name == "etf_option_iv_surface").assign(
            _source="option_daily+option_list"
        )
        date_col = "date"
        combined = fresh
        if not prior.empty:
            prior["date"] = parse_date_series(prior.date, errors="raise")
            mask = prior.date.between(pd.Timestamp(start), pd.Timestamp(stop))
            old = prior.loc[mask].set_index(list(keys))
            new = fresh.set_index(list(keys))
            if not old.index.is_unique or len(old.index.difference(new.index)):
                raise ValueError("Cannot discard an existing option identity")
            # Retain names and any non-derived legacy columns on the same key.
            for col in old.columns.difference(new.columns):
                new[col] = old[col].reindex(new.index)
            combined = pd.concat([prior.loc[~mask], new.reset_index()], ignore_index=True)
            info["recomputed_keys"] = len(old)
    else:
        fresh = statement_view(source, name, observed)
        date_col = "report_date"
        if not fresh.empty:
            fresh = fresh.loc[fresh.report_date.between(pd.Timestamp(start), pd.Timestamp(stop))]
        if fresh.empty:
            return {**info, "status": "empty"}
        fresh = fresh.assign(_source="fulla.view")
        metrics = tuple(c for c in schema if c not in (*keys, "_source"))
        combined, audit = _enrich_quarterly(
            prior,
            fresh,
            keys=keys,
            enrich_cols=metrics,
            schema=schema,
            observed=observed,
            name=name,
            review_root=source.parent / "disclosure_review",
        )
        info.update(audit)
        if audit["conflicting_rows_held"]:
            info["status"] = "partial"
        if combined.empty:
            return {**info, "status": "empty"}
        info["filled_values"] = int(
            combined.iloc[: len(prior)].reindex(columns=metrics).count().sum()
            - prior.reindex(columns=metrics).count().sum()
        )
    if len(combined) < len(prior):
        raise ValueError("Derived view lost history")
    replaced, path = _write_by_year(source, name, combined, date_col, schema)
    return {
        **info,
        "rows_after": len(combined),
        "added_rows": len(combined) - len(prior),
        "table_path": path,
        "replaced_files": replaced,
    }


def structure(values):
    values = values.dropna(subset=["total_shares", "circulating_shares"])
    total = values.total_shares
    free = values.circulating_shares
    if (total <= 0).any() or (free < 0).any() or (free > total * 1.0001).any():
        raise ValueError("invalid share structure")
    return pd.concat(
        [
            values[["symbol", "date"]]
            .rename(columns={"date": "fetch_date"})
            .assign(share_type=kind, share_count=amount, share_ratio=amount / total)
            for kind, amount in (("total", total), ("circulating", free))
        ],
        ignore_index=True,
    )


def block_summary(trades, prices):
    bars = prices[["date", "symbol", "close"]].rename(columns={"close": "market_close"})
    joined = trades.merge(bars, on=["date", "symbol"], validate="m:1", how="left")
    premium = joined.price.gt(joined.market_close)
    discount = joined.price.lt(joined.market_close)
    joined["premium_amount"] = joined.amount.where(premium, 0)
    joined["discount_amount"] = joined.amount.where(discount, 0)
    grouped = joined.groupby("date")
    out = (
        grouped[["amount", "premium_amount", "discount_amount"]]
        .sum()
        .rename(columns={"amount": "total_amount"})
    )
    valid = grouped.market_close.count().eq(grouped.size()) & out.total_amount.gt(0)
    for kind in ("premium", "discount"):
        out[kind + "_amount"] = out[kind + "_amount"].where(valid)
        out[kind + "_ratio"] = out[kind + "_amount"] / out.total_amount
    return out.reset_index()


def option_stats(source, start, end):
    info = read(source, "option_list")
    bars = recent(source, "option_daily", start, end)
    return sealed_view(source, "option_stats", aggregate_options(info, bars))


def aggregate_options(info, bars):
    """Reconcile actual bars with static contract terms during their effective interval."""
    info, bars = active_terms(info), bars.copy()
    bars["date"] = parse_date_series(bars.date, errors="raise")
    if bars.duplicated(["ts_code", "date"]).any() or bars[["ts_code", "date"]].isna().any().any():
        raise ValueError("option_daily: invalid or duplicate bar")
    info["underlying_code"] = [
        match_option_underlying(n, x, c)
        for n, x, c in zip(
            info.name.fillna(""),
            info.exchange.fillna(""),
            info.reindex(columns=["underlying"]).underlying,
            strict=True,
        )
    ]
    # Static terms may be observed after expiry. Never backdate the fetch_date
    # or resolve conflicting records by blindly taking the newest snapshot.
    terms = info[["ts_code", "exchange", "underlying_code", "call_put", "list_date", "expiry"]]
    terms = terms.dropna(subset=["ts_code", "list_date", "expiry"]).drop_duplicates()
    bars["_row"] = range(len(bars))
    # Legacy bars omit exchange. Fill only when all master observations agree.
    if "exchange" in bars and bars.exchange.isna().any():
        unique = terms[["ts_code", "exchange"]].dropna().drop_duplicates()
        known = unique.loc[~unique.ts_code.duplicated(keep=False)].set_index("ts_code").exchange
        bars["exchange"] = bars.exchange.fillna(bars.ts_code.map(known))
    on = ["ts_code", "exchange"] if "exchange" in bars else ["ts_code"]
    f = bars.merge(terms, on=on, how="left")
    f = f.loc[f.date.between(f.list_date, f.expiry)].drop_duplicates(["_row", "underlying_code", "call_put"])
    f = f.loc[~f.duplicated("_row", keep=False) & f.call_put.isin(["C", "P"])]
    f = f.dropna(subset=["underlying_code", "volume", "open_interest", "amount"])
    f = f.loc[f[["volume", "open_interest", "amount"]].ge(0).all(axis=1)]
    unmatched = bars.loc[~bars._row.isin(f._row)]
    missing = {day.date().isoformat(): len(group) for day, group in unmatched.groupby("date")}
    absent = {}
    absent_codes = set()
    for day, group in bars.groupby("date"):
        active = terms.loc[(terms.list_date <= day) & (terms.expiry >= day), "ts_code"]
        absent_today = set(active) - set(group.ts_code)
        absent_codes.update(absent_today)
        count = len(absent_today)
        if count:
            stamp = day.date().isoformat()
            absent[stamp] = count
            missing[stamp] = missing.get(stamp, 0) + count
    # Do not write biased PCRs for incomplete days. They can be retried.
    f = f.loc[~f.date.isin(pd.to_datetime(list(missing)))].copy()
    f["call_volume"] = f.volume.where(f.call_put.eq("C"), 0.0)
    f["put_volume"] = f.volume.where(f.call_put.eq("P"), 0.0)
    stats = f.groupby(["date", "underlying_code"], as_index=False).agg(
        contract_count=("ts_code", "nunique"),
        total_volume=("volume", "sum"),
        total_amount=("amount", "sum"),
        open_interest=("open_interest", "sum"),
        call_volume=("call_volume", "sum"),
        put_volume=("put_volume", "sum"),
    )
    stats["pcr_volume"] = stats.put_volume / stats.call_volume.where(stats.call_volume.gt(0))
    stats.attrs["coverage"] = {
        "missing_codes": sorted(unmatched.ts_code.unique().tolist())[:50],
        "unmatched_rows": len(unmatched),
        "missing_by_day": missing,
        "absent_bars_by_day": absent,
        "absent_contracts": len(absent_codes),
        # A missing bar and a bar with no master record need different repairs.
        # Expose only exchange identifiers, never raw provider responses.
        "absent_codes": sorted(
            c for c in absent_codes if isinstance(c, str) and re.fullmatch(r"[0-9]{8}\.(?:SH|SZ)", c)
        )[:50],
        "raw_rows": len(bars),
    }
    return stats


def new_surfaces(source, start, end):
    """Refresh missing sessions only. Explicit rebuilds recheck every archived contract."""
    from datetime import date

    from scripts.fulla_gaps import calendar

    name = "etf_option_iv_surface"
    previous = read(source, name, ["date"])
    sealed = parse_date_series(previous.date, errors="raise").dt.strftime("%Y-%m-%d")
    days = calendar(source, start, end)
    stored = set(sealed)
    groups = []
    pending = []
    for day in days:
        if day not in stored:
            pending.append(date.fromisoformat(day))
        elif pending:
            groups.append(pending)
            pending = []
    if pending:
        groups.append(pending)
    from qdata.providers.tushare_etf import MissingDatedTerms

    parts, evidence = [], {}
    for group in groups:
        try:
            part = _reconciled_stats(source, group[0], group[-1], surface=True)
        except MissingDatedTerms:
            # The first master snapshot may be collected after midnight.
            # Use only dated exchange records matching every sealed quote.
            from scripts.fulla_option_evidence import dated_surfaces

            part, hashes = dated_surfaces(source, group)
            evidence.update(hashes)
        parts.append(part)
    result = pd.concat(parts, ignore_index=True) if parts else pd.DataFrame()
    if evidence:
        result.attrs["evidence_sha256"] = evidence
    result.attrs["sealed_rows"] = int(sealed.isin(days).sum())
    return result


def derive_more(source, name, start, end):
    if name in STATEMENTS:
        return statement_view(source, name, end)
    if name == "share_structure":
        return structure(recent(source, "stock_valuation", start, end))
    if name == "etf_option_iv_surface":
        return new_surfaces(source, start, end)
    if name == "option_stats":
        return option_stats(source, start, end)
    if name == "block_deal_summary":
        return block_summary(
            recent(source, "block_trade", start, end), recent(source, "stock_daily", start, end)
        )
    raise KeyError(name)


def institutional_funds(source, end):
    """Disclosed fund positions only. Preserve the actual announcement and observation dates."""
    data = read(source, "fund_portfolio")
    if data.empty:
        return data
    announced = pd.to_datetime(data.ann_date, errors="coerce")
    period = pd.to_datetime(data.date, errors="coerce")
    included = announced.between(period, pd.Timestamp(end)) & data.shares.notna()
    return data.loc[included].rename(
        columns={"fund_code": "institution_code", "shares": "holding_shares", "date": "report_date"}
    )
