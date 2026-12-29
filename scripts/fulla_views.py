"""Views of already collected, dated records. No synthetic dates or estimated holdings."""

import re

import pandas as pd

from qdata.contracts import DEFAULT_CONTRACTS
from qdata.providers.tushare_etf import match_option_underlying
from scripts.fulla_coverage import files_for, read
from scripts.fulla_derived import recent

STATEMENTS = {
    "balance_detailed": "financial_balance",
    "cashflow_detailed": "financial_cashflow",
    "income_detailed": "financial_income",
    "finance_indicators": "fina_indicator",
    "goodwill": "financial_balance",
}
OTHER = ("share_structure", "block_deal_summary", "option_stats")


def statement_view(source, name, end):
    source_name = STATEMENTS[name]
    cols = list(DEFAULT_CONTRACTS.get(name).field_names)
    parts = []
    import pyarrow.parquet as pq

    for file in files_for(source, source_name):
        fields = pq.ParquetFile(file).schema_arrow.names
        data = pd.read_parquet(
            file,
            columns=[
                c
                for c in fields
                if c in cols
                or c
                in (
                    "report_type",
                    "pub_date",
                    "grossprofit_margin",
                    "netprofit_margin",
                    "debt_to_assets",
                    "total_current_assets",
                    "total_operating_cost",
                )
            ],
        )
        if source_name != "fina_indicator":
            if "report_type" not in data:
                continue
            data = data.loc[pd.to_numeric(data.report_type, errors="coerce") == 1]
        parts.append(data)
    if not parts:
        return pd.DataFrame()
    data = pd.concat(parts, ignore_index=True)
    for key in ("pub_date", "report_date"):
        data[key] = pd.to_datetime(data[key].astype("string"), format="mixed", errors="coerce")
    data = data[data.pub_date.dt.date.le(end) & data.report_date.notna()].copy()
    for old, new in {
        "grossprofit_margin": "gross_profit_margin",
        "netprofit_margin": "net_profit_margin",
        "debt_to_assets": "debt_to_asset",
        "total_current_assets": "current_assets",
        "total_operating_cost": "total_cost",
    }.items():
        if old in data and new in cols:
            data[new] = data[new].fillna(data[old]) if new in data else data[old]
    if name == "goodwill":
        data = data.dropna(subset=["goodwill"]).sort_values("pub_date")
        earliest = data.groupby(["symbol", "report_date"]).pub_date.transform("min")
        data = data.loc[data.pub_date.eq(earliest)]
    return data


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
    return aggregate_options(info, bars)


def _underlying(name, exchange, code):
    # A quoted ETF identifier is unambiguous. A contract series code is not an ETF identifier.
    suffix = {"SSE": "SH", "SZSE": "SZ", "SH": "SH", "SZ": "SZ"}.get(exchange)
    match = re.fullmatch(r"(?:OP)?([15]\d{5})(?:\.(SH|SZ))?", str(code).strip())
    if match and suffix:
        expected = "SH" if match[1].startswith("5") else "SZ"
        if suffix != expected or (match[2] and match[2] != suffix):
            return None
        return f"{match[1]}.{suffix}"
    # Several distinct products include 50ETF in their abbreviated names.
    # Avoid treating a STAR 50 product as the generic SSE 50 ETF.
    if "科创" in name:
        return None
    return match_option_underlying(name, exchange)


def aggregate_options(info, bars):
    """Reconcile actual bars with static contract terms during their effective interval."""
    info, bars = info.copy(), bars.copy()
    bars["date"] = pd.to_datetime(bars.date)
    if bars.duplicated(["ts_code", "date"]).any() or bars[["ts_code", "date"]].isna().any().any():
        raise ValueError("option_daily: invalid or duplicate bar")
    for col in ("list_date", "delist_date", "maturity_date"):
        info[col] = pd.to_datetime(info.get(col, pd.Series(pd.NaT, index=info.index)), errors="coerce")
    info["expiry"] = info[["delist_date", "maturity_date"]].min(axis=1)
    info["underlying_code"] = [
        _underlying(n, x, c)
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
    on = ["ts_code", "exchange"] if "exchange" in bars else ["ts_code"]
    f = bars.merge(terms, on=on, how="left")
    f = f.loc[f.date.between(f.list_date, f.expiry)].drop_duplicates(["_row", "underlying_code", "call_put"])
    f = f.loc[~f.duplicated("_row", keep=False) & f.call_put.isin(["C", "P"])]
    f = f.dropna(subset=["underlying_code", "volume", "open_interest", "amount"])
    f = f.loc[f[["volume", "open_interest", "amount"]].ge(0).all(axis=1)]
    unmatched = bars.loc[~bars._row.isin(f._row)]
    missing = {day.date().isoformat(): len(group) for day, group in unmatched.groupby("date")}
    absent = {}
    for day, group in bars.groupby("date"):
        active = terms.loc[(terms.list_date <= day) & (terms.expiry >= day), "ts_code"]
        count = len(set(active) - set(group.ts_code))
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
        "raw_rows": len(bars),
    }
    return stats


def derive_more(source, name, start, end):
    if name in STATEMENTS:
        return statement_view(source, name, end)
    if name == "share_structure":
        return structure(recent(source, "stock_valuation", start, end))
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
