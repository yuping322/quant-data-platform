"""Verify ambiguous bulk disclosures against separately paged company filings."""

from __future__ import annotations

from types import SimpleNamespace

import pandas as pd

from qdata.providers._disclosures import resolve_revisions
from qdata.providers._free_utils import is_valid_secucode
from qdata.providers.tushare import (
    FINA_FIELDS,
    _normalize_fina_indicator,
    _normalize_financial_balance,
    _normalize_financial_cashflow,
    _normalize_financial_income,
)
from scripts.fulla_coverage import keys_for
from scripts.fulla_prefetch import ordered_pages

_COMPANY = {
    "financial_balance": ("balancesheet", _normalize_financial_balance),
    "financial_income": ("income", _normalize_financial_income),
    "financial_cashflow": ("cashflow", _normalize_financial_cashflow),
    "fina_indicator": ("fina_indicator", _normalize_fina_indicator),
}


def _witness(raw, normalize, keys, group):
    """Require the exact PIT identity and one complete, uncontested company row."""
    if raw.empty or not {"ts_code", "end_date", "update_flag"} <= set(raw):
        return None
    if "report_type" in keys and (
        "report_type" not in raw
        or not raw.report_type.astype("string").str.strip().str.fullmatch(r"\d+(?:\.0+)?", na=False).all()
    ):
        return None
    if not raw.ts_code.eq(group.symbol.iloc[0]).fillna(False).all():
        return None
    direct = normalize(raw).assign(_revision_flag=raw.update_flag)
    same = keys_for(direct, keys).isin(keys_for(group, keys))
    if not same.any():
        return None
    # A malformed actual publication date must not silently fall back to ann_date.
    if "f_ann_date" in raw:
        actual = raw.loc[same, "f_ann_date"].dropna().astype("string").str.strip()
        pd.to_datetime(actual.loc[actual.ne("")], format="mixed", errors="raise")
    direct = direct.loc[same]
    flags = pd.to_numeric(direct._revision_flag, errors="coerce")
    if not flags.isin([0, 1]).all():
        return None
    if "_revision_flag" in group and flags.max() != pd.to_numeric(group._revision_flag).max():
        return None
    direct, pending, _ = resolve_revisions(direct, keys)
    if len(direct) != 1 or not pending.empty:
        return None
    metrics = [c for c in group if c not in (*keys, "_source", "_revision_flag") and group[c].notna().any()]
    if not metrics or not set(metrics) <= set(direct) or direct[metrics].isna().any().any():
        return None
    same_values = group[metrics].eq(direct.iloc[0][metrics], axis="columns").fillna(False)
    # Never build a new row by splicing VIP copies. Either the actual filing
    # matches all reported cells or it reproduces exactly one complete candidate.
    complete = same_values.all(axis=1)
    if complete.any():
        return group.loc[complete].iloc[:1].drop(columns="_revision_flag", errors="ignore")
    if not (same_values | group[metrics].isna()).all().all():
        return None
    result = group.iloc[:1].drop(columns="_revision_flag", errors="ignore").copy()
    result[metrics] = direct[metrics].to_numpy()
    return result


def _filing_params(row):
    params = {"ts_code": str(row.symbol), "period": pd.Timestamp(row.report_date).strftime("%Y%m%d")}
    if "report_type" in row:
        params["report_type"] = str(row.report_type)
    else:
        params["fields"] = FINA_FIELDS
    return params


def confirm_filings(name, held, keys, pages, through, stats, *, parallel=False):
    """Look up one report per company/period. Keep every inconclusive group intact."""
    accepted = []
    confirmed = []
    if held.empty or "_revision_flag" not in held:
        return held.drop(columns="_revision_flag", errors="ignore").iloc[:0], held
    api, normalize = _COMPANY[name]
    checks = {"requests": 0, "confirmed_keys": 0, "confirmed_rows": 0, "lookup_errors": 0}
    stats["filing_checks"] = checks
    groups = []
    requests = []
    for _, group in held.groupby(keys, dropna=False):
        row = group.iloc[0]
        flags = pd.to_numeric(group._revision_flag, errors="coerce")
        if (
            group[keys].isna().any().any()
            or not is_valid_secucode(str(row.symbol))
            or not flags.isin([0, 1]).all()
            or flags.nunique() != 1
            or not pd.Timestamp(row.report_date).date() <= pd.Timestamp(row.pub_date).date() <= through
        ):
            continue
        groups.append(group)
        requests.append(_filing_params(row))

    def lookup(endpoint, **params):
        try:
            return pages(endpoint, **params)
        except Exception:
            # Rate limits, partial pages and permissions cannot resolve a dispute.
            return None

    stream = ordered_pages(SimpleNamespace(pages=lookup, parallel_pages=parallel), api, requests)
    failures = 0
    for group, raw in zip(groups, stream, strict=True):
        checks["requests"] += 1
        if raw is None:
            checks["lookup_errors"] += 1
            failures += 1
            if failures >= 3:
                break
            continue
        failures = 0
        try:
            match = _witness(raw, normalize, keys, group)
        except (ValueError, TypeError, KeyError, OverflowError):
            checks["lookup_errors"] += 1
            continue
        if match is not None:
            accepted.append(match)
            confirmed.extend(group.index)
    checks.update(confirmed_keys=len(accepted), confirmed_rows=len(confirmed))
    if not accepted:
        return held.drop(columns="_revision_flag", errors="ignore").iloc[:0], held
    return pd.concat(accepted, ignore_index=True), held.drop(index=confirmed)


def check_existing_changes(source, name, keys, pages, through, stats):
    """Accept a replay only if the company filing confirms the entire published record."""
    changed = pd.read_parquet(source.parent / stats["review_file"])
    incoming = keys_for(changed, keys)
    if incoming.has_duplicates:
        return
    # Re-read only affected companies. The covered source files have already
    # been validated by new_disclosures, which also retained the conflict file.
    paths = sorted((source / "quarterly" / name).glob("*.parquet"))
    symbols = list(changed.symbol.unique())
    old = pd.concat(
        [pd.read_parquet(p, filters=[("symbol", "in", symbols)]) for p in paths],
        ignore_index=True,
    )
    old.index = keys_for(old, keys)
    old = old.loc[~old.index.duplicated(keep=False)]
    api, normalize = _COMPANY[name]
    checks = {"published": 0, "incoming": 0, "unconfirmed": len(changed)}
    failures = 0
    for identity, (_, row) in zip(incoming, changed.iterrows(), strict=True):
        if (
            identity not in old.index
            or not is_valid_secucode(str(row.symbol))
            or not pd.Timestamp(row.report_date).date() <= pd.Timestamp(row.pub_date).date() <= through
        ):
            continue
        archived = old.loc[[identity]].reset_index(drop=True)
        pair = pd.concat([archived, pd.DataFrame([row])], ignore_index=True)
        try:
            match = _witness(pages(api, **_filing_params(row)), normalize, keys, pair)
            failures = 0
        except Exception:
            failures += 1
            if failures >= 3:
                break
            continue
        if match is None:
            continue
        checks["unconfirmed"] -= 1
        if match.index[0] == 0:
            checks["published"] += 1
        else:
            checks["incoming"] += 1
    stats["existing_filing_checks"] = checks
    # A later return of different values under the *same* PIT identity has no
    # independently dated amendment. Preserve it for review, never overwrite.
    if checks["published"] == len(changed) == stats["existing_key_changes"]:
        stats["verified_existing_keys"] = stats["existing_key_changes"]
        stats["existing_key_changes"] = 0
        stats["verified_published_fields"] = stats.pop("changed_fields")


def _company_holders(name, api, pages, symbol, period):
    params = {"ts_code": symbol}
    if name == "shareholder":
        return pages(api, **params).rename(
            columns={
                "ts_code": "symbol",
                "end_date": "report_date",
                "ann_date": "pub_date",
                "holder_num": "num_shareholders",
            }
        )
    from scripts.fulla_optional import optional

    return optional(SimpleNamespace(pages=pages, window={**params, "period": period}), name)[0]


def _holder_payload(frame, fields):
    rows = frame.reindex(columns=fields).copy()
    for col in fields:
        if col in {"shareholder_name", "shareholder_type"}:
            rows[col] = rows[col].astype("string").str.strip()
        else:
            rows[col] = pd.to_numeric(rows[col], errors="raise").astype(float)
    if "shareholder_name" in rows:
        if rows.shareholder_name.isna().any() or rows.shareholder_name.duplicated().any():
            raise ValueError("Ambiguous holder name")
        rows = rows.sort_values("shareholder_name")
    return rows.reset_index(drop=True)


def verify_holder_dates(source, name, api, data, pages, start, end):
    """Use only an identical, fully dated holder filing within the requested window."""
    from qdata.contracts import DEFAULT_CONTRACTS
    from scripts.fulla_coverage import _quarantine

    if data.empty or not {"symbol", "report_date", "pub_date"} <= set(data):
        return data
    result = data.reset_index(drop=True).copy()
    pub = pd.to_datetime(result.pub_date.astype("string"), format="mixed", errors="coerce")
    report = pd.to_datetime(result.report_date.astype("string"), format="mixed", errors="coerce")
    invalid = pub.isna() | report.isna() | pub.lt(report)
    if not invalid.any():
        return data
    _quarantine(source, name, "original_holder_dates", result.loc[invalid])
    result["pub_date"] = result.pub_date.astype("string")
    fields = [
        f
        for f in DEFAULT_CONTRACTS.get(name).field_names
        if f not in {"symbol", "report_date", "pub_date", "_source"}
    ]
    failures = 0
    for (symbol, _period, _), group in result.loc[invalid].groupby(
        ["symbol", "report_date", "pub_date"], dropna=False
    ):
        stamp = report.loc[group.index[0]]
        if pd.isna(stamp) or stamp.date() > end or not is_valid_secucode(str(symbol)):
            continue
        try:
            raw = _company_holders(name, api, pages, symbol, stamp.strftime("%Y%m%d"))
            failures = 0
            if raw.empty or not raw.symbol.eq(symbol).fillna(False).all():
                continue
            raw = raw.loc[pd.to_datetime(raw.report_date.astype("string"), format="mixed").eq(stamp)].copy()
            dates = pd.to_datetime(raw.pub_date.astype("string"), format="mixed")
            payload = _holder_payload(group, fields)
            metric = "num_shareholders" if name == "shareholder" else "holding_shares"
            if not payload[metric].gt(0).all():
                continue
            matches = [
                day
                for day, rows in raw.groupby(dates)
                if day >= stamp and _holder_payload(rows, fields).equals(payload)
            ]
            if len(matches) == 1 and start <= matches[0].date() <= end:
                result.loc[group.index, "pub_date"] = matches[0].strftime("%Y%m%d")
        except Exception:
            failures += 1
            if failures >= 3:
                break
    return result
