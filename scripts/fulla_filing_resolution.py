"""Verify ambiguous bulk disclosures against separately paged company filings."""

from __future__ import annotations

from datetime import date, timedelta
from types import SimpleNamespace

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from qdata.contracts import DEFAULT_CONTRACTS
from qdata.providers._disclosures import resolve_revisions
from qdata.providers._free_utils import is_valid_secucode
from qdata.providers.registry import default_bindings
from qdata.providers.tushare import (
    FINA_FIELDS,
    _normalize_fina_indicator,
    _normalize_financial_balance,
    _normalize_financial_cashflow,
    _normalize_financial_income,
)
from qdata.storage._parquet import write_atomic_parquet
from qdata.time_utils import parse_date_series
from scripts.fulla_coverage import keys_for
from scripts.fulla_prefetch import ordered_pages

_COMPANY = {
    "financial_balance": ("balancesheet", _normalize_financial_balance),
    "financial_income": ("income", _normalize_financial_income),
    "financial_cashflow": ("cashflow", _normalize_financial_cashflow),
    "fina_indicator": ("fina_indicator", _normalize_fina_indicator),
}


def _direct_filing(raw, normalize, keys, group):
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
    return direct


def _witness(raw, normalize, keys, group):
    direct = _direct_filing(raw, normalize, keys, group)
    if direct is None:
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


# Additional fields attached by fulla_verified_filings to a consolidated
# income statement. They originate in separate same-date statements.
_INCOME_EXTRAS = {
    "total_shares": "balancesheet_vip.total_share",
    "net_profit_cut": "fina_indicator_vip.profit_dedt",
    "operating_revenue_yoy": "fina_indicator_vip.or_yoy",
}


# Only these archival measures may be absent from BOTH current endpoints.
# They are never included in a new filing or treated as corroborated values.
_ARCHIVE_MEASURES = {
    "financial_income": {"adjusted_net_profit", "interest_expense", "interest_income", "operate_net_income"},
    "fina_indicator": {"equity_to_asset", "free_cash_flow"},
}
_ARCHIVE_IDENTITIES = {
    "ts_code": "symbol",
    "end_date": "report_date",
    "ann_date": "pub_date",
    "announce_date": "pub_date",
    "f_ann_date": "pub_date",
}
# Diagnostic labels are restricted to known schema/endpoint names. Never print
# arbitrary archive headers, provenance values, or issuer response contents.
_LEGACY_LABELS = (
    "_revision_flag update_flag comp_type end_type statDate pubDate report_year report_quarter "
    "year quarter updated_at created_at _updated_at _fetched_at provider _provider report_period "
    "report_type source source_id source_name id currency data_source fiscal_year fiscal_quarter "
    "index __index_level_0__ stock_code secucode n_income n_income_attr_p int_exp int_income "
    "net_income operating_income revenue oper_cost operate_profit _source_id _schema_version "
    "version _version _ingested_at _ingest_time _as_of _asof _pub_date _report_date _ann_date "
    "report_kind statement_type date_type report_name report_year_quarter report_end_date "
    "announcement_date publication_date trade_code stock_name security_name _origin _method"
)
_DIAGNOSTIC_COLUMNS = {
    *(field for contract in DEFAULT_CONTRACTS.list() for field in contract.field_names),
    *_ARCHIVE_IDENTITIES,
    *FINA_FIELDS.split(","),
    *_LEGACY_LABELS.split(),
}


_ARCHIVE_SOURCES = {
    name: {binding.source_id for binding in default_bindings() if binding.dataset == name}
    for name in _ARCHIVE_MEASURES
}


def _count_field(checks, category, field):
    counts = checks.setdefault(category, {})
    counts[field] = counts.get(field, 0) + 1


def _provider_pair(name, pair, direct, changed, checks):
    """Separate archival provenance from actual company measures, never a contested cell."""
    from scripts.fulla_field_repair import METHODS

    old, incoming = pair.iloc[0], pair.iloc[1]
    skip = []
    contract = DEFAULT_CONTRACTS.get(name)
    known = (
        {"ap_turnover": METHODS["ap_turnover"], "ocf_to_or": "fina_indicator_vip.ocf_to_or"}
        if name == "fina_indicator"
        else {
            **_INCOME_EXTRAS,
            "net_profit": "income_vip.n_income",
            "credit_impairment_loss": "income_vip.credit_impa_loss",
        }
    )
    for field in contract.field_names:
        origin, stamp = f"_{field}_source", f"_{field}_pub_date"
        if field in contract.storage_key or origin not in pair or pd.isna(old[origin]):
            continue
        if (
            pd.isna(old.get(field))
            or not np.isfinite(old[field])
            or not str(old[origin]).strip()
            or pd.notna(incoming.get(origin))
            or pd.notna(incoming.get(stamp))
        ):
            continue
        dated = pd.notna(old.get(stamp))
        if dated and not pd.Timestamp(old.report_date) <= pd.Timestamp(old[stamp]) <= pd.Timestamp(
            old.pub_date
        ):
            continue
        if old[origin] != known.get(field):
            _count_field(checks, "unrecognized_origin", field)
            continue
        # A recognized provenance column is not itself a company metric.
        # The underlying measure is still checked unless independently derived.
        skip.append(origin)
        if dated:
            skip.append(stamp)
        if field in changed or pd.notna(incoming[field]) or pd.notna(direct.iloc[0].get(field)):
            continue
        if (
            name == "fina_indicator"
            and field == "ap_turnover"
            and old[origin] == METHODS[field]
            and dated
            and old[field] >= 0
        ):
            checks["local_derivations"] = checks.get("local_derivations", 0) + 1
            skip.append(field)
        elif (
            name == "financial_income"
            and old[origin] == _INCOME_EXTRAS.get(field)
            and str(old.report_type) in {"1", "1.0"}
            and pd.Timestamp(old.report_date).is_quarter_end
            and (field != "total_shares" or old[field] > 0)
        ):
            _count_field(checks, "separate_statement_fields", field)
            skip.append(field)
    return pair.drop(columns=skip) if skip else pair


def _existing_witness(name, pair, direct, keys, changed, checks):
    """Check a whole filing and separately test complete agreement on supplied fields."""
    if direct is None:
        checks["unresolved_identity"] = checks.get("unresolved_identity", 0) + 1
        return None, False
    pair = _provider_pair(name, pair, direct, changed, checks)
    fields = set(DEFAULT_CONTRACTS.get(name).field_names)
    labels = _DIAGNOSTIC_COLUMNS | {f"_{field}_{tag}" for field in fields for tag in ("source", "pub_date")}
    metrics = pair.columns.union(direct.columns).difference([*keys, "_source"])
    possible = {0, 1}
    # Separately track the much narrower claim that every supplied cell
    # is identical to the issuer-specific response. This is not a whole row.
    corroborated = True
    if "_source" in pair and pair._source.notna().any():
        api = _COMPANY[name][0]
        allowed = _ARCHIVE_SOURCES[name] | {"tushare", api, f"{api}_vip", f"tushare.{api}_vip"}
        if pd.notna(pair._source.iloc[1]) or pair._source.iloc[0] not in allowed:
            checks["unrecognized_archive_source"] = checks.get("unrecognized_archive_source", 0) + 1
            corroborated = False
            possible.clear()
    has_dispute = False
    candidates = pair.reindex(columns=metrics)
    observed = direct.iloc[0]
    for field in metrics:
        values = candidates[field]
        actual = observed.get(field)
        if field in changed and values.notna().all() and values.iloc[0] != values.iloc[1]:
            has_dispute = True
        if values.isna().all() and pd.isna(actual):
            continue
        label = field if field in labels else "other_archive_column"
        if pd.isna(actual):
            _count_field(checks, "missing_company_fields", label)
            possible.clear()
            archive_only = pd.isna(values.iloc[1]) and field not in changed
            if archive_only and field in _ARCHIVE_MEASURES[name] and np.isfinite(values.iloc[0]):
                _count_field(checks, "archive_only_measures", field)
            elif archive_only and field in _ARCHIVE_IDENTITIES:
                target = _ARCHIVE_IDENTITIES[field]
                reference = pair.iloc[0][target]
                if target == "symbol":
                    corroborated &= values.iloc[0] == reference
                else:
                    aliases = parse_date_series(pd.Series([values.iloc[0], reference]), errors="raise")
                    corroborated &= aliases.iloc[0] == aliases.iloc[1]
            else:
                corroborated = False
            continue
        if not np.isfinite(actual) or values.isin([np.inf, -np.inf]).any():
            _count_field(checks, "nonfinite_fields", label)
            corroborated = False
            possible.clear()
            continue
        matches = values.eq(actual).fillna(False)
        corroborated &= field in fields and matches.iloc[1]
        possible.intersection_update(values.index[matches])
        if not matches.any():
            _count_field(checks, "unmatched_fields", label)
        elif not matches.all():
            category = "published_fields" if matches.iloc[0] else "incoming_fields"
            _count_field(checks, category, label)
    whole = pair.loc[list(possible)] if has_dispute and len(possible) == 1 else None
    return whole, has_dispute and corroborated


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
    revisions, field_pairs = [], []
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
            raw = pages(api, **_filing_params(row))
            failures = 0
        except Exception:
            checks["lookup_errors"] = checks.get("lookup_errors", 0) + 1
            failures += 1
            if failures >= 3:
                break
            continue
        try:
            if name in ("fina_indicator", "financial_income"):
                direct = _direct_filing(raw, normalize, keys, pair)
                match, verified = _existing_witness(
                    name, pair, direct, keys, stats.get("changed_fields", {}), checks
                )
                if verified:
                    field_pairs.append((archived, direct))
                    if match is None:
                        checks["field_only"] = checks.get("field_only", 0) + 1
            else:
                match = _witness(raw, normalize, keys, pair)
        except (ValueError, TypeError, KeyError, OverflowError, AttributeError):
            checks["invalid_filings"] = checks.get("invalid_filings", 0) + 1
            continue
        if match is None:
            continue
        checks["unconfirmed"] -= 1
        if match.index[0] == 0:
            checks["published"] += 1
        else:
            checks["incoming"] += 1
            revisions.append((archived, pd.DataFrame([row])))
    if revisions:
        from scripts.fulla_confirmed_observations import record_observations

        record_observations(source, name, revisions, api, stats)
    stats["existing_filing_checks"] = checks
    if checks.get("field_only") and len(field_pairs) == len(changed) == stats["existing_key_changes"]:
        from scripts.fulla_confirmed_observations import record_field_observations

        record_field_observations(source, name, changed, field_pairs, stats)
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


_HOLDER_APIS = {
    "shareholder": "stk_holdernumber",
    "top_shareholders": "top10_holders",
    "top10_float_shareholders": "top10_floatholders",
}
_FILING = ["symbol", "report_date", "pub_date"]


def holder_announcements(client, api, *, start_date, end_date, **common):
    """Top-holder ranges filter report periods. Only ann_date selects a publication day."""
    first, last = pd.Timestamp(start_date), pd.Timestamp(end_date)
    if first > last:
        raise ValueError("Invalid holder interval")
    days = pd.date_range(first, last)
    requests = [{"ann_date": day.strftime("%Y%m%d")} for day in days]
    pages = ordered_pages(client, api, requests, **common)
    parts = []
    for day, raw in zip(days, pages, strict=True):
        if raw.empty:
            continue
        pub = parse_date_series(raw.reindex(columns=["ann_date"]).ann_date)
        if (pub.notna() & pub.ne(day)).any():
            raise ValueError(f"{api}: ignored date {day:%Y%m%d}, announcement outside requested window")
        # Never infer an undated member's publication from the query itself.
        parts.append(raw)
    return pd.concat(parts, ignore_index=True) if parts else pd.DataFrame()


def _holder_window(client, api, start, end, strict):
    """Bound peak filing-season pages and share the client's request clock."""
    if api != "stk_holdernumber":
        raw = holder_announcements(client, api, start_date=start, end_date=end, limit=1000)
        # An empty day is normal. Measure coverage over the same 15-day
        # intervals as the count feed, even when a window contains weekends.
        windows = (end - start).days // 15 + 1
        pub = parse_date_series(raw.reindex(columns=["ann_date"]).ann_date)
        populated = ((pub - pd.Timestamp(start)).dt.days // 15).nunique()
        return raw, {
            "start": str(start),
            "end": str(end),
            "windows": windows,
            "empty_windows": windows - populated,
            "outside_rows": 0,
            "source_rows": len(raw),
        }
    windows = []
    first = start
    while first <= end:
        last = min(first + timedelta(days=14), end)
        windows.append((first, last))
        first = last + timedelta(days=1)
    requests = [
        {"start_date": first.strftime("%Y%m%d"), "end_date": last.strftime("%Y%m%d")}
        for first, last in windows
    ]
    parts = []
    empty = outside = 0
    pages = ordered_pages(client, api, requests, limit=1000)
    for (first, last), raw in zip(windows, pages, strict=True):
        if raw.empty:
            empty += 1
            continue
        pub = parse_date_series(raw.reindex(columns=["ann_date"]).ann_date)
        inside = pub.between(pd.Timestamp(first), pd.Timestamp(last))
        extra = pub.notna() & ~inside
        if extra.any():
            # Retain the single-window count feed's historical echo handling.
            # For a paged history, a mis-scoped response can conceal a missing window.
            if strict or not inside.any():
                raise ValueError(f"{api}: announcement outside requested window {first}/{last}")
            outside += int(extra.sum())
        if not inside.any():
            empty += 1
        parts.append(raw.loc[~extra])
    data = pd.concat(parts, ignore_index=True) if parts else pd.DataFrame()
    return data, {
        "start": str(start),
        "end": str(end),
        "windows": len(windows),
        "empty_windows": empty,
        "outside_rows": outside,
        "source_rows": len(data),
    }


def _screen_holders(name, raw, undated):
    """A single invalid observation prevents publication of its entire filing."""
    normalized = raw.rename(
        columns={
            "ts_code": "symbol",
            "end_date": "report_date",
            "ann_date": "pub_date",
            "holder_num": "num_shareholders",
            "holder_name": "shareholder_name",
            "hold_amount": "holding_shares",
            "hold_ratio": "holding_ratio",
            "hold_change": "change",
            "holder_type": "shareholder_type",
        }
    )
    contract = DEFAULT_CONTRACTS.get(name)
    fields = [f for f in contract.fields if f.name != "_source"]
    data = normalized.reindex(columns=[f.name for f in fields]).copy()
    invalid = pd.Series(False, index=data.index)
    for field in fields:
        values = data[field.name]
        if field.dtype == "date":
            data[field.name] = parse_date_series(values).dt.date
        elif field.dtype == "string":
            data[field.name] = values.astype("string").str.strip().replace("", pd.NA)
        else:
            if field.name in {"holding_ratio", "change"}:
                # Blank optional measures are distinct from zero and from malformed numbers.
                values = values.replace(r"^\s*(?:--?)?\s*$", pd.NA, regex=True)
            numeric = pd.to_numeric(values, errors="coerce").astype(float)
            invalid |= values.notna() & ~np.isfinite(numeric)
            data[field.name] = numeric
    filing = data.groupby(_FILING, dropna=False, sort=False).ngroup()
    reasons = pd.Series(pd.NA, index=data.index, dtype="string")

    def hold(mask, reason):
        affected = filing.isin(filing.loc[mask.index[mask.fillna(False)]])
        reasons.loc[affected & reasons.isna()] = reason

    hold(data.pub_date.isna() | data.report_date.isna(), "undated")
    hold(parse_date_series(data.pub_date).lt(parse_date_series(data.report_date)), "before_report")
    hold(data.symbol.isna(), "missing_symbol")
    hold(invalid, "invalid_measurement")
    # A repeated observation cannot consume another rank.
    unique = data.drop_duplicates().copy()
    if name == "shareholder":
        count = data.num_shareholders
        hold(~count.gt(0) | count.mod(1).ne(0), "invalid_count")
    else:
        # An undated constituent might belong to a dated filing in the same
        # response. Never rank a partial group just because one date is missing.
        for missing, known in (("pub_date", "report_date"), ("report_date", "pub_date")):
            uncertain = data[missing].isna() & data[known].notna() & data.symbol.notna()
            if uncertain.any():
                partial = pd.MultiIndex.from_frame(data[["symbol", known]])
                hold(pd.Series(partial.isin(partial[uncertain]), index=data.index), "undated")
        if undated:
            # A correction announced in another calendar year can refer to
            # the same report as an undated member of this batch.
            same_report = pd.MultiIndex.from_frame(data[["symbol", "report_date"]]).isin(undated)
            hold(pd.Series(same_report, index=data.index), "undated")
        hold(data.shareholder_name.isna(), "missing_holder")
        hold(~data.holding_shares.gt(0) | data.holding_ratio.lt(0), "invalid_holding")
        hold(unique.duplicated([*_FILING, "shareholder_name"], keep=False), "duplicate_holder")
        rank = unique.groupby(_FILING, dropna=False).holding_shares.rank(method="min", ascending=False)
        hold(unique["rank"].notna() & unique["rank"].ne(rank), "inconsistent_rank")
        unique["rank"] = rank
    hold(unique.duplicated(list(contract.storage_key), keep=False), "ambiguous_key")
    return unique, filing, reasons


def _archived_holder_rows(source, name, incoming):
    """Read all archived rows for each dated filing, including repeated shards."""
    from scripts.fulla_coverage import files_for

    selected = keys_for(incoming, _FILING)
    previous = []
    lower, upper = incoming.pub_date.min(), incoming.pub_date.max()
    for path in files_for(source, name):
        schema = pq.read_schema(path)
        if not set(_FILING) <= set(schema.names):
            continue
        filters = None
        if pa.types.is_date(schema.field("pub_date").type):
            filters = [("pub_date", ">=", lower), ("pub_date", "<=", upper)]
        columns = [col for col in incoming if col in schema.names]
        old = pd.read_parquet(path, columns=columns, filters=filters)
        if old.empty:
            continue
        for field in ("pub_date", "report_date"):
            old[field] = parse_date_series(old[field]).dt.date
        match = keys_for(old, _FILING).isin(selected)
        if match.any():
            previous.append(old.loc[match].reindex(columns=incoming.columns))
    return pd.concat(previous, ignore_index=True) if previous else incoming.iloc[:0].copy()


def _archived_holder_conflicts(source, name, incoming):
    """Reject changes to old metrics or the set of ranks in an already published filing."""
    prior = _archived_holder_rows(source, name, incoming)
    if prior.empty:
        return set()
    keys = list(DEFAULT_CONTRACTS.get(name).storage_key)
    selected = keys_for(incoming, _FILING)
    archived = keys_for(prior, _FILING)
    current = incoming.loc[selected.isin(archived)].copy()
    currents = keys_for(current, _FILING)
    prior.index = keys_for(prior, keys)
    current.index = keys_for(current, keys)
    duplicate = prior.index.duplicated(keep=False)
    disputed = set(archived[duplicate | ~prior.index.isin(current.index)])
    aligned = prior.loc[~duplicate].reindex(current.index)
    changed = ~current.index.isin(aligned.dropna(subset=keys).index)
    required = {"num_shareholders", "holding_shares", "shareholder_name"}
    for col in current.columns.difference(keys):
        left, right = current[col], aligned[col]
        if pd.api.types.is_numeric_dtype(left):
            same = left.eq(pd.to_numeric(right, errors="coerce"))
        else:
            same = left.eq(right.astype("string").str.strip())
        compare = left.notna() & right.notna() if col not in required else left.notna()
        changed |= (compare & ~same.fillna(False)).to_numpy(dtype=bool)
    return disputed | set(currents[changed])


def _holder_candidates(source, name, raw, undated):
    """Preflight a full announcement year against the original archive."""
    from scripts.fulla_coverage import _quarantine

    data, filing, reasons = _screen_holders(name, raw, undated)
    accepted = data.loc[reasons.loc[data.index].isna()]
    conflicts = _archived_holder_conflicts(source, name, accepted) if not accepted.empty else set()
    if conflicts:
        positions = keys_for(data, _FILING).isin(conflicts)
        reasons.loc[filing.isin(filing.loc[data.index[positions]])] = "existing_key_conflict"
    held = reasons.notna()
    report = {
        "scope": "confirmed_holder_filings",
        "holder_held_rows": int(held.sum()),
        "holder_held_filings": int(filing.loc[held].nunique()),
        "holder_reasons": {k: int(v) for k, v in reasons.value_counts().items()},
        "complete": not held.any() and not accepted.empty,
    }
    if held.any():
        report["holder_review_file"] = _quarantine(
            source, name, "holder_filings", raw.loc[held].assign(_reason=reasons.loc[held])
        )
    return accepted, report, bool(conflicts)


def confirmed_holders(source, client, name, start, end, work):
    """Spool by announcement year. Keep only undated report identities across years."""
    if start > end:
        raise ValueError("Invalid holder interval")
    api = _HOLDER_APIS[name]
    years = {}
    undated: set[tuple[str, date]] = set()
    for year in range(start.year, end.year + 1):
        first, last = max(start, date(year, 1, 1)), min(end, date(year, 12, 31))
        raw, summary = _holder_window(client, api, first, last, strict=(end - start).days >= 15)
        years[str(year)] = summary
        print(f"{name} {year}: {len(raw)} rows, {summary['empty_windows']} empty windows", flush=True)
        if raw.empty:
            continue
        if name != "shareholder" and start.year != end.year:
            fields = raw.reindex(columns=["ts_code", "end_date", "ann_date"])
            incomplete = fields.loc[parse_date_series(fields.ann_date).isna()]
            codes = incomplete.ts_code.astype("string").str.strip()
            periods = parse_date_series(incomplete.end_date).dt.date
            undated.update((s, d) for s, d in zip(codes, periods, strict=True) if pd.notna(s) and pd.notna(d))
            del fields, incomplete
        write_atomic_parquet(raw, work / f"{year}.parquet")
        del raw
    for label, summary in years.items():
        raw = pd.read_parquet(work / f"{label}.parquet") if summary["source_rows"] else pd.DataFrame()
        accepted, report, conflict = _holder_candidates(source, name, raw, undated)
        summary.update(
            held_rows=report["holder_held_rows"],
            held_filings=report["holder_held_filings"],
            verified_rows=0 if conflict else len(accepted),
            complete=report["complete"] and not summary["empty_windows"] and not summary["outside_rows"],
        )
        del raw
        yield label, api, accepted, report, conflict, summary
        del accepted
