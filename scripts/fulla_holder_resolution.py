"""Whole-filing guard for routine shareholder disclosures."""

import pandas as pd

from scripts.fulla_coverage import _quarantine, keys_for
from scripts.fulla_filing_resolution import (
    _FILING,
    _HOLDER_APIS,
    _archived_holder_conflicts,
    _archived_holder_rows,
    _holder_payload,
    _screen_holders,
)


def _replay_ties(source, name, rows, filing, reasons):
    """Recover an existing rank only from the identical complete published filing."""
    if name == "shareholder":
        return 0
    ties = rows.loc[reasons.loc[rows.index].eq("ambiguous_key").fillna(False)]
    if ties.empty:
        return 0
    prior = _archived_holder_rows(source, name, ties)
    if prior.empty:
        return 0
    fields = list(rows.columns.difference([*_FILING, "rank"]))
    historical = prior.groupby(_FILING, sort=False)
    confirmed = 0
    for identity, group in ties.groupby(_FILING, sort=False):
        if identity not in historical.groups:
            continue
        archived = historical.get_group(identity)
        if len(archived) != len(group) or not group["rank"].duplicated().any():
            continue
        try:
            before = _holder_payload(archived, [*fields, "rank"])
            incoming = _holder_payload(group, fields)
        except (ValueError, TypeError):
            continue
        if not before[fields].equals(incoming):
            continue
        ordered = before.sort_values("rank")
        if ordered["rank"].tolist() != list(range(1, len(group) + 1)):
            continue
        if not ordered.holding_shares.is_monotonic_decreasing:
            continue
        # No new rank is invented. Each name must be unique in both versions.
        ranks = before.set_index("shareholder_name")["rank"]
        rows.loc[group.index, "rank"] = group.shareholder_name.map(ranks)
        reasons.loc[filing.eq(filing.at[group.index[0]])] = pd.NA
        confirmed += 1
    return confirmed


def prepare_holder_batch(source, name, frame, *, fetch=None):
    """Keep whole, uncontested announcements and preserve every rejected row."""
    if frame.empty:
        return frame, {}
    if name not in _HOLDER_APIS:
        raise ValueError("Unexpected shareholder table")
    raw = frame.reset_index(drop=True)
    rows, filing, reasons = _screen_holders(name, raw, set())
    report = {}
    if name != "shareholder":
        # A misdated member could belong to another group in the same report.
        # Never let a partial list pass merely because that group has valid dates.
        early = reasons.loc[rows.index].eq("before_report").fillna(False)
        if early.any():
            for day in ("report_date", "pub_date"):
                keys = ["symbol", day]
                related = keys_for(rows, keys).isin(keys_for(rows.loc[early], keys))
                linked = filing.isin(filing.loc[rows.index[related]])
                reasons.loc[linked & (reasons.isna() | reasons.eq("ambiguous_key"))] = "uncertain_membership"
        recovered = _replay_ties(source, name, rows, filing, reasons)
        if recovered:
            report["verified_rank_replays"] = recovered
    if fetch is not None and name in ("top_shareholders", "shareholder"):
        from scripts.fulla_holder_witness import check_holder_witnesses

        report.update(check_holder_witnesses(fetch, name, rows, filing, reasons))
    candidates = rows.loc[reasons.loc[rows.index].isna()]
    if not candidates.empty:
        conflicts = _archived_holder_conflicts(source, name, candidates)
        if conflicts:
            disputed = keys_for(candidates, _FILING).isin(conflicts)
            reasons.loc[filing.isin(filing.loc[candidates.index[disputed]])] = "existing_key_conflict"
    held = reasons.notna()
    if held.any():
        report.update(
            holder_held_rows=int(held.sum()),
            holder_held_filings=int(filing.loc[held].nunique()),
            holder_reasons={k: int(v) for k, v in reasons.value_counts().items()},
            holder_review_file=_quarantine(
                source, name, "holder_filings", raw.loc[held].assign(_reason=reasons.loc[held])
            ),
        )
    columns = [c for c in rows if c in raw or c == "rank"]
    accepted = rows.loc[reasons.loc[rows.index].isna(), columns].copy()
    accepted.attrs.update(frame.attrs)
    return accepted, report


def verify_holder_counts(fetch, frame):
    """Recover a missing/zero count only from two matching, dated lookups of a unique filing."""
    from qdata.providers._free_utils import is_valid_secucode
    from qdata.time_utils import parse_date_series

    if frame.empty or not {*_FILING, "num_shareholders"} <= set(frame):
        return frame
    raw = frame.num_shareholders
    invalid = raw.isna() | pd.to_numeric(raw, errors="coerce").eq(0).fillna(False)
    if not invalid.any():
        return frame
    data = frame.reset_index(drop=True).copy()
    dated = data.assign(
        report_date=parse_date_series(data.report_date), pub_date=parse_date_series(data.pub_date)
    )
    keys = keys_for(dated, _FILING)
    allowed = invalid.to_numpy(dtype=bool) & ~keys.duplicated(keep=False)
    repairs = {}
    checks = {"checked": 0, "recovered": 0, "errors": 0}
    for i in data.index[allowed][:10]:
        symbol, period, published = keys[i]
        if not is_valid_secucode(str(symbol)) or pd.isna(period) or pd.isna(published):
            continue
        day = pd.Timestamp(published).date()
        if not (pd.Timestamp(period).date() <= day and fetch.start <= day <= fetch.end):
            continue
        checks["checked"] += 1
        try:
            date = day.strftime("%Y%m%d")
            company = fetch.pages("stk_holdernumber", ts_code=symbol)
            session = fetch.pages("stk_holdernumber", start_date=date, end_date=date)
            if (
                company.empty
                or session.empty
                or not company.ts_code.eq(symbol).fillna(False).all()
                or not parse_date_series(session.ann_date).eq(pd.Timestamp(day)).all()
            ):
                continue
            readings = []
            for lookup in (company, session):
                reported = parse_date_series(lookup.end_date).eq(pd.Timestamp(period))
                announced = parse_date_series(lookup.ann_date).eq(pd.Timestamp(day))
                values = lookup.loc[lookup.ts_code.eq(symbol) & reported & announced, "holder_num"]
                if len(values) != 1:
                    break
                count = float(values.item())
                if not 0 < count <= 2**53 or not count.is_integer():
                    break
                readings.append(int(count))
            if len(readings) == 2 and readings[0] == readings[1]:
                repairs[i] = readings[0]
        except Exception:
            checks["errors"] += 1
            if checks["errors"] >= 3:
                break
    if repairs:
        prior = data.loc[list(repairs)].copy()
        prior["verified_holder_num"] = pd.Series(repairs)
        prior["observed_at"] = pd.Timestamp.now(tz="Asia/Shanghai")
        checks["evidence"] = _quarantine(fetch.source, "shareholder", "original_holder_counts", prior)
        data["num_shareholders"] = data.num_shareholders.astype(object)
        for i, value in repairs.items():
            data.at[i, "num_shareholders"] = value
        checks["recovered"] = len(repairs)
    data.attrs["holder_count_checks"] = checks
    return data
