"""Recheck a small number of disputed NAV disclosures without changing the archive."""

import math
import re

import pandas as pd

from qdata.contracts import DEFAULT_CONTRACTS
from qdata.time_utils import parse_date_series
from scripts.fulla_coverage import files_for

_MAX_CHECKS = 8
_NAV_FIELDS = {"fund_nav": ("nav", "acc_nav"), "etf_nav_premium": ("unit_nav", "accum_nav")}


def _select(source, table, field, codes):
    """Read every shard for the disputed codes, so duplicate historical keys stay visible."""
    frames = [pd.read_parquet(path, filters=[(field, "in", codes)]) for path in files_for(source, table)]
    return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()


def _dated(rows, code_field, day, code, announced=None):
    candidates = rows.loc[rows[code_field].eq(code)]
    mask = parse_date_series(candidates.date, errors="raise").dt.date.eq(day)
    if announced is not None:
        mask &= parse_date_series(candidates.ann_date, errors="raise").dt.date.eq(announced)
    matched = candidates.loc[mask]
    if len(matched) != 1:
        raise ValueError("Missing or duplicate observation")
    return matched.iloc[0]


def _number(value, *, positive=False):
    numeric = float(value)
    if not math.isfinite(numeric) or (positive and numeric <= 0):
        raise ValueError("Invalid NAV evidence")
    return numeric


def _claims(row, fields):
    return {field: _number(row[field]) if pd.notna(row.get(field)) else None for field in fields}


def _verify_one(fetch, name, frame, prior, prices, row, keys, fields, checks):
    field, _, _ = keys
    code = row[field]
    is_etf = name == "etf_nav_premium"
    if not re.fullmatch(r"[0-9]{6}\.(SH|SZ|OF)", code) or (is_etf and code.endswith(".OF")):
        raise ValueError("Invalid fund identity")
    market = "O" if code.endswith(".OF") else "E"
    day = pd.Timestamp(row.date).date()
    announced = pd.Timestamp(row.ann_date).date()
    if not day <= announced <= fetch.observed or not fetch.start <= day <= fetch.end:
        raise ValueError("Out-of-window disclosure")
    old = _dated(prior, field, day, code, announced)
    current = _dated(frame, field, day, code, announced)
    if "market" in current and current.market != market:
        raise ValueError("Unexpected fund market")
    archived = _claims(old, fields)
    incoming = _claims(row, fields)
    if incoming != _claims(current, fields) or archived == incoming:
        raise ValueError("Review evidence differs from the disputed request")
    nav, accumulated = _NAV_FIELDS[name]
    for claim in (archived, incoming):
        _number(claim[nav], positive=True)
        _number(claim[accumulated], positive=True)
    if is_etf:
        close = _number(_dated(prices, field, day, code).close, positive=True)
        for claim in (archived, incoming):
            if claim["close"] != close or not math.isclose(
                _number(claim["premium_rate"]), close / claim[nav] - 1, rel_tol=1e-12, abs_tol=1e-12
            ):
                raise ValueError("Inconsistent ETF close or premium")

    stamp = day.strftime("%Y%m%d")
    checks["requests"] += 1
    raw = fetch.pages("fund_nav", ts_code=code, market=market, start_date=stamp, end_date=stamp)
    if len(raw) != 1:
        return None
    witness = raw.iloc[0]
    if (
        witness.ts_code != code
        or witness.get("market", market) != market
        or parse_date_series(raw.nav_date, errors="raise").dt.date.iloc[0] != day
        or parse_date_series(raw.ann_date, errors="raise").dt.date.iloc[0] != announced
    ):
        return None
    proof = _claims(witness, fields)
    proof[nav] = _number(witness.unit_nav, positive=True)
    proof[accumulated] = _number(witness.accum_nav, positive=True)
    if is_etf:
        proof["close"] = close
        proof["premium_rate"] = close / proof[nav] - 1
        for key in ("close", "premium_rate"):
            if key in witness and not math.isclose(
                _number(witness[key]), proof[key], rel_tol=1e-12, abs_tol=1e-12
            ):
                return None
        # Both premiums were already verified against the unique unadjusted close.
        for claim in (archived, incoming):
            claim["premium_rate"] = close / claim[nav] - 1
    if proof == archived and proof != incoming:
        return "published"
    if proof == incoming and proof != archived:
        return "incoming"
    return None


def verify_nav_changes(fetch, source, name, frame, report):
    """Resolve only when every unique single-security witness proves the published version."""
    count = report.get("existing_key_changes", 0)
    if (
        name not in _NAV_FIELDS
        or report.get("state") != "conflict"
        or not 0 < count <= _MAX_CHECKS
        or not report.get("review_file")
        or not report.get("changed_fields")
        or report.get("held", 0)
        or report.get("ambiguous_review_file")
        or report.get("warning")
    ):
        return report
    checks = {"requests": 0, "published": 0, "incoming": 0, "unconfirmed": count, "errors": 0}
    result = {**report, "nav_checks": checks}
    contract = DEFAULT_CONTRACTS.get(name)
    keys = list(contract.storage_key)
    fields = [f for f in contract.field_names if f not in (*keys, "_source")]
    try:
        changed = pd.read_parquet(source.parent / report["review_file"])
        if (
            len(changed) != count
            or changed[keys].isna().any().any()
            or changed.duplicated(keys).any()
            or not set(report["changed_fields"]) <= set(fields)
        ):
            return result
        codes = changed[keys[0]].unique().tolist()
        prior = _select(source, name, keys[0], codes)
        prices = _select(source, "etf_hist", keys[0], codes) if name == "etf_nav_premium" else None
        revisions = []
        for _, row in changed.iterrows():
            outcome = _verify_one(fetch, name, frame, prior, prices, row, keys, fields, checks)
            if outcome:
                checks[outcome] += 1
                checks["unconfirmed"] -= 1
                if outcome == "incoming":
                    old = _dated(
                        prior,
                        keys[0],
                        pd.Timestamp(row.date).date(),
                        row[keys[0]],
                        pd.Timestamp(row.ann_date).date(),
                    )
                    revisions.append((pd.DataFrame([old]), pd.DataFrame([row])))
        if revisions:
            from scripts.fulla_confirmed_observations import record_observations

            record_observations(source, name, revisions, "fund_nav", result)
    except Exception:
        # Provider errors may contain credentials. Preserve every original conflict and file.
        checks["errors"] += 1
        return result
    if checks["published"] == count:
        result.update(state="ok", verified_existing_keys=count, existing_key_changes=0)
        result["verified_published_fields"] = result.pop("changed_fields")
    return result
