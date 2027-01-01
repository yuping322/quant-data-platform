"""Version later observations without backdating an undated amendment."""

import hashlib
import re
from io import BytesIO

import numpy as np
import pandas as pd

from qdata.contracts import DEFAULT_CONTRACTS
from qdata.time_utils import parse_date_series, shanghai_now
from scripts.fulla_coverage import _quarantine, keys_for

_FILING_WITNESSES = {"fina_indicator": "fina_indicator", "financial_income": "income"}
_WITNESSES = {**_FILING_WITNESSES, "fund_nav": "fund_nav", "etf_nav_premium": "fund_nav"}


def record_observations(source, name, pairs, witness, stats):
    """Store only individually corroborated revisions. Do not advance any historical key."""
    if not pairs:
        return
    contract = DEFAULT_CONTRACTS.get(name)
    keys = list(contract.storage_key)
    before = pd.concat([old for old, _ in pairs], ignore_index=True)
    after = pd.concat([new for _, new in pairs], ignore_index=True)
    identities = keys_for(after, keys)
    if (
        identities.has_duplicates
        or after[keys].isna().any().any()
        or not keys_for(before, keys).equals(identities)
    ):
        raise ValueError("Ambiguous revision identity")
    fields = [f for f in contract.field_names if f not in (*keys, "_source")]
    prior = before.reindex(columns=fields).add_prefix("published_")
    current = after.reindex(columns=keys + fields)
    seen = shanghai_now()
    record = pd.concat([current, prior], axis=1).assign(observed_at=seen, verification_source=witness)
    evidence = _quarantine(source, name, "confirmed_observations", record)
    stats["confirmed_observations"] = {
        "rows": len(record),
        "observed_at": seen.isoformat(),
        "file": evidence,
    }
    if name in _WITNESSES:
        # Bind the receipt to the bytes that actually preserve both claims.
        payload = (source.parent / evidence).read_bytes()
        saved = pd.read_parquet(BytesIO(payload))
        if saved.columns.equals(record.columns) and len(saved) == len(record):
            same = saved.eq(record).fillna(False) | (saved.isna() & record.isna())
            if same.all().all():
                stats["confirmed_observations"]["sha256"] = hashlib.sha256(payload).hexdigest()


def read_observation_version(source, name, version, *, as_of):
    """Read only this receipt's later observations visible at an explicit instant.

    The ordinary lake remains the original publication. This opt-in read never
    infers an amendment time from a report date or scans unapproved evidence.
    """
    cutoff = pd.Timestamp(as_of)
    seen = pd.Timestamp(version["observed_at"])
    if cutoff.tzinfo is None or seen.tzinfo is None or seen > shanghai_now():
        raise ValueError("Invalid observation time")
    path = version["file"]
    if (
        name not in _WITNESSES
        or version.get("dataset") != name
        or version.get("availability") != "observed_at_only"
        or not re.fullmatch(rf"disclosure_review/confirmed_observations/{name}/[a-f0-9]{{64}}\.parquet", path)
        or not (source.parent / path).resolve().is_relative_to(source.parent.resolve())
    ):
        raise ValueError("Invalid observation receipt")
    payload = (source.parent / path).read_bytes()
    if hashlib.sha256(payload).hexdigest() != version["sha256"]:
        raise ValueError("Observation checksum mismatch")
    rows = pd.read_parquet(BytesIO(payload))
    contract = DEFAULT_CONTRACTS.get(name)
    keys = list(contract.storage_key)
    fields = [c for c in contract.field_names if c not in (*keys, "_source")]
    # A statement's report_type precedes pub_date in its storage key.
    period_col, pub_col = ("report_date", "pub_date") if name in _FILING_WITNESSES else ("date", "ann_date")
    period = parse_date_series(rows[period_col], errors="raise")
    published = parse_date_series(rows[pub_col], errors="raise")
    if (
        "report_type" in keys
        and not rows.report_type.astype("string").str.fullmatch(r"[1-9]\d*(?:\.0+)?", na=False).all()
    ):
        raise ValueError("Invalid report scope")
    if (
        not len(rows) == version["rows"] > 0
        or rows[keys].isna().any().any()
        or keys_for(rows, keys).has_duplicates
        or not period.le(published).all()
        or not published.dt.date.le(seen.tz_convert("Asia/Shanghai").date()).all()
        or not rows.observed_at.eq(seen).fillna(False).all()
        or not rows.verification_source.eq(_WITNESSES[name]).fillna(False).all()
        or rows[fields + [f"published_{f}" for f in fields]].isin([np.inf, -np.inf]).any().any()
    ):
        raise ValueError("Invalid observation data")
    return rows.loc[rows.observed_at <= cutoff, keys + fields + ["observed_at", "verification_source"]]


def accept_observation_version(source, name, report):
    """Resolve only whole, independently rechecked batches by a verified timed read."""
    info = report.get("confirmed_observations", {})
    count = report.get("existing_key_changes", 0)
    filing = name in _FILING_WITNESSES
    checks = report.get("existing_filing_checks" if filing else "nav_checks", {})
    if (
        name not in _WITNESSES
        or not count
        or report.get("state", "conflict") != "conflict"
        or not report.get("changed_fields")
        or any(report.get(k) for k in ("held", "conflicting_rows_held", "ambiguous_review_file", "warning"))
        or checks.get("incoming") != count
        or checks.get("published") != 0
        or checks.get("unconfirmed") != 0
        or (not filing and (checks.get("requests") != count or checks.get("errors") != 0))
        or info.get("rows") != count
        or not info.get("sha256")
    ):
        return
    version = dict(info, dataset=name, availability="observed_at_only")
    try:
        rows = read_observation_version(source, name, version, as_of=shanghai_now())
        keys = list(DEFAULT_CONTRACTS.get(name).storage_key)
        path = report["review_file"]
        if not re.fullmatch(rf"disclosure_review/existing_keys/{name}/[a-f0-9]{{64}}\.parquet", path):
            return
        reviewed = pd.read_parquet(source.parent / path)
        if len(rows) != count or not keys_for(rows, keys).equals(keys_for(reviewed, keys)):
            return
        for col in rows.columns.difference([*keys, "observed_at", "verification_source"]):
            if col not in reviewed:
                if rows[col].notna().any():
                    return
                continue
            same = rows[col].eq(reviewed[col]).fillna(False) | (rows[col].isna() & reviewed[col].isna())
            if not same.all():
                return
    except (KeyError, OSError, TypeError, ValueError, OverflowError):
        return
    report.update(
        state="checked",
        observation_version=version,
        versioned_key_changes=count,
        versioned_fields=report.pop("changed_fields"),
        existing_key_changes=0,
    )
