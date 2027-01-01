"""Version later observations without backdating an undated amendment."""

import hashlib
import re
from io import BytesIO

import numpy as np
import pandas as pd

from qdata.contracts import DEFAULT_CONTRACTS
from qdata.time_utils import parse_date_series, shanghai_now
from scripts.fulla_coverage import _quarantine, keys_for
from scripts.fulla_market_revisions import MARKET_WITNESSES, validate_market_observations

_FILING_WITNESSES = {"fina_indicator": "fina_indicator", "financial_income": "income"}
_WITNESSES = {**_FILING_WITNESSES, **MARKET_WITNESSES, "fund_nav": "fund_nav", "etf_nav_premium": "fund_nav"}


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
    if name in MARKET_WITNESSES:
        validate_market_observations(name, rows)
        period_col = pub_col = "date" if name == "chip_distribution" else "announce_date"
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
    key = "existing_filing_checks" if filing else "nav_checks"
    checks = report.get("market_checks" if name in MARKET_WITNESSES else key, {})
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


def _filing_cells(name, frame):
    """One long row per supplied measure, never fill values from another source."""
    contract = DEFAULT_CONTRACTS.get(name)
    keys = list(contract.storage_key)
    fields = [f.name for f in contract.fields if f.dtype == "float64"]
    if (
        frame[keys].isna().any().any()
        or keys_for(frame, keys).has_duplicates
        or frame[frame.columns.difference(keys + fields)].notna().any().any()
    ):
        raise ValueError("Invalid filing identity or unrecognized input")
    measures = frame.reindex(columns=fields)
    i, j = np.nonzero(measures.notna().to_numpy())
    cells = frame.iloc[i][keys].reset_index(drop=True)
    cells["field"] = np.asarray(fields)[j]
    cells["observed_value"] = measures.to_numpy(dtype=float, na_value=np.nan)[i, j]
    if not np.isfinite(cells.observed_value).all():
        raise ValueError("Nonfinite filing")
    return cells


def _field_changes(cells):
    # Exactly the same historical tolerance as fulla_coverage.unseen. The two
    # new endpoints must agree exactly, including on otherwise unchanged cells.
    same = np.isclose(cells.observed_value, cells.published_value, rtol=1e-10, atol=1e-12)
    return cells.loc[cells.published_value.notna() & ~same]


def record_field_observations(source, name, reviewed, pairs, stats):
    """Retain both current claims for all cells. Never build a replacement statement."""
    keys = list(DEFAULT_CONTRACTS.get(name).storage_key)
    old = pd.concat([prior for prior, _ in pairs], ignore_index=True)
    direct = pd.concat([issuer for _, issuer in pairs], ignore_index=True)
    try:
        cells = _filing_cells(name, reviewed)
        company = _filing_cells(name, direct)
        if (
            not keys_for(old, keys).equals(keys_for(reviewed, keys))
            or not keys_for(cells, [*keys, "field"]).equals(keys_for(company, [*keys, "field"]))
            or not cells.observed_value.eq(company.observed_value).all()
        ):
            return
        old.index = keys_for(old, keys)
        prior = old.reindex(columns=cells.field.unique()).stack()
        cells["published_value"] = prior.reindex(keys_for(cells, [*keys, "field"])).to_numpy(
            dtype=float, na_value=np.nan
        )
        cells["company_value"] = company.observed_value
        changes = _field_changes(cells)
        if changes.field.value_counts().to_dict() != stats["changed_fields"] or keys_for(
            changes, keys
        ).nunique() != len(reviewed):
            return
        seen = shanghai_now()
        cells = cells.assign(observed_at=seen, verification_source=_FILING_WITNESSES[name])
        path = _quarantine(source, name, "confirmed_field_observations", cells)
        evidence = (source.parent / path).read_bytes()
        saved = pd.read_parquet(BytesIO(evidence))
        if (
            not cells.columns.equals(saved.columns)
            or not (cells.eq(saved).fillna(False) | (cells.isna() & saved.isna())).all().all()
        ):
            return
        stats["confirmed_field_observations"] = {
            "rows": len(reviewed),
            "cells": len(cells),
            "changes": changes.field.value_counts().to_dict(),
            "observed_at": seen.isoformat(),
            "file": path,
            "sha256": hashlib.sha256(evidence).hexdigest(),
            "review_file": stats["review_file"],
            "review_sha256": hashlib.sha256((source.parent / stats["review_file"]).read_bytes()).hexdigest(),
        }
    except (KeyError, OSError, TypeError, ValueError, OverflowError):
        stats["existing_filing_checks"]["invalid_field_evidence"] = True


def _verified_table(source, label, name, path, digest):
    if not re.fullmatch(rf"disclosure_review/{label}/{name}/[a-f0-9]{{64}}\.parquet", path) or not (
        source.parent / path
    ).resolve().is_relative_to(source.parent.resolve()):
        raise ValueError("Invalid field evidence path")
    payload = (source.parent / path).read_bytes()
    if hashlib.sha256(payload).hexdigest() != digest:
        raise ValueError("Field evidence checksum mismatch")
    return pd.read_parquet(BytesIO(payload))


def read_field_observation_version(source, name, version, *, as_of):
    """Return only corrected cells in long form, visible at the actual observation time."""
    cutoff, seen = pd.Timestamp(as_of), pd.Timestamp(version["observed_at"])
    if (
        name not in _FILING_WITNESSES
        or version.get("dataset") != name
        or version.get("scope") != "field_changes"
        or version.get("availability") != "observed_at_only"
        or seen.tzinfo is None
        or cutoff.tzinfo is None
        or seen > shanghai_now()
    ):
        raise ValueError("Invalid field observation receipt")
    reviewed = _verified_table(
        source, "existing_keys", name, version["review_file"], version["review_sha256"]
    )
    cells = _verified_table(source, "confirmed_field_observations", name, version["file"], version["sha256"])
    keys = list(DEFAULT_CONTRACTS.get(name).storage_key)
    supplied = _filing_cells(name, reviewed)
    period = parse_date_series(reviewed.report_date, errors="raise")
    pub = parse_date_series(reviewed.pub_date, errors="raise")
    if (
        not len(reviewed) == version["rows"] > 0
        or not len(supplied) == len(cells) == version["cells"] > 0
        or not keys_for(supplied, [*keys, "field"]).equals(keys_for(cells, [*keys, "field"]))
        or not period.le(pub).all()
        or not pub.dt.date.le(seen.tz_convert("Asia/Shanghai").date()).all()
        or (
            "report_type" in keys
            and not reviewed.report_type.astype("string").str.fullmatch(r"[1-9]\d*(?:\.0+)?", na=False).all()
        )
        or not cells.observed_at.eq(seen).fillna(False).all()
        or not cells.verification_source.eq(_FILING_WITNESSES[name]).fillna(False).all()
        or not cells.observed_value.eq(supplied.observed_value).fillna(False).all()
        or not cells.company_value.eq(supplied.observed_value).fillna(False).all()
        or cells.published_value.isin([np.inf, -np.inf]).any()
    ):
        raise ValueError("Incomplete filing evidence")
    changes = _field_changes(cells)
    if (
        keys_for(changes, keys).nunique() != len(reviewed)
        or changes.field.value_counts().to_dict() != version["changes"]
    ):
        raise ValueError("Incomplete dispute coverage")
    return changes.loc[
        changes.observed_at <= cutoff,
        [*keys, "field", "published_value", "observed_value", "observed_at", "verification_source"],
    ]


def accept_field_observation_version(source, name, report):
    """Require a timed round trip covering every dispute, including mixed full/field batches."""
    count = report.get("existing_key_changes", 0)
    checks = report.get("existing_filing_checks", {})
    info = report.get("confirmed_field_observations", {})
    if (
        name not in _FILING_WITNESSES
        or not count
        or report.get("state", "conflict") != "conflict"
        or not checks.get("field_only")
        or checks.get("field_only") != checks.get("unconfirmed")
        or checks.get("incoming", 0) + checks["field_only"] != count
        or checks.get("published") != 0
        or any(report.get(k) for k in ("held", "conflicting_rows_held", "ambiguous_review_file", "warning"))
        or info.get("rows") != count
        or info.get("review_file") != report.get("review_file")
        or not report.get("changed_fields")
        or info.get("changes") != report["changed_fields"]
    ):
        return
    version = dict(info, dataset=name, availability="observed_at_only", scope="field_changes")
    try:
        changes = read_field_observation_version(source, name, version, as_of=shanghai_now())
        if changes.field.value_counts().to_dict() != report["changed_fields"]:
            return
    except (KeyError, OSError, TypeError, ValueError, OverflowError):
        return
    report.update(
        state="checked",
        field_observation_version=version,
        versioned_key_changes=count,
        versioned_fields=report.pop("changed_fields"),
        existing_key_changes=0,
    )
