"""Corroborate tied rankings and unreported counts using public shareholder disclosures."""

import hashlib
import re
import time
from io import BytesIO

import pandas as pd
import requests

from qdata.providers._free_utils import is_valid_secucode, normalize_cn_symbol
from qdata.time_utils import parse_date_series, shanghai_now
from scripts.fulla_coverage import _quarantine
from scripts.fulla_events import REPORT_URL, _request
from scripts.fulla_filing_resolution import _FILING, _company_holders, _holder_payload

_RANKS = "RPT_DMSK_HOLDERS"
_COUNTS = ("RPT_HOLDERNUM_DET", "RPT_HOLDERNUMLATEST")


class _NoWitness(ValueError):
    """The requested public filing is not available for this exact window."""


def _report(session, report, identity, deadline):
    """Require an untruncated, single-security response for the same dated filing."""
    symbol, period, pub = identity
    query = f'(SECURITY_CODE="{symbol[:6]}")'
    if report != _COUNTS[1]:
        query += f"(END_DATE='{period}')"
    params = {
        "reportName": report,
        "columns": "ALL",
        "filter": query,
        "pageSize": 50,
        "pageNumber": 1,
        "source": "WEB",
        "client": "WEB",
        "sortColumns": "NOTICE_DATE,SECURITY_CODE,RANK" if report == _RANKS else "END_DATE",
        "sortTypes": "-1,1,1" if report == _RANKS else "-1",
    }
    response = _request(session, REPORT_URL, params, deadline)
    if response.get("code") == 9201:
        raise _NoWitness("missing_statement")
    payload = response.get("result") or {}
    rows = pd.DataFrame(payload.get("data") or [])
    if (
        response.get("success") is not True
        or response.get("code") != 0
        or payload.get("pages") != 1
        or not 0 < len(rows) == payload.get("count") <= 50
    ):
        raise ValueError("Incomplete public shareholder statement")
    dates = rows.NOTICE_DATE if report == _RANKS else rows.HOLD_NOTICE_DATE
    if (
        not rows.SECURITY_CODE.astype("string").eq(symbol[:6]).fillna(False).all()
        or not parse_date_series(rows.END_DATE).dt.date.eq(period).all()
        or not parse_date_series(dates).dt.date.eq(pub).all()
    ):
        raise _NoWitness("other_date_or_security")
    return rows


def _ranks(fetch, group, identity, lookup):
    """The issuer query must confirm every source field before attaching an explicit public rank."""
    symbol, period, pub = identity
    issuer = _company_holders(
        "top_shareholders", "top10_holders", fetch.pages, symbol, period.strftime("%Y%m%d")
    )
    if issuer.empty or not issuer.symbol.eq(symbol).fillna(False).all():
        raise _NoWitness("issuer_scope")
    dates = parse_date_series(issuer.pub_date).dt.date
    same_period = parse_date_series(issuer.report_date).dt.date.eq(period)
    if (same_period & dates.isna()).any():
        raise _NoWitness("issuer_undated")
    issuer = issuer.loc[same_period & dates.eq(pub)]
    fields = list(group.columns.difference(_FILING))
    if not _holder_payload(issuer, fields).equals(_holder_payload(group, fields)):
        raise _NoWitness("issuer_payload")
    witness = lookup(_RANKS).rename(
        columns={
            "HOLDER_NAME": "shareholder_name",
            "HOLD_NUM": "holding_shares",
            "RANK": "rank",
        }
    )
    columns = ["shareholder_name", "holding_shares"]
    ranked = _holder_payload(witness, [*columns, "rank"])
    if not ranked[columns].equals(_holder_payload(group, columns)):
        raise _NoWitness("public_holdings")
    if "HOLD_NUM_CHANGE" in witness:
        changes = _holder_payload(
            witness.rename(columns={"HOLD_NUM_CHANGE": "change"}), ["shareholder_name", "change"]
        )
        incoming = _holder_payload(group, ["shareholder_name", "change"])
        both = incoming.change.notna() & changes.change.notna()
        if not changes.change[both].equals(incoming.change[both]):
            raise _NoWitness("public_change")
    ordered = ranked.sort_values("rank")
    if (
        ordered["rank"].tolist() != list(range(1, len(group) + 1))
        or not ordered.holding_shares.is_monotonic_decreasing
    ):
        # Both sources can report a true tie. A rank is then unsuitable as a
        # unique identifier. Retain the original tied ranks under named keys.
        expected = ranked.holding_shares.rank(method="min", ascending=False)
        if len(ranked) >= 10 and expected.duplicated().any() and ranked["rank"].eq(expected).all():
            return None
        raise _NoWitness("public_ranks")
    return group.shareholder_name.map(ranked.set_index("shareholder_name")["rank"])


def read_confirmed_ties(source, receipt, *, as_of):
    """Read an explicit, verified whole-filing receipt by holder name, never by position."""
    path = receipt["file"]
    stamp, cutoff = pd.Timestamp(receipt["observed_at"]), pd.Timestamp(as_of)
    if (
        not re.fullmatch(r"disclosure_review/named_ties/top_shareholders/[a-f0-9]{64}\.parquet", path)
        or not (source.parent / path).resolve().is_relative_to(source.parent.resolve())
        or stamp.tzinfo is None
        or cutoff.tzinfo is None
        or stamp > shanghai_now()
    ):
        raise ValueError("Invalid named filing receipt")
    raw = (source.parent / path).read_bytes()
    if hashlib.sha256(raw).hexdigest() != receipt["sha256"]:
        raise ValueError("Named filing digest mismatch")
    rows = pd.read_parquet(BytesIO(raw))
    groups = rows.groupby(_FILING, sort=False)
    ranks = groups.holding_shares.rank(method="min", ascending=False)
    dates = parse_date_series(rows.pub_date, errors="raise")
    names = rows.shareholder_name.astype("string").str.strip()
    if (
        not len(rows) == receipt["rows"] > 0
        or not groups.ngroups == receipt["filings"] > 0
        or rows[[*_FILING, "rank", "holding_shares", "shareholder_name"]].isna().any().any()
        or not names.str.len().gt(0).all()
        or rows.assign(shareholder_name=names).duplicated([*_FILING, "shareholder_name"]).any()
        or groups.size().lt(10).any()
        or not rows.holding_shares.between(1, 2**53).all()
        or not rows.holding_shares.mod(1).eq(0).all()
        or not rows["rank"].eq(ranks).all()
        or not groups["rank"].nunique().lt(groups.size()).all()
        or not dates.ge(parse_date_series(rows.report_date, errors="raise")).all()
        or not dates.dt.date.le(stamp.tz_convert("Asia/Shanghai").date()).all()
        or not rows.observed_at.eq(stamp).fillna(False).all()
        or not rows.witness.eq(_RANKS).fillna(False).all()
    ):
        raise ValueError("Invalid named filing evidence")
    return rows.loc[rows.observed_at <= cutoff].reset_index(drop=True)


def _count(fetch, group, identity, lookup):
    """Only replace a confirmed absence. A conflicting positive number always blocks the repair."""
    if len(group) != 1 or not (group.num_shareholders.isna() | group.num_shareholders.eq(0)).all():
        raise _NoWitness("disputed_original_count")
    symbol, period, pub = identity
    day = pub.strftime("%Y%m%d")
    for params in ({"ts_code": symbol}, {"start_date": day, "end_date": day}):
        raw = fetch.pages("stk_holdernumber", **params)
        same_company = raw.ts_code.eq(symbol).fillna(False)
        same_pub = parse_date_series(raw.ann_date).dt.date.eq(pub)
        if not (same_company if "ts_code" in params else same_pub).all():
            raise _NoWitness("count_lookup_scope")
        matches = same_company & same_pub & parse_date_series(raw.end_date).dt.date.eq(period)
        values = pd.to_numeric(raw.loc[matches, "holder_num"], errors="raise")
        if len(values) != 1 or values.fillna(0).item() != 0:
            raise _NoWitness("count_lookup_disagrees")
    counts = []
    for report in _COUNTS:
        row = lookup(report)
        if len(row) != 1:
            raise _NoWitness("multiple_public_counts")
        value = float(row.HOLDER_NUM.item())
        if not 0 < value <= 2**53 or not value.is_integer():
            raise _NoWitness("invalid_public_count")
        if float(row.PRE_HOLDER_NUM.item()) + float(row.HOLDER_NUM_CHANGE.item()) != value:
            raise _NoWitness("unreconciled_count_change")
        counts.append(int(value))
    if counts[0] != counts[1]:
        raise _NoWitness("different_public_counts")
    return counts[0]


def check_holder_witnesses(fetch, name, rows, filing, reasons):
    """Preserve unresolved groups. All successful repairs still face the full archive gate."""
    ranked = name == "top_shareholders"
    reason = "ambiguous_key" if ranked else "invalid_count"
    candidates = rows.loc[reasons.loc[rows.index].eq(reason).fillna(False)]
    if candidates.empty:
        return {}
    checks = {"checked": 0, "verified": 0, "errors": 0}
    field = "rank" if ranked else "num_shareholders"
    witness = _RANKS if ranked else "+".join(_COUNTS)
    deadline = time.monotonic() + 60
    evidence = []
    ties = []
    with requests.Session() as session:
        for identity, group in candidates.groupby(_FILING, sort=False):
            symbol, period, pub = identity
            if checks["errors"] >= 3 or checks["checked"] >= 20 or time.monotonic() > deadline:
                break
            if (
                not is_valid_secucode(symbol)
                or normalize_cn_symbol(symbol[:6])[1] != symbol
                or not fetch.start <= pub <= fetch.end
                or period > pub
                or filing.eq(filing.at[group.index[0]]).sum() != len(group)
            ):
                continue
            checks["checked"] += 1

            def lookup(report, identity=identity):
                return _report(session, report, identity, deadline)

            try:
                value = (_ranks if ranked else _count)(fetch, group, identity, lookup)
            except _NoWitness as exc:
                # Report only fixed aggregate categories, never issuer identifiers.
                reason = str(exc)
                rejected = checks.setdefault("rejected_filings", {})
                rejected[reason] = rejected.get(reason, 0) + 1
                if reason in {"missing_statement", "other_date_or_security"}:
                    checks["unmatched"] = checks.get("unmatched", 0) + 1
                continue
            except Exception:
                checks["errors"] += 1
                continue
            if ranked and value is None:
                ties.append(group.copy())
                continue
            proof = group.copy()
            proof["verified_" + field] = value
            evidence.append(proof)
            checks["verified"] += 1
    if ties:
        # Keep these out of the fixed rank-key table. Store the complete
        # declaration and require a caller-supplied point in time.
        seen = shanghai_now()
        named = pd.concat(ties, ignore_index=True).assign(witness=_RANKS, observed_at=seen)
        path = _quarantine(fetch.source, name, "named_ties", named)
        receipt = {
            "file": path,
            "observed_at": seen.isoformat(),
            "rows": len(named),
            "filings": len(ties),
            "sha256": hashlib.sha256((fetch.source.parent / path).read_bytes()).hexdigest(),
        }
        try:
            saved = read_confirmed_ties(fetch.source, receipt, as_of=seen)
            pd.testing.assert_frame_equal(saved, named, check_dtype=False, check_exact=True)
        except (AssertionError, KeyError, TypeError, ValueError, OverflowError):
            # A bad receipt must not suppress a valid filing elsewhere in the batch.
            checks["errors"] += 1
        else:
            checks["named_ties"] = receipt
    if evidence:
        verified = pd.concat(evidence).assign(witness=witness, observed_at=shanghai_now())
        checks["witness"] = witness
        checks["evidence"] = _quarantine(fetch.source, name, "verified_holders", verified)
        rows.loc[verified.index, field] = verified["verified_" + field]
        reasons.loc[verified.index] = pd.NA
    return {"public_holder_checks": checks}
