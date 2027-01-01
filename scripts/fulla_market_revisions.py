"""Recheck changed cost distributions and pledge ratios without rewriting history."""

import re

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from qdata.contracts import DEFAULT_CONTRACTS
from qdata.time_utils import parse_datetime_series
from scripts.fulla_coverage import event_identity, files_for, keys_for
from scripts.fulla_optional import normalize_pledge

_CHIP = "chip_distribution"
MARKET_WITNESSES = {
    _CHIP: "cyq_perf",
    "equity_pledge": "pledge_detail",
    "stock_pledge_detail": "pledge_detail",
}
_COSTS = ["his_low", "cost_5pct", "cost_15pct", "cost_50pct", "cost_85pct", "cost_95pct", "his_high"]
_CHANGES = [*_COSTS, "weight_avg", "winner_rate"]


def _dates(values):
    stamp = parse_datetime_series(values, errors="raise")
    if stamp.dt.tz is not None or (values.notna() & ~stamp.eq(stamp.dt.normalize())).any():
        raise ValueError("Invalid market date")
    return stamp.dt.date


def _canonical(name, frame, *, group=False):
    """Normalize as in append. Reconstruct a rank only within a complete issuer/day."""
    contract = DEFAULT_CONTRACTS.get(name)
    keys = list(contract.storage_key)
    rows = frame.reindex(columns=[c for c in contract.field_names if c != "_source"]).reset_index(drop=True)
    for field in contract.fields:
        col = field.name
        if col == "_source":
            continue
        values = rows[col]
        if field.dtype == "date":
            rows[col] = _dates(values)
        elif field.dtype == "string":
            rows[col] = values.astype("string").str.strip().replace("", pd.NA)
        else:
            if pd.api.types.is_bool_dtype(values):
                raise ValueError("Invalid market number")
            rows[col] = pd.to_numeric(values, errors="raise").astype("Int64" if col == "rank" else "float64")
            if not np.isfinite(rows[col].dropna()).all():
                raise ValueError("Nonfinite market number")
    if name != _CHIP and group:
        rank = event_identity(name, rows.drop(columns="rank"))["rank"]
        if (rows["rank"].notna() & rows["rank"].ne(rank)).any():
            raise ValueError("Inconsistent pledge rank")
        rows["rank"] = rank
    if (
        rows.empty
        or rows[keys].isna().any().any()
        or rows.duplicated(keys).any()
        or not rows.symbol.str.fullmatch(r"[0-9]{6}\.(SH|SZ|BJ)", na=False).all()
    ):
        raise ValueError("Ambiguous market identity")
    return rows


def _chip_issues(rows):
    """Give the trial aggregate failure counts without leaking a symbol, date or quote."""
    tests = {
        "missing": rows[_CHANGES].isna().any(axis=1),
        "low_nonpositive": rows.his_low.le(0),
        "high_nonpositive": rows.his_high.le(0),
        "cost_nonpositive": rows[_COSTS[1:-1]].le(0).any(axis=1),
        "cost_below_low": rows.cost_5pct.lt(rows.his_low),
        "cost_above_high": rows.cost_95pct.gt(rows.his_high),
        "inverted_quantiles": rows[_COSTS[1:-1]].diff(axis=1).lt(0).any(axis=1),
        "average_below_low": rows.weight_avg.lt(rows.his_low),
        "average_above_high": rows.weight_avg.gt(rows.his_high),
        "winner_rate_outside_percent": ~rows.winner_rate.between(0, 100),
    }
    return {label: int(mask.sum()) for label, mask in tests.items() if mask.any()}


def _validate_values(name, rows):
    if name == _CHIP:
        if _chip_issues(rows):
            raise ValueError("Invalid cost distribution")
        return
    if (
        rows[["pledgee", "start_date", "pledge_shares", "pledge_ratio"]].isna().any().any()
        or not rows["rank"].gt(0).all()
        or not rows.pledge_shares.gt(0).all()
        or not rows.start_date.le(rows.announce_date).all()
        or not rows.pledge_ratio.between(0, 1).all()
    ):
        raise ValueError("Invalid pledge")
    for col in ("holding_ratio", "total_pledge_ratio"):
        if col in rows and not rows[col].dropna().between(0, 1).all():
            raise ValueError("Invalid holder ratio")
    for col in ("holding_shares", "total_shares_pledged", "total_shares"):
        if col in rows and rows[col].dropna().lt(0).any():
            raise ValueError("Negative share count")
    for col in ("end_date", "release_date"):
        data = rows.loc[rows[col].notna()]
        if not data.empty and data[col].lt(data.start_date).any():
            raise ValueError("Invalid pledge term")


def _differences(name, prior, current):
    """Every reported revision must change a permitted field at the original tolerance."""
    for rows in (prior, current):
        _validate_values(name, rows)
    allowed = _CHANGES if name == _CHIP else ["pledge_ratio"]
    if not prior.drop(columns=allowed).equals(current.drop(columns=allowed)):
        raise ValueError("Unverified pledge attributes or key change")
    changed = ~np.isclose(prior[allowed], current[allowed], atol=1e-12, rtol=1e-10)
    if not changed.any(axis=1).all():
        raise ValueError("Missing material revision")
    return {col: int(n) for col, n in zip(allowed, changed.sum(axis=0), strict=True) if n}


def validate_market_observations(name, rows):
    """Revalidate the archived and later claims from an observation receipt."""
    if name not in MARKET_WITNESSES:
        raise ValueError("Unknown market observation")
    contract = DEFAULT_CONTRACTS.get(name)
    keys = list(contract.storage_key)
    fields = [c for c in contract.field_names if c not in (*keys, "_source")]
    prior = rows[[*keys, *("published_" + c for c in fields)]].copy()
    prior.columns = [*keys, *fields]
    _differences(name, _canonical(name, prior), _canonical(name, rows[[*keys, *fields]]))


def _archive(source, name, requested):
    """Project only the contract columns, with the same date predicate as the conflict scan."""
    parts = []
    for path in files_for(source, name):
        filters = [("symbol", "in", requested.symbol.unique().tolist())]
        columns = None
        if name == _CHIP:
            schema = pq.read_schema(path)
            columns = ["symbol", "date", *_CHANGES]
            filters = None
            if pa.types.is_date(schema.field("date").type):
                filters = [("date", ">=", requested.date.min()), ("date", "<=", requested.date.max())]
        part = pd.read_parquet(path, columns=columns, filters=filters)
        if not part.empty:
            part = part.loc[part.symbol.astype("string").str.strip().isin(requested.symbol)]
            if not part.empty:
                parts.append(part)
    return pd.concat(parts, ignore_index=True)


def _groups(name, frame, day, requested):
    selected = frame.loc[frame.symbol.astype("string").str.strip().isin(requested.symbol)].copy()
    selected["symbol"] = selected.symbol.astype("string").str.strip()
    selected[day] = _dates(selected[day])
    index = pd.MultiIndex.from_frame(selected[["symbol", day]])
    matched = selected.loc[index.isin(pd.MultiIndex.from_frame(requested[["symbol", day]]))]
    return _canonical(name, matched, group=True)


def _witness(fetch, name, requested, day, checks):
    frames = []
    api = MARKET_WITNESSES[name]
    for symbol, session in requested[["symbol", day]].itertuples(index=False, name=None):
        stamp = session.strftime("%Y%m%d")
        params = {"trade_date": stamp} if name == _CHIP else {"start_date": stamp, "end_date": stamp}
        checks["requests"] += 1
        raw = fetch.pages(api, ts_code=symbol, **params)
        if raw.empty or raw.columns.has_duplicates or not raw.ts_code.eq(symbol).fillna(False).all():
            raise ValueError("Missing or mismatched issuer")
        stamp_col = "trade_date" if name == _CHIP else "ann_date"
        if not _dates(raw[stamp_col]).eq(session).fillna(False).all():
            raise ValueError("Unexpected witness date")
        if name == _CHIP:
            if len(raw) != 1:
                raise ValueError("Ambiguous cost distribution")
            frames.append(raw.rename(columns={"ts_code": "symbol", "trade_date": "date"}))
        else:
            if not {"holder_name", "pledge_amount", "p_total_ratio"} <= set(raw):
                raise ValueError("Incomplete pledge evidence")
            frames.append(normalize_pledge(raw))
    return _canonical(name, pd.concat(frames, ignore_index=True), group=True)


def verify_market_changes(fetch, source, name, frame, report):
    """Record all-or-none evidence. Only the separate verified receipt reader can accept it."""
    count = report.get("existing_key_changes", 0)
    if (
        name not in MARKET_WITNESSES
        or report.get("state") != "conflict"
        or not 0 < count <= (384 if name == _CHIP else 16)
        or not report.get("changed_fields")
        or any(report.get(k) for k in ("held", "ambiguous_review_file", "conflicting_rows_held", "warning"))
    ):
        return report
    checks = {"requests": 0, "incoming": 0, "published": 0, "unconfirmed": count, "errors": 0}
    result = {**report, "market_checks": checks}
    try:
        path = report["review_file"]
        if not re.fullmatch(rf"disclosure_review/existing_keys/{name}/[a-f0-9]{{64}}\.parquet", path):
            return result
        review = pd.read_parquet(source.parent / path)
        api = MARKET_WITNESSES[name]
        if "_source" in review and not review._source.eq(api).fillna(False).all():
            return result
        requested = _canonical(name, review)
        keys = list(DEFAULT_CONTRACTS.get(name).storage_key)
        day = keys[1]
        if (
            len(requested) != count
            or requested.duplicated(["symbol", day]).any()
            or not requested[day].between(fetch.start, min(fetch.end, fetch.observed)).all()
            or (name == _CHIP and not {s.strftime("%Y%m%d") for s in requested.date} <= set(fetch.days))
        ):
            return result
        checks["stage"] = "archive_read"
        prior = _archive(source, name, requested)
        checks["stage"] = "archive_keys"
        old = _groups(name, prior, day, requested).sort_values(keys, ignore_index=True)
        checks["stage"] = "incoming_keys"
        new = _groups(name, frame, day, requested).sort_values(keys, ignore_index=True)
        checks["stage"] = "group_alignment"
        if not old[keys].equals(new[keys]):
            return result
        # A rank by itself does not identify a pledge. Bind every tranche to
        # its full group, rejecting shifted ranks and any other terms changed.
        ids = keys_for(requested, keys)
        positions = keys_for(new, keys).get_indexer(ids)
        if (positions < 0).any() or not new.iloc[positions].reset_index(drop=True).equals(requested):
            return result
        other = ~keys_for(new, keys).isin(ids)
        if not old.loc[other].equals(new.loc[other]):
            return result
        archived = old.iloc[positions].reset_index(drop=True)
        checks["stage"] = "values"
        if name == _CHIP:
            for side, rows in (("published", archived), ("incoming", requested)):
                failures = _chip_issues(rows)
                if failures:
                    checks[side + "_invalid"] = failures
        if _differences(name, archived, requested) != report["changed_fields"]:
            return result
        checks["stage"] = "recheck"
        direct = _witness(fetch, name, requested, day, checks).sort_values(keys, ignore_index=True)
        if not direct.equals(new):
            if direct.equals(old):
                checks.update(published=count, unconfirmed=0)
            return result
        checks.update(incoming=count, unconfirmed=0, stage="receipt")
        from scripts.fulla_confirmed_observations import record_observations

        record_observations(source, name, [(archived, requested)], api, result)
        checks.pop("stage")
    except Exception as exc:
        # Provider exceptions can contain credentials. Keep the original dispute open.
        checks["errors"] += 1
        for kind, label in (
            (KeyError, "schema"),
            (ValueError, "invalid_data"),
            (TypeError, "data_type"),
            (OSError, "io"),
        ):
            if isinstance(exc, kind):
                checks["reason"] = label
                break
    return result
