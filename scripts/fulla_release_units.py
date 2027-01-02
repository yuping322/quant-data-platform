"""Correct proven forecast amount and release share unit errors in a disposable FullA backfill only.

Reproduce the FullA supplement units, requiring both the window and a second
security-specific read to agree before changing a single existing value.
"""

from __future__ import annotations

import hashlib
import json
import math
import os
from collections import Counter, defaultdict
from decimal import Decimal, InvalidOperation
from functools import lru_cache
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from qdata.contracts import DEFAULT_CONTRACTS
from qdata.providers._free_utils import is_valid_secucode
from qdata.time_utils import parse_date_series, shanghai_now
from scripts.fulla_coverage import _quarantine, files_for
from scripts.fulla_panels import _metadata
from scripts.fulla_snapshot import digest

_FORECAST = "performance_forecast"
_RELEASE = "restricted_release"
_BULK = {_FORECAST: "forecast_vip", _RELEASE: "share_float"}
_DETAIL = {_FORECAST: "forecast", _RELEASE: "share_float"}
_DATE = {_FORECAST: "announce_date", _RELEASE: "release_date"}
_RAW_DATE = {_FORECAST: "ann_date", _RELEASE: "float_date"}
_TARGET = {_FORECAST: ("net_profit_lower", "net_profit_upper"), _RELEASE: ("release_shares",)}
_RECEIPT = "_release_unit_evidence"
_VERSION = "release_units.v1"
_SCALE = 10_000


class _Hold(ValueError):
    """A fixed reason code, never an upstream message or an untrusted field."""


def _num(value):
    try:
        number = Decimal(str(value))
    except InvalidOperation:
        raise _Hold("missing_measure") from None
    if not number.is_finite() or not math.isfinite(float(number)):
        raise _Hold("nonfinite_measure")
    return number


def share_count(value):
    """Allow one adjacent binary64 value at an integer, never a fractional entitlement."""
    if pd.isna(value):
        return value
    number = float(value)
    if not math.isfinite(number) or number < 1 or number >= 2**53:
        return value
    nearest = float(round(number))
    return nearest if math.nextafter(nearest, number) == number else value


def _text(value):
    if pd.isna(value) or not str(value).strip() or str(value).strip() in {"-", "--"}:
        raise _Hold("missing_identity")
    return str(value).strip()


def _date(value):
    day = pd.to_datetime(str(value), format="mixed", errors="coerce")
    if pd.isna(day) or day != day.normalize() or day.tzinfo is not None:
        raise _Hold("invalid_date")
    return day.strftime("%Y%m%d")


_FORECAST_DETAILS = {"first_ann_date", "last_parent_net", "update_flag", "summary", "change_reason"}
_RELEASE_LABELS = {
    "holder_count",
    "holder_num",
    "holder_names",
    "holder_type",
    "shareholder_count",
    "holder_no",
    "release_holder",
    "release_holders",
    "float_holder",
    "float_holder_name",
    "release_holder_name",
    "holder_name_raw",
    "shareholder_names",
    "holders",
    "release_type",
    "float_type",
    "share_holder",
    "float_share",
    "float_ratio",
    "float_date",
    "ts_code",
    "shareholder_num",
    "shareholder_type",
    "release_num",
    "release_count",
    "release_actual",
    "ann_date",
    "update_flag",
    "holder_name_list",
    "release_shares_raw",
    "float_share_raw",
    "holder_name_count",
    "float_share_sum",
    "float_ratio_sum",
    "actual_release_shares",
    "stock_name",
    "stock_code",
    "_source_file",
    "_source_api",
    "_fetch_date",
}


def _forecast_text(row):
    values = [
        None if pd.isna(row.get(field)) else str(row[field]).strip()
        for field in ("update_flag", "summary", "change_reason")
    ]
    return hashlib.sha256(json.dumps(values, allow_nan=False).encode()).hexdigest()


def _forecast_details(row):
    extra = _extra(_FORECAST, row)
    if not extra:
        return None
    if not (_FORECAST_DETAILS - {"change_reason"} <= extra <= _FORECAST_DETAILS):
        raise _Hold("extra_archive_fields")
    _text(row["update_flag"])
    _text(row["summary"])
    return _date(row["first_ann_date"]), _num(row["last_parent_net"]), _forecast_text(row)


def _signature(name, records):
    """A complete, order-independent multiset at the raw disclosure grain."""
    rows = []
    identities = set()
    identity: tuple[str, ...]
    for row in records:
        ann = _date(row.get("ann_date"))
        if name == _FORECAST:
            identity = (_date(row.get("end_date")),)
            item = (
                *identity,
                _text(row.get("type")),
                _date(row["first_ann_date"]) if pd.notna(row.get("first_ann_date")) else None,
                _num(row["last_parent_net"]) if pd.notna(row.get("last_parent_net")) else None,
                _forecast_text(row),
                *(
                    _num(row.get(c))
                    for c in ("net_profit_min", "net_profit_max", "p_change_min", "p_change_max")
                ),
            )
        else:
            if ann > _date(row["float_date"]):
                raise _Hold("late_announcement")
            identity = (ann, _text(row.get("holder_name")), _text(row.get("share_type")))
            amount, ratio = _num(row.get("float_share")), _num(row.get("float_ratio"))
            if amount <= 0 or not 0 <= ratio <= 100:
                raise _Hold("invalid_release")
            item = (*identity, _num(share_count(amount)), ratio)
        if identity in identities:
            raise _Hold("repeated_component")
        identities.add(identity)
        rows.append(item)
    if not rows:
        raise _Hold("missing_reference")
    if name == _RELEASE and len({item[0] for item in rows}) != 1:
        # The archive has no announcement dimension to distinguish revisions.
        raise _Hold("ambiguous_announcement")
    return sorted(rows)


def _groups(raw, name, first, last, symbol=None):
    groups = defaultdict(list)
    for row in raw.to_dict("records"):
        code = _text(row.get("ts_code"))
        day = _date(row.get(_RAW_DATE[name]))
        if not first <= day <= last or (symbol is not None and symbol != code):
            raise _Hold("ignored_scope")
        groups[code, day].append(row)
    return groups


def _total_shares(client, day, stats):
    """One independently paged denominator per session. daily_basic.total_share is 万股."""
    stats["capital_requests"] += 1
    try:
        data = client.pages(
            "daily_basic", trade_date=day, fields="ts_code,trade_date,total_share", limit=5000
        )
    except Exception:
        return {}
    if data.empty or not {"ts_code", "trade_date", "total_share"} <= set(data):
        return {}
    days = parse_date_series(data.trade_date).dt.strftime("%Y%m%d")
    if not days.eq(day).fillna(False).all():
        return {}
    unique = data.loc[~data.ts_code.duplicated(keep=False)]
    return unique.set_index("ts_code").total_share.to_dict()


def _confirm_shares(signature, total, stats):
    # share_float reports shares, per Tushare doc 160. Require each leg to
    # reproduce its disclosed percentage at four decimal places or better.
    if pd.isna(total):
        raise _Hold("missing_total_shares")
    capital = _num(total) * _SCALE
    if capital <= 0 or capital % 1:
        raise _Hold("invalid_total_shares")

    def agrees(scale):
        return sum(item[-2] for item in signature) * scale <= capital and all(
            ratio > 0 and abs(value * scale * 100 / capital - ratio) <= Decimal("0.00005")
            for *_, value, ratio in signature
        )

    shares, lots = agrees(1), agrees(_SCALE)
    unit = (
        "shares" if shares and not lots else "ten_thousand_shares" if lots and not shares else "inconclusive"
    )
    counts = stats["share_unit_checks"]
    counts[unit] = counts.get(unit, 0) + 1
    if unit != "shares":
        raise _Hold("unexpected_share_unit" if lots else "capital_ratio_conflict")
    return capital


def _claim(name, row, signature):
    """A forecast is in 万元, whereas share_float already reports individual shares."""
    wrong: tuple[Any, ...]
    correct: tuple[Any, ...]
    if name == _FORECAST:
        match = [record for record in signature if record[0] == row["period"]]
        if not match:
            raise _Hold("missing_period")
        _, kind, first, prior, text_digest, low, high, lower, upper = match[0]
        details = _forecast_details(row)
        if details and details != (first, prior, text_digest):
            raise _Hold("forecast_revision_conflict")
        if first and first > row["announce_date"]:
            raise _Hold("late_first_announcement")
        if kind != _text(row.get("forecast_type")):
            raise _Hold("forecast_type_conflict")
        if (lower, upper) != (_num(row.get("change_ratio_lower")), _num(row.get("change_ratio_upper"))):
            raise _Hold("ratio_conflict")
        wrong, correct = (low, high), (low * _SCALE, high * _SCALE)
    else:
        if pd.notna(row.get("release_market_value")):
            raise _Hold("unverified_market_value")
        amount = sum(item[-2] for item in signature)
        ratio = sum(item[-1] for item in signature)
        # Match exact decimal sums or their actual persisted binary representation.
        persisted = _num(math.fsum(float(item[-1]) for item in signature))
        if ratio > 100 or _num(row.get("release_ratio")) not in {ratio, persisted}:
            raise _Hold("ratio_conflict")
        if any(item[-2] % 1 for item in signature):
            raise _Hold("fractional_shares")
        wrong, correct = (amount * _SCALE,), (amount,)
    stored = tuple(_num(row.get(field)) for field in _TARGET[name])
    if not any(correct):
        raise _Hold("indeterminate_scale")
    if stored == correct:
        return None
    if stored != wrong:
        raise _Hold("amount_conflict")
    if any(_num(float(value)) != value for value in correct):
        raise _Hold("inexact_conversion")
    return dict(zip(_TARGET[name], map(float, correct), strict=True))


def _identity(name, row):
    return [
        str(row["symbol"]).strip(),
        *(row[key] for key in DEFAULT_CONTRACTS.get(name).storage_key if key != "symbol"),
    ]


def _receipt(name, row, signature, capital):
    # Keep the original numbers with the row, including across annual compaction.
    raw = json.dumps(signature, default=str, allow_nan=False, ensure_ascii=False, separators=(",", ":"))
    proof = {
        "version": _VERSION,
        "key": _identity(name, row),
        "source": row["_source"],
        "references": [_BULK[name], _DETAIL[name]],
        "observed_at": shanghai_now().isoformat(),
        "announcement": signature[0][0] if name == _RELEASE else row["announce_date"],
        "components": len(signature),
        "sha256": hashlib.sha256(raw.encode()).hexdigest(),
        "original": {field: str(row[field]) for field in _TARGET[name]},
    }
    if name == _RELEASE:
        proof.update(total_shares=str(capital), denominator="daily_basic.total_share*10000")
        if field := _holder_field(name, row):
            proof["holder_digest"] = _holder_digest(row, field)
    elif details := _forecast_details(row):
        proof["forecast_detail"] = list(map(str, details))
    return json.dumps(proof, sort_keys=True, allow_nan=False)


def original_values(name, row):
    """Return the exact pre-conversion values only for the unchanged, identified row."""
    proof = json.loads(row[_RECEIPT])
    key = [str(row["symbol"]), _date(row[_DATE[name]])]
    if name == _FORECAST:
        key.append(_date(row["period"]))
        details = _forecast_details(row)
        if proof.get("forecast_detail") != (list(map(str, details)) if details else None):
            raise ValueError("Mismatched forecast revision evidence")
    if (
        proof["version"] != _VERSION
        or proof.get("holder_digest") != _holder_digest(row, _holder_field(name, row))
        or proof["key"] != key
        or proof["source"] != row["_source"]
        or proof["references"] != [_BULK[name], _DETAIL[name]]
        or set(proof["original"]) != set(_TARGET[name])
        or any(
            (
                _num(proof["original"][c]) * _SCALE
                if name == _FORECAST
                else _num(proof["original"][c]) / _SCALE
            )
            != _num(row[c])
            for c in _TARGET[name]
        )
    ):
        raise ValueError("Mismatched release unit evidence")
    return {field: float(value) for field, value in proof["original"].items()}


_METADATA = {"_fetched_at", "_updated_at", "_ingested_at", "_ingest_time", "created_at", "updated_at"}


def _extra(name, row):
    fields = set(DEFAULT_CONTRACTS.get(name).field_names)
    return {c for c in set(row.keys()) - fields - {_RECEIPT} - _METADATA if pd.notna(row[c])}


_HOLDER_FIELDS = {"holder_name", "shareholder_name", "shareholder", "holder"}


def _holder_field(name, row):
    """Recognize a complete legacy identity, never an unknown extra measure."""
    if name != _RELEASE:
        return None
    extra = _extra(name, row)
    holders = extra & _HOLDER_FIELDS
    if len(holders) == 1 and extra == {"announce_date", "share_type", *holders}:
        return next(iter(holders))
    return None


def _holder_digest(row, field):
    if not field:
        return None
    original = [field, _date(row["announce_date"]), _text(row[field]), _text(row["share_type"])]
    return hashlib.sha256(json.dumps(original, allow_nan=False).encode()).hexdigest()


def _verify_holder(row, field, signature):
    # The contract has one row per issuer/day. A single detailed archive
    # row cannot attest to an aggregate of multiple holders, even on a tie.
    if len(signature) != 1:
        raise _Hold("multiple_release_components")
    identity = (_date(row["announce_date"]), _text(row[field]), _text(row["share_type"]))
    if identity != signature[0][:3]:
        raise _Hold("holder_identity_conflict")


def _eligible(name, row):
    if not is_valid_secucode(str(row.get("symbol"))):
        raise _Hold("invalid_symbol")
    if pd.notna(row.get(_RECEIPT)):
        try:
            original_values(name, row)
        except (ValueError, TypeError, KeyError):
            raise _Hold("inconsistent_receipt") from None
        return False
    # Historical FullA rows can carry the provider name without an endpoint.
    # They still need the exact archive projection, documented unit ratio and
    # independent issuer lookup. Preserve this original label in the receipt.
    sources = {"tushare", _BULK[name], _DETAIL[name], f"tushare.{_BULK[name]}", f"tushare.{_DETAIL[name]}"}
    if pd.isna(row.get("_source")):
        raise _Hold("missing_source")
    if row["_source"] not in sources:
        raise _Hold("unverified_source")
    if name == _FORECAST:
        _forecast_details(row)
    elif _extra(name, row) and not _holder_field(name, row):
        raise _Hold("extra_archive_fields")
    return True


def _month(name, rows, client, stats, blocked):
    first = min(row[_DATE[name]] for _, row in rows)
    last = max(row[_DATE[name]] for _, row in rows)
    stats["batch_requests"] += 1
    try:
        raw = client.pages(_BULK[name], start_date=first, end_date=last, limit=1000)
    except Exception:
        yield from ((pos, "batch_error", None) for pos, _ in rows)
        return
    try:
        groups = _groups(raw, name, first, last)
    except _Hold as error:
        yield from ((pos, str(error), None) for pos, _ in rows)
        return
    pending = defaultdict(list)

    @lru_cache(maxsize=31)
    def totals(day):
        return _total_shares(client, day, stats)

    for pos, row in rows:
        key = row["symbol"], row[_DATE[name]]
        try:
            signature = _signature(name, groups.get(key, []))
            capital = None
            if name == _RELEASE:
                capital = _confirm_shares(signature, totals(key[1]).get(key[0]), stats)
            if pos in blocked:
                # An unknown archive source can contribute only to a source-unit
                # diagnostic. It can never reach a correction or company lookup.
                yield pos, blocked[pos], None
                continue
            holder = _holder_field(name, row)
            if holder:
                _verify_holder(row, holder, signature)
            corrected = _claim(name, row, signature)
        except _Hold as error:
            yield pos, str(error), None
            continue
        if corrected is None and not holder and not _extra(name, row):
            yield pos, "current", None
        else:
            pending[key].append((pos, row, signature, corrected, capital))

    # Detailed legacy rows require a second lookup even for unchanged amounts.
    failures = 0
    for (symbol, day), claims in pending.items():
        reason = "lookup_budget"
        if failures < 3:
            stats["company_requests"] += 1
            try:
                raw = client.pages(_DETAIL[name], ts_code=symbol, **{_RAW_DATE[name]: day}, limit=1000)
            except Exception:
                failures += 1
                reason = "company_error"
            else:
                failures = 0
                try:
                    records = _groups(raw, name, day, day, symbol).get((symbol, day), [])
                    direct = _signature(name, records)
                    reason = "" if direct == claims[0][2] else "component_conflict"
                except _Hold as error:
                    reason = str(error)
        for pos, row, signature, corrected, capital in claims:
            if reason:
                yield pos, reason, None
            elif corrected is None:
                yield pos, "current", None
            else:
                yield pos, "converted", {**corrected, _RECEIPT: _receipt(name, row, signature, capital)}


def _stage(table, edits):
    """Sparse Arrow updates preserve every unrelated value, null, and original type."""
    positions = sorted(edits)
    mask = pa.array([i in edits for i in range(len(table))])
    for field in edits[positions[0]]:
        if field not in table.column_names:
            if field != _RECEIPT:
                raise ValueError("Missing archived field")
            table = table.append_column(field, pa.nulls(len(table), type=pa.string()))
        old = table[field].combine_chunks()
        values = [edits[i][field] for i in positions]
        replacement = pa.array(values, type=old.type)
        if replacement.to_pylist() != values:
            raise ValueError("Inexact release unit storage")
        column = pc.replace_with_mask(old, mask, replacement)
        table = table.set_column(table.column_names.index(field), table.schema.field(field), column)
    return table


def run(source, start, stop, client):
    """Bound lookups to the requested months and stage verified shards before replacement."""
    if start > stop or stop > shanghai_now().date():
        raise ValueError("Invalid release unit window")
    reports = []
    pending: list[tuple[Path, Path, str]] = []
    with TemporaryDirectory(dir=source, prefix=".release-units-") as work:
        for name, day in _DATE.items():
            paths = files_for(source, name)
            if not paths:
                continue
            stats = _metadata(source, name)
            stats.update(maintenance="release_units", batch_requests=0, company_requests=0)
            if name == _RELEASE:
                stats.update(capital_requests=0, share_unit_checks={})
            reports.append(stats)
            rows, fingerprints = {}, {}
            keys = list(DEFAULT_CONTRACTS.get(name).storage_key)
            for path in paths:
                file = pq.ParquetFile(path)
                dates = parse_date_series(file.read(columns=[day]).to_pandas()[day], errors="raise")
                included = dates.between(pd.Timestamp(start), pd.Timestamp(stop))
                if not included.any():
                    continue
                fingerprints[path] = digest(path)
                data = file.read().to_pandas().reset_index(drop=True)
                data[day] = dates.reset_index(drop=True).dt.strftime("%Y%m%d")
                if name == _FORECAST:
                    data["period"] = parse_date_series(data.period).dt.strftime("%Y%m%d")
                for i, row in data.loc[included.to_numpy()].to_dict("index").items():
                    rows[path, i] = row
            counts = Counter(tuple(_identity(name, row)) for row in rows.values())
            months = defaultdict(list)
            edits: defaultdict[Path, dict[int, dict]] = defaultdict(dict)
            results = {}
            for pos, row in rows.items():
                identity = tuple(_identity(name, row))
                if any(pd.isna(item) for item in identity):
                    results[pos] = "invalid_key"
                elif counts[identity] != 1:
                    results[pos] = "duplicate_key"
                else:
                    try:
                        if _eligible(name, row):
                            months[row[day][:6]].append((pos, row))
                        else:
                            results[pos] = "previously_converted"
                    except _Hold as error:
                        results[pos] = str(error)
                        if name == _RELEASE and str(error) in {
                            "missing_source",
                            "unverified_source",
                            "extra_archive_fields",
                        }:
                            months[row[day][:6]].append((pos, row))
            blocked = results.copy()
            for batch in months.values():
                for pos, reason, update in _month(name, batch, client, stats, blocked):
                    results[pos] = blocked.get(pos, reason)
                    if pos in blocked and update:
                        raise ValueError("Unverified release source")
                    if update:
                        edits[pos[0]][pos[1]] = update
            reasons = Counter(results.values())
            stats.update(
                window_rows=len(rows),
                converted_rows=reasons.pop("converted", 0),
                current_rows=reasons.pop("current", 0),
                previously_converted=reasons.pop("previously_converted", 0),
            )
            # Report fixed provider categories only, never arbitrary source labels.
            known = {"tushare", "tushare_pro", "akshare", "eastmoney", "em"}
            labels: Counter[str] = Counter()
            extras: Counter[str] = Counter()
            for pos, reason in results.items():
                if reason == "extra_archive_fields":
                    from scripts.fulla_filing_resolution import _DIAGNOSTIC_COLUMNS

                    for col in _extra(name, rows[pos]):
                        known_fields = (
                            _DIAGNOSTIC_COLUMNS
                            | _HOLDER_FIELDS
                            | _RELEASE_LABELS
                            | {"first_ann_date", "first_announce_date", "last_parent_net", "last_net_profit"}
                        )
                        extras[col if col in known_fields else "other"] += 1
                if reason == "unverified_source":
                    label = str(rows[pos]["_source"]).lower()
                    labels[label if label in known else "other"] += 1
            stats.update(
                unverified_unit_rows=sum(reasons.values()),
                unit_unverified_reasons=dict(reasons),
                unmatched_source_counts=dict(labels),
                unmatched_field_counts=dict(extras),
                complete=not reasons,
            )
            if reasons:
                review = pd.DataFrame(
                    [
                        {**dict(zip(keys, _identity(name, rows[pos]), strict=True)), "reason": reason}
                        for pos, reason in results.items()
                        if reason in reasons
                    ]
                )
                stats["review_file"] = _quarantine(source, name, "release_units", review)
            for path, updates in edits.items():
                target = Path(work) / f"{len(pending)}.parquet"
                table = _stage(pq.ParquetFile(path).read(), updates)
                pq.write_table(table, target, compression="zstd")
                if not pq.ParquetFile(target).read().equals(table):
                    raise ValueError("Failed release unit readback")
                pending.append((target, path, fingerprints[path]))
                stats["replaced_files"].append(path.relative_to(source).as_posix())
        if any(digest(path) != before for _, path, before in pending):
            raise ValueError("Concurrent release archive modification")
        for staged, path, _ in pending:
            os.replace(staged, path)
    return reports
