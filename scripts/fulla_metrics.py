"""Date-bounded metrics repair for a disposable FullA compatibility tree.

Do not infer units from magnitudes or from a filename. Both fractional and
percentage-point producers have written FullA archives. Compare to an
independent, dated observation and keep the original value if unresolved.
"""

from __future__ import annotations

import os
from functools import lru_cache
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb
import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from qdata.providers.tushare import _normalize_block_trade, _normalize_north_money
from qdata.time_utils import parse_date_series
from scripts.fulla_coverage import files_for
from scripts.fulla_panels import _metadata
from scripts.fulla_prefetch import ordered_pages
from scripts.fulla_sessions import UNIT_VERSION


def _reference(source, name):
    """Keep at most one year of the dated denominator in memory."""
    paths = [str(path) for path in files_for(source, name)]
    requested = ["turnover_rate"] if name == "daily_basic" else ["close"]

    @lru_cache(maxsize=1)
    def year(number):
        if not paths:
            return pd.DataFrame()
        with duckdb.connect(config={"threads": 2, "memory_limit": "1GB"}) as db:
            relation = db.read_parquet(paths, union_by_name=True, hive_partitioning=False)
            cols = [c for c in requested if c in relation.columns]
            if not cols:
                return pd.DataFrame()
            projected = relation.filter(f"year(date::date) = {int(number)}").project(
                ", ".join(["symbol", "date::date AS day", *cols])
            )
            if name == "stock_daily" and "adjust" in relation.columns:
                rate = ", turnover_rate" if "turnover_rate" in relation.columns else ""
                projected = relation.filter(f"year(date::date) = {int(number)} AND adjust = 'none'").project(
                    "symbol, date::date AS day, close, close AS unadjusted_close" + rate
                )
            block = projected.df().set_index(["symbol", "day"])
            if not block.index.is_unique:
                raise ValueError(f"Duplicate {name} reference key for {number}")
            return block

    def lookup(frame, dates, mask, column):
        result = pd.Series(np.nan, index=frame.index)
        for number, days in dates.loc[mask].groupby(dates.dt.year):
            block = year(number)
            if column not in block:
                continue
            keys = pd.MultiIndex.from_arrays([frame.symbol.loc[days.index], days])
            result.loc[days.index] = block[column].reindex(keys).to_numpy()
        return result

    return lookup


def _source_window(client, name, period, start, stop):
    first = max(start, period.start_time.date())
    last = min(stop, period.end_time.date())
    api = "moneyflow_hsgt" if name == "north_money" else "block_trade"
    raw = client.pages(api, start_date=first.strftime("%Y%m%d"), end_date=last.strftime("%Y%m%d"), limit=1000)
    if raw.empty:
        return raw
    days = parse_date_series(raw.trade_date, errors="raise")
    if not days.between(pd.Timestamp(first), pd.Timestamp(last)).all():
        raise ValueError(f"{api}: unexpected reference dates")
    if name == "north_money":
        if days.duplicated().any():
            raise ValueError("Duplicate Connect session")
        return _normalize_north_money(raw)
    return _normalize_block_trade(raw)


def _scale(frame, refs, fields, multiplier):
    """One scale must explain every present value. Zeros alone cannot identify one."""
    raw: np.ndarray = np.ones(len(frame), dtype=bool)
    same = raw.copy()
    missing, invalid, conflict = ~raw, ~raw, ~raw
    for key in fields:
        value = pd.to_numeric(frame[key], errors="raise").to_numpy(float, na_value=np.nan)
        expected = refs.reindex(columns=[key])[key].to_numpy(float, na_value=np.nan)
        null = np.isnan(value)
        missing |= ~null & np.isnan(expected)
        invalid |= ~null & (np.isinf(value) | np.isinf(expected))
        same_sign = np.sign(value) == np.sign(expected)
        scaled = same_sign & np.isclose(value * multiplier, expected, rtol=1e-7, atol=1e-10)
        unscaled = same_sign & np.isclose(value, expected, rtol=1e-7, atol=1e-10)
        raw &= null | scaled
        same &= null | unscaled
        conflict |= ~null & ~(scaled | unscaled)
    reason = np.select(
        [invalid, missing, conflict, raw & same, ~raw & ~same],
        ["nonfinite", "missing_source_value", "value_conflict", "ambiguous_scale", "mixed_scales"],
        default="",
    )
    scale = np.where(reason == "", np.where(same, 1.0, multiplier), np.nan)
    return pd.Series(scale, index=frame.index), pd.Series(reason, index=frame.index)


def _valuation_retry(client, frame, dates, prices, reason):
    """A missing local denominator permits a direct lookup, never overriding a conflicting one."""
    columns = {
        "market_cap": "total_mv",
        "circulating_market_cap": "circ_mv",
        "total_shares": "total_share",
        "circulating_shares": "float_share",
    }
    keys = reason.index[reason.eq("missing_source_value")]
    if not len(keys) or not callable(getattr(client, "pages", None)):
        return pd.Series(dtype=float)
    context = frame.loc[keys].reindex(columns=list(columns)).astype(float)
    wanted = context[["market_cap", "circulating_market_cap"]].gt(0).any(axis=1)
    wanted &= frame.loc[keys, "symbol"].astype("string").str.fullmatch(r"[0-9]{6}\.(SH|SZ|BJ)", na=False)
    reason.loc[keys] = "missing_valuation_context"
    if not wanted.any():
        return pd.Series(dtype=float)
    requests = context.loc[wanted].assign(symbol=frame.symbol, day=dates)
    mask = frame.index.isin(requests.index)
    requests["close"] = prices(frame, dates, mask, "unadjusted_close")
    requests["daily_rate"] = prices(frame, dates, mask, "turnover_rate")
    reason.loc[requests.index] = "missing_unadjusted_close"
    requests = requests.loc[np.isfinite(requests.close) & requests.close.gt(0)]
    spans = requests.groupby("symbol").day.agg(["min", "max"])
    queries = [
        {"ts_code": symbol, "start_date": first.strftime("%Y%m%d"), "end_date": last.strftime("%Y%m%d")}
        for symbol, first, last in spans.itertuples()
    ]
    reason.loc[requests.index] = "missing_security_day"
    results = []
    responses = ordered_pages(client, "daily_basic", queries, limit=4000, max_pages=5)
    for query, raw in zip(queries, responses, strict=True):
        if raw.empty:
            continue
        subset = requests.loc[requests.symbol.eq(query["ts_code"])]
        days = parse_date_series(raw.trade_date)
        if (
            not raw.ts_code.eq(query["ts_code"]).fillna(False).all()
            or not days.between(subset.day.min(), subset.day.max()).all()
            or days.duplicated().any()
        ):
            reason.loc[subset.index] = "invalid_security_response"
            continue
        fields = ["turnover_rate", "close", *columns.values()]
        ref = (
            raw.reindex(columns=fields)
            .astype(float)
            .set_axis(days)
            .reindex(subset.day)
            .set_axis(subset.index)
        )
        exists = subset.day.isin(days)
        reason.loc[subset.index[exists]] = "valuation_context_conflict"
        ok = ref.turnover_rate.ge(0) & np.isfinite(ref.turnover_rate) & ref.close.gt(0)
        ok &= np.isclose(ref.close, subset.close, rtol=0, atol=1e-6)
        ok &= subset.daily_rate.isna() | np.isclose(
            subset.daily_rate, ref.turnover_rate / 100, rtol=1e-7, atol=1e-10
        )
        for old, new in columns.items():
            ok &= subset[old].isna() | (
                subset[old].gt(0)
                & np.isfinite(subset[old])
                & np.isclose(subset[old], ref[new] * 1e4, rtol=1e-7, atol=1e-10)
            )
        results.append(ref.turnover_rate.loc[ok] / 100.0)
    return pd.concat(results) if results else pd.Series(dtype=float)


def _seat(rows, side):
    # Only remove surrounding padding and normalize the Chinese parentheses.
    # Never strip office names, numbered branches, inner spaces or directional roles.
    original = rows.reindex(columns=[side + "_broker"])[side + "_broker"].astype("string")
    alias = rows.reindex(columns=[side])[side].astype("string")

    def clean(values):
        return values.str.strip().replace("", pd.NA).str.translate(str.maketrans("\uff08\uff09", "()"))

    primary, other = clean(original), clean(alias)
    conflict = primary.notna() & other.notna() & primary.ne(other)
    return primary.fillna(other), conflict


def _block_scales(rows, ref, fields):
    """Ignore rank. Require a unique scale across every possible same-session, same-seat match."""
    reason = pd.Series("missing_security_day", index=rows.index)
    reason.loc[~rows.date.isin(ref.date)] = "missing_source_session"
    evidence = pd.Series("block_trade", index=rows.index)
    invalid = pd.Series(False, index=rows.index)
    seats = ["buyer_broker", "seller_broker"]
    for side in ("buyer", "seller"):
        rows[side + "_seat"], conflict = _seat(rows, side)
        ref[side + "_seat"], _ = _seat(ref, side)
        invalid |= conflict
    if "trade_count" in rows:
        invalid |= rows.trade_count.notna() & rows.trade_count.ne(1)
    reason.loc[invalid] = "conflicting_trade_identity"
    lookup = ["price", *fields, *seats, "buyer_seat", "seller_seat"]
    keys = ["date", "symbol"]
    left = rows.loc[~invalid].reindex(columns=keys + lookup).assign(_row=rows.index[~invalid])
    pairs = left.merge(ref.reindex(columns=keys + lookup), on=keys, suffixes=("", "_ref"))
    reason.loc[pairs._row] = "price_mismatch"
    price = pairs.price_ref.astype(float)
    exact = pairs.price.eq(price)
    representable = exact
    if rows.price.dtype == np.dtype("float32"):
        # This is an exact round-trip through the persisted Arrow precision,
        # not an enlarged price tolerance for float64 observations.
        representable = exact | pairs.price.eq(price.astype("float32"))
    pairs = pairs.loc[representable & price.gt(0) & np.isfinite(price)].copy()
    reason.loc[pairs._row] = "seat_mismatch"
    canonical = ~exact.loc[pairs.index]
    both_seats = pd.Series(True, index=pairs.index)
    accepted = both_seats.copy()
    for seat in seats:
        side = seat.removesuffix("_broker") + "_seat"
        old, new = pairs[side], pairs[side + "_ref"]
        accepted &= old.eq(new).fillna(False) | (old.isna() & new.isna())
        canonical |= old.notna() & ~pairs[seat].eq(pairs[seat + "_ref"]).fillna(False)
        both_seats &= old.notna() & new.notna()
    # Extra matches must have both monetary and share evidence, plus the
    # complete directional seat pair. Missing context cannot justify widening the join.
    extra = canonical & accepted
    reason.loc[pairs.loc[extra, "_row"]] = "missing_trade_context"
    complete = pairs.reindex(columns=["amount", "volume"]).gt(0).all(axis=1)
    if extra.any() and {"amount", "volume"} <= set(fields):
        consistent = np.isclose(pairs.amount_ref, pairs.volume_ref * pairs.price_ref, rtol=1e-7, atol=1e-10)
        reason.loc[pairs.loc[extra & complete & ~consistent, "_row"]] = "trade_value_conflict"
        complete &= consistent
    pairs = pairs.loc[accepted & (~canonical | (both_seats & complete))]
    if pairs.empty:
        return pd.Series(dtype=float), reason, evidence
    aligned = pairs[[f"{k}_ref" for k in fields]].rename(columns=lambda k: k.removesuffix("_ref"))
    values, failures = _scale(pairs, aligned, fields, 1e4)
    # A security may have many same-priced trades. A conflicting scale is
    # never disambiguated by the order received from the API.
    matches = values.groupby(pairs._row)
    unique = matches.first().where(matches.nunique() == 1)
    reasons = failures.groupby(pairs._row).min()
    reason.loc[reasons.index] = reasons
    reason.loc[unique.index[matches.nunique() > 1]] = "ambiguous_scale"
    extra_match = pairs.loc[values.notna() & canonical.loc[pairs.index], "_row"]
    evidence.loc[extra_match] = "block_trade_exact_representation"
    return unique.dropna(), reason, evidence


def _connect_recheck(client, ref, rows, evidence):
    """Retry only absent sessions. A withheld value in an existing session stays withheld."""
    known = ref.date if not ref.empty else []
    missing = rows.loc[~rows.date.isin(known), "date"].unique()
    if client is None or not len(missing):
        return ref
    queries = [{"trade_date": day.replace("-", "")} for day in sorted(missing)]
    results = [] if ref.empty else [ref]
    responses = ordered_pages(client, "moneyflow_hsgt", queries, limit=1000)
    for query, raw in zip(queries, responses, strict=True):
        if raw.empty:
            continue
        if len(raw) != 1 or not parse_date_series(raw.trade_date).eq(pd.Timestamp(query["trade_date"])).all():
            raise ValueError("Unexpected Connect session in daily recheck")
        normalized = _normalize_north_money(raw)
        evidence.loc[rows.index[rows.date.eq(normalized.date.iloc[0])]] = "moneyflow_hsgt_recheck"
        results.append(normalized)
    return pd.concat(results, ignore_index=True) if results else ref


def _resolve(name, frame, dates, todo, fields, lookup, window, prices, client):
    scale = pd.Series(np.nan, index=frame.index)
    reason = pd.Series("missing_source_session", index=frame.index[todo])
    evidence = pd.Series(name, index=reason.index)
    if name == "stock_valuation":
        reference = lookup(frame, dates, todo, "turnover_rate").to_frame("turnover_ratio")
        local, reason = _scale(frame.loc[todo], reference.loc[todo], fields, 0.01)
        scale.loc[todo] = local
        evidence[:] = "daily_basic"
        retry = _valuation_retry(client, frame, dates, prices, reason)
        if not retry.empty:
            direct, failures = _scale(frame.loc[retry.index], retry.to_frame("turnover_ratio"), fields, 0.01)
            scale.loc[direct.index] = direct
            reason.loc[direct.index] = failures
            evidence.loc[direct.index] = "daily_basic_recheck"
        return scale, reason, evidence
    for period, days in dates.loc[todo].groupby(dates.dt.to_period("M")):
        ref = window(name, period)
        rows = frame.loc[days.index].copy()
        rows["date"] = days.dt.strftime("%Y-%m-%d")
        if name == "north_money":
            evidence.loc[days.index] = "moneyflow_hsgt"
            ref = _connect_recheck(client, ref, rows, evidence)
        if ref.empty:
            continue
        if name == "north_money":
            aligned = ref.set_index("date").reindex(rows.date)
            resolved, failures = _scale(rows, aligned, fields, 1e6)
            failures.loc[~rows.date.isin(ref.date)] = "missing_source_session"
        else:
            resolved, failures, proof = _block_scales(rows, ref.copy(), fields)
            evidence.loc[days.index] = proof
        scale.loc[resolved.index] = resolved
        reason.loc[days.index] = failures
    return scale, reason, evidence


def _add_counts(bucket, values):
    for key, count in values.value_counts().items():
        bucket[str(key)] = bucket.get(str(key), 0) + int(count)


def _replace(table, field, values, dtype):
    column = pa.array(values, type=dtype, from_pandas=True)
    if field not in table.column_names:
        return table.append_column(field, column)
    return table.set_column(table.column_names.index(field), field, column)


def _derived_units(source, pending, name, prices):
    """Resolve each view from staged, unit-verified parents in the same transaction."""
    from scripts.fulla_views import block_summary

    staged = {path: target for target, path in pending}
    spot = name == "market_spot"
    parent = "stock_valuation" if spot else "block_trade"
    paths = [str(staged.get(path, path)) for path in files_for(source, parent)]
    required = {"turnover_ratio"} if spot else {"price", "amount"}

    @lru_cache(maxsize=1)
    def annual(year):
        if not paths:
            return pd.DataFrame()
        with duckdb.connect(config={"threads": 2, "memory_limit": "1GB"}) as db:
            table = db.read_parquet(paths, union_by_name=True, hive_partitioning=False)
            if not {"date", "symbol", "_unit_version", *required} <= set(table.columns):
                return pd.DataFrame()
            cols = ", ".join(sorted(required))
            rows = (
                table.filter(f"year(date::date) = {int(year)}")
                .project(f"date::date AS day, symbol, _unit_version, {cols}")
                .df()
                .rename(columns={"day": "date"})
            )
        verified = rows._unit_version.eq(UNIT_VERSION).fillna(False)
        if spot:
            unique = ~rows.duplicated(["symbol", "date"], keep=False)
            clean = rows.loc[verified & unique].set_index(["symbol", "date"])
            return clean.turnover_ratio.to_frame("turnover_rate")
        # Never sum a subset of a day's trades, even if a subset would match.
        valid = verified & rows.amount.gt(0) & rows.price.gt(0) & rows.symbol.notna()
        trades = rows.loc[valid.groupby(rows.date).transform("all")].copy()
        if trades.empty:
            return pd.DataFrame()
        bars = trades[["symbol", "date"]].drop_duplicates().copy()
        bars["close"] = prices(bars, bars.date, bars.date.notna(), "close")
        return block_summary(trades, bars).set_index("date")

    def resolve(frame, dates, todo, fields):
        scale = pd.Series(np.nan, index=frame.index)
        reason = pd.Series("missing_verified_parent", index=frame.index[todo])
        for year, days in dates.loc[todo].groupby(dates.dt.year):
            parent_rows = annual(year)
            if parent_rows.empty:
                continue
            rows = frame.loc[days.index]
            keys = pd.MultiIndex.from_arrays([rows.symbol, days]) if spot else days
            reference = parent_rows.reindex(keys)
            values, failures = _scale(rows, reference, fields, 0.01 if spot else 1e4)
            scale.loc[days.index] = values
            reason.loc[days.index] = failures
        return scale, reason, pd.Series(parent, index=reason.index)

    return resolve


def enrich_history(source: Path, start, stop, client=None):
    """Enrich from actual dated references, preserving all rows and unrelated columns."""
    if start > stop:
        raise ValueError("Invalid repair interval")

    @lru_cache(maxsize=12)
    def window(name, period):
        if client is None:
            return pd.DataFrame()
        return _source_window(client, name, period, start, stop)

    basics = _reference(source, "daily_basic")
    prices = _reference(source, "stock_daily")
    reports = []
    with TemporaryDirectory(dir=source, prefix=".metrics-") as work:
        pending: list[tuple[Path, Path]] = []
        for name in (
            "stock_daily",
            "stock_valuation",
            "block_trade",
            "north_money",
            "market_spot",
            "block_deal_summary",
        ):
            paths = files_for(source, name)
            if not paths:
                continue
            derived = name in {"market_spot", "block_deal_summary"}
            resolve_view = _derived_units(source, pending, name, prices) if derived else None
            info = _metadata(source, name)
            info.update(
                maintenance="metrics",
                filled={},
                converted_rows=0,
                unverified_unit_rows=0,
                unit_verified_rows=0,
                unit_evidence_counts={},
                unit_unverified_reasons={},
                unit_unverified_by_year={},
            )
            if name == "stock_valuation":
                info["pub_date_semantics"] = "valuation session date, after close only"
            reports.append(info)
            for path in paths:
                table = pq.ParquetFile(path).read().replace_schema_metadata(None)
                data = table.to_pandas()
                dates = parse_date_series(data.date, errors="raise")
                included = dates.between(pd.Timestamp(start), pd.Timestamp(stop))
                if not included.any():
                    continue
                updates = {}
                if name == "stock_daily":
                    updates["turnover_rate"] = basics(data, dates, included, "turnover_rate")
                if name == "stock_valuation":
                    # This is the existing FullA daily valuation convention.
                    # A dated valuation is not a timestamped corporate filing.
                    updates["pub_date"] = dates
                if name == "block_trade":
                    close = prices(data, dates, included, "close")
                    if "close" in data:
                        close = pd.to_numeric(data.close, errors="raise").fillna(close)
                    updates["close"] = close.where(close.gt(0))
                    updates["premium_rate"] = (data.price / updates["close"] - 1.0) * 100

                changed = False
                for key, reference in updates.items():
                    old = data.reindex(columns=[key])[key]
                    fill = included & old.isna() & reference.notna()
                    if not fill.any():
                        continue
                    if key == "pub_date":
                        values = parse_date_series(old, errors="raise").where(~fill, reference)
                        dtype = pa.date32()
                    else:
                        values = pd.to_numeric(old, errors="raise").astype(float).where(~fill, reference)
                        dtype = pa.float64()
                    table = _replace(table, key, values, dtype)
                    info["filled"][key] = info["filled"].get(key, 0) + int(fill.sum())
                    changed = True

                fields = {
                    "stock_daily": [],
                    "stock_valuation": ["turnover_ratio"],
                    "block_trade": ["amount", "volume"],
                    "market_spot": ["turnover_rate"],
                    "block_deal_summary": ["total_amount", "premium_amount", "discount_amount"],
                    "north_money": [c for c in data if c.endswith("net_inflow")],
                }[name]
                fields = [key for key in fields if key in data]
                if fields:
                    versions = data.reindex(columns=["_unit_version"])["_unit_version"].astype("string")
                    todo = included & versions.isna() & data[fields].notna().any(axis=1)
                    if resolve_view is not None:
                        scale, reasons, evidence = resolve_view(data, dates, todo, fields)
                    else:
                        scale, reasons, evidence = _resolve(
                            name, data, dates, todo, fields, basics, window, prices, client
                        )
                    verified = scale.notna()
                    convert = verified & scale.ne(1.0)
                    info["converted_rows"] += int(convert.sum())
                    unresolved = todo & ~verified
                    info["unverified_unit_rows"] += int(unresolved.sum())
                    info["unit_verified_rows"] += int(verified.sum())
                    remaining = reasons.reindex(data.index[unresolved])
                    if remaining.isna().any() or remaining.eq("").any():
                        raise ValueError("Missing unit diagnosis")
                    _add_counts(info["unit_unverified_reasons"], remaining)
                    _add_counts(info["unit_unverified_by_year"], dates.loc[unresolved].dt.year)
                    _add_counts(info["unit_evidence_counts"], evidence.reindex(data.index[verified]))
                    if convert.any():
                        for key in fields:
                            values = pd.to_numeric(data[key], errors="raise").astype(float)
                            table = _replace(table, key, values * scale.fillna(1.0), pa.float64())
                    if verified.any():
                        versions.loc[verified] = UNIT_VERSION
                        table = _replace(table, "_unit_version", versions, pa.string())
                        changed = True
                if not changed:
                    continue
                target = Path(work) / f"{len(pending)}.parquet"
                pq.write_table(table, target, compression="zstd")
                if not pq.ParquetFile(target).read().equals(table):
                    raise ValueError(f"Failed metrics readback for {name}")
                pending.append((target, path))
                info["replaced_files"].append(path.relative_to(source).as_posix())
        # No compatibility mutation until the complete requested set has been checked.
        for target, path in pending:
            os.replace(target, path)
    return reports
