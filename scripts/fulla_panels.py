"""Backfills on the published market calendar, with historical disclosure and option identities."""

from __future__ import annotations

import os
from collections import Counter
from datetime import date, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace

import duckdb
import pandas as pd
import pyarrow.parquet as pq

from qdata.contracts import DEFAULT_CONTRACTS
from qdata.providers.tushare import _normalize_money_flow
from qdata.storage._parquet import write_atomic_parquet
from qdata.time_utils import parse_date_series
from scripts.fulla_coverage import append, files_for, read
from scripts.fulla_option_events import DELISTINGS, active_terms, reconcile_positions
from scripts.fulla_optional import optional
from scripts.fulla_prefetch import ordered_pages
from scripts.fulla_snapshot import digest
from scripts.fulla_views import aggregate_options

EXCHANGES = ("SSE", "SZSE")


def _metadata(source, name):
    files = files_for(source, name)
    layer = (
        files[0].relative_to(source).parts[0]
        if files
        else DEFAULT_CONTRACTS.get(name).metadata["storage_layer"]
    )
    rows = sum(pq.read_metadata(p).num_rows for p in files)
    return {
        "table": name,
        "table_path": f"{layer}/{name}",
        "status": "ok",
        "rows_before": rows,
        "rows_after": rows,
        "added_rows": 0,
        "replaced_files": [],
    }


def _append(source, name, frame, origin):
    result = _metadata(source, name)
    audit = append(source, name, frame, origin)
    result.update(
        status=audit["state"],
        added_rows=audit["added"],
        rows_after=result["rows_before"] + audit["added"],
        audit=audit,
    )
    return result


def _sessions(source, start, end):
    with duckdb.connect() as db:
        paths = [str(p) for p in files_for(source, "stock_daily")]
        if not paths:
            raise ValueError("Missing stock_daily")
        dates = db.execute(
            "SELECT DISTINCT date::DATE AS day FROM read_parquet(?) WHERE day BETWEEN ? AND ? ORDER BY day",
            [paths, start, end],
        ).fetchall()
    if not dates:
        raise ValueError("No stock_daily sessions in range")
    return [d for (d,) in dates]


def _confirmed_history(source, client, name, start, end):
    """Stage yearly appends, then install only after every year has passed preflight."""
    from scripts.fulla_filing_resolution import confirmed_holders

    result = _metadata(source, name)
    years = {}
    reviews = []
    reasons: Counter[str] = Counter()
    held_rows = held_filings = added = 0
    status = "ok"
    source.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=source.parent, prefix=".holder-history-") as tmp:
        work = Path(tmp)
        staged = work / "market_data"
        original = {p.relative_to(source): digest(p) for p in files_for(source, name)}
        for rel in original:
            (staged / rel).parent.mkdir(parents=True, exist_ok=True)
            os.link(source / rel, staged / rel)
        for year, api, data, report, conflict, summary in confirmed_holders(
            source, client, name, start, end, work
        ):
            years[year] = summary
            held_rows += report["holder_held_rows"]
            held_filings += report["holder_held_filings"]
            reasons.update(report["holder_reasons"])
            if "holder_review_file" in report:
                reviews.append(report["holder_review_file"])
            if conflict or (data.empty and report["holder_held_rows"]):
                status = "conflict"
            elif data.empty:
                if status == "ok":
                    status = "empty"
            elif status == "ok":
                audit = append(staged, name, data, api)
                if audit["state"] != "ok":
                    raise ValueError(f"{name}: staged shareholder validation failed")
                added += audit["added"]
            del data
        if status == "ok":
            additions = [p for p in files_for(staged, name) if p.relative_to(staged) not in original]
            if sum(pq.read_metadata(p).num_rows for p in additions) != added:
                raise ValueError(f"{name}: staged holder row count mismatch")
            if {p.relative_to(source): digest(p) for p in files_for(source, name)} != original:
                raise ValueError(f"{name}: holder archive changed during preflight")
            installed = []
            try:
                for path in additions:
                    dest = source / path.relative_to(staged)
                    dest.parent.mkdir(parents=True, exist_ok=True)
                    os.link(path, dest)
                    installed.append(dest)
            except OSError:
                for path in installed:
                    path.unlink()
                raise
        else:
            added = 0
    result.update(
        status=status,
        added_rows=added,
        rows_after=result["rows_before"] + added,
        scope="confirmed_holder_filings",
        holder_years=years,
        holder_window_count=sum(y["windows"] for y in years.values()),
        holder_empty_windows=sum(y["empty_windows"] for y in years.values()),
        holder_held_rows=held_rows,
        holder_held_filings=held_filings,
        holder_reasons=dict(reasons),
        complete=status == "ok" and all(y["complete"] for y in years.values()),
        holder_review_files=reviews,
        audit={"state": status, "added": added},
    )
    if len(reviews) == 1:
        result["holder_review_file"] = reviews[0]
    return result


def backfill_shareholder(source, client, start, end, *, name="shareholder", confirmed_only=False):
    """Keep each genuine disclosure date, including subsequent corrections."""
    from scripts.fulla_filing_resolution import verify_holder_dates

    if confirmed_only is True:
        return _confirmed_history(source, client, name, start, end)

    parts = []
    first = start
    while first <= end:
        last = min(first + timedelta(days=29), end)
        window = {"start_date": first.strftime("%Y%m%d"), "end_date": last.strftime("%Y%m%d")}
        if name == "shareholder":
            api = "stk_holdernumber"
            raw = client.pages(api, **window, limit=1000).rename(
                columns={
                    "ts_code": "symbol",
                    "end_date": "report_date",
                    "ann_date": "pub_date",
                    "holder_num": "num_shareholders",
                }
            )
        else:
            # Rank only after fetching all pages for a filing, using the routine's tie policy.
            refresh = SimpleNamespace(
                window={**window, "limit": 1000},
                pages=client.pages,
                parallel_pages=getattr(client, "parallel_pages", False),
            )
            raw, api = optional(refresh, name)
        if not raw.empty:
            raw = verify_holder_dates(source, name, api, raw, client.pages, first, last)
            pub = pd.to_datetime(raw.pub_date.astype("string"), format="mixed", errors="coerce").dt.date
            parts.append(raw.loc[pub.between(first, last) | pub.isna()])
        first = last + timedelta(days=1)
    data = pd.concat(parts, ignore_index=True) if parts else pd.DataFrame()
    if (
        not data.empty
        and name == "shareholder"
        and not pd.to_numeric(data.num_shareholders, errors="raise").gt(0).fillna(False).all()
    ):
        raise ValueError("shareholder: invalid count")
    return _append(source, name, data, api)


def _exchange_page(client, api, exchange, **params):
    raw = client.pages(api, exchange=exchange, **params)
    if "exchange" in raw and not raw.exchange.eq(exchange).fillna(False).all():
        raise ValueError(f"{api}: unexpected exchange")
    return raw.assign(exchange=exchange)


def _recover_options(client, master, bars, absent):
    """Retry only missing contract/date pairs, without changing a prior quote or assuming zero."""
    if not absent:
        return bars, 0
    info = active_terms(master)
    expiry = info.expiry
    dates = parse_date_series(bars.date, errors="raise")
    quotes = bars.loc[dates.isin(pd.to_datetime(list(absent))), ["ts_code"]].assign(day=dates)
    targets: dict[tuple[str, str], set[str]] = {}
    for stamp, count in absent.items():
        day = pd.Timestamp(stamp)
        active = info.loc[
            (info.list_date <= day) & (expiry >= day), ["ts_code", "exchange"]
        ].drop_duplicates()
        missing = active.loc[~active.ts_code.isin(quotes.loc[quotes.day == day, "ts_code"])]
        if len(missing) != count or missing.ts_code.duplicated().any():
            raise ValueError("Ambiguous missing option identity")
        for code, exchange in missing.itertuples(index=False, name=None):
            targets.setdefault((code, exchange), set()).add(day.strftime("%Y%m%d"))
    if len(targets) > 64:
        return bars, 0
    additions = []
    market_days = {}
    # Some date-range responses omit the final contract set. Probe the precise
    # ts_code + trade_date key separately, bounded independently of batch size.
    budget = 100
    for (code, exchange), days in sorted(targets.items()):
        part = _exchange_page(
            client, "opt_daily", exchange, ts_code=code, start_date=min(days), end_date=max(days), limit=1000
        )
        if not part.empty:
            stamp = part.trade_date.astype("string")
            if (
                not part.ts_code.eq(code).fillna(False).all()
                or not stamp.between(min(days), max(days)).fillna(False).all()
                or stamp.duplicated().any()
            ):
                raise ValueError("Unexpected option contract response")
            fresh = part.loc[stamp.isin(days)]
            if not fresh.empty:
                additions.append(fresh)
                days = days.difference(fresh.trade_date.astype("string"))
        # A suffix establishes the venue independently of the exchange filter.
        venue = {"SSE": ".SH", "SZSE": ".SZ"}[exchange]
        if not str(code).endswith(venue):
            continue
        for stamp in sorted(days):
            if budget == 0:
                break
            budget -= 1
            raw = client.pages("opt_daily", ts_code=code, trade_date=stamp, limit=1000)
            if raw.empty and len(code) == 11:
                # One final independent query shape: some listings are absent
                # only with a venue filter. Share the all-market page across codes.
                if stamp not in market_days:
                    if budget == 0:
                        break
                    budget -= 1
                    market_days[stamp] = client.pages("opt_daily", trade_date=stamp, limit=1000)
                market = market_days[stamp]
                if not market.empty:
                    raw = market.loc[market.ts_code.eq(code)]
            if raw.empty:
                continue
            if (
                len(raw) != 1
                or not raw.ts_code.eq(code).fillna(False).all()
                or not raw.trade_date.astype("string").eq(stamp).fillna(False).all()
                or ("exchange" in raw and not raw.exchange.eq(exchange).fillna(False).all())
            ):
                raise ValueError("Unexpected option contract day response")
            additions.append(raw.assign(exchange=exchange))
    additions = [
        part.rename(columns={"trade_date": "date", "vol": "volume", "oi": "open_interest"})
        for part in additions
    ]
    return (
        (pd.concat([bars, *additions], ignore_index=True), sum(map(len, additions)))
        if additions
        else (bars, 0)
    )


def option_windows(raw, start, end):
    """A job can certify disjoint periods, but never silently extend their coverage."""
    if not raw:
        return [(start, end)]
    windows: list[tuple[date, date]] = []
    for item in raw.split(","):
        first, last = map(date.fromisoformat, item.split("/"))
        if not start <= first <= last <= end or (windows and windows[-1][1] >= first):
            raise ValueError("Unordered or overlapping option ranges")
        windows.append((first, last))
    if len(windows) > 12 or windows[0][0] != start or windows[-1][1] != end:
        raise ValueError("Option ranges must match outer bounds")
    return windows


def backfill_options(source, client, start, end, observed, tables, *, windows=None):
    results = []
    if "option_list" in tables or "option_stats" in tables or not files_for(source, "option_list"):
        parts = [_exchange_page(client, "opt_basic", ex, limit=1000) for ex in EXCHANGES]
        if any(part.empty for part in parts):
            raise ValueError("opt_basic: missing exchange")
        master = pd.concat(parts, ignore_index=True).rename(columns={"opt_code": "underlying"})
        results.append(_append(source, "option_list", master.assign(fetch_date=observed), "opt_basic"))
    if "option_daily" not in tables and "option_stats" not in tables:
        return results
    parts = []
    days = [day for a, b in (windows or [(start, end)]) for day in _sessions(source, a, b)]
    missing = []
    for day in days:
        stamp = day.strftime("%Y%m%d")
        count = 0
        for ex in EXCHANGES:
            raw = _exchange_page(client, "opt_daily", ex, trade_date=stamp, limit=1000)
            if raw.empty:
                continue
            if not raw.trade_date.astype("string").eq(stamp).fillna(False).all():
                raise ValueError(f"opt_daily: unexpected session {day}")
            count += len(raw)
            parts.append(raw)
        if not count:
            missing.append(day.isoformat())
    data = pd.concat(parts, ignore_index=True) if parts else pd.DataFrame()
    bars = data.rename(columns={"trade_date": "date", "vol": "volume", "oi": "open_interest"})
    recovered = 0
    if not bars.empty:
        # Only current source bars may establish coverage. Existing quotes cannot mask a missed page.
        info = read(source, "option_list")
        stats = aggregate_options(info, bars)
        bars, recovered = _recover_options(client, info, bars, stats.attrs["coverage"]["absent_bars_by_day"])
        if recovered:
            stats = aggregate_options(info, bars)
        coverage = stats.attrs["coverage"]
    else:
        stats, coverage = pd.DataFrame(), {"missing_by_day": missing}
    if "option_stats" in tables and not master.empty and master.ts_code.isin(DELISTINGS).any():
        coverage.update(reconcile_positions(stats, [str(d) for d in days], client))
    daily = _append(source, "option_daily", bars, "opt_daily")
    daily.update(
        last_session=days[-1].isoformat(), coverage=coverage, recovered_rows=recovered, sessions=len(days)
    )
    if missing:
        daily.update(status="partial", missing_days=missing)
    if coverage["missing_by_day"]:
        daily["status"] = "partial"
    results.append(daily)
    if "option_stats" in tables:
        result = _append(source, "option_stats", stats, "option_daily+option_list")
        result["coverage"] = coverage
        if coverage["missing_by_day"] or missing or coverage.get("szse_mismatches"):
            result["status"] = "partial"
        results.append(result)
    return results


def backfill_money_flow(source: Path, client, start: date, end: date):
    """Commit only verified annual slices. Incomplete years leave the prior data untouched."""
    result = _metadata(source, "money_flow")
    accepted, skipped, missing = {}, [], []
    result.update(filled_rows=0, missing_bj_rows=0, missing_other_rows=0, sessions=0)
    days = _sessions(source, start, end)
    for year in sorted({day.year for day in days}):
        sessions = [day for day in days if day.year == year]
        report = _money_flow_year(source, client, sessions)
        for key in ("missing_bj_rows", "missing_other_rows"):
            result[key] += report.get(key, 0)
        if report["status"] != "ok":
            skipped.append(year)
            missing.extend(report["missing_days"])
            continue
        for key in ("added_rows", "filled_rows", "sessions"):
            result[key] += report[key]
        result["rows_after"] = report["rows_after"]
        result["last_session"] = report["last_session"]
        accepted[str(year)] = {
            "first": sessions[0].isoformat(),
            "last": report["last_session"],
            "sessions": len(sessions),
            "filled_rows": report["filled_rows"],
            "added_rows": report["added_rows"],
        }
    return {
        **result,
        "accepted_years": accepted,
        "skipped_years": skipped,
        "missing_days": missing,
        "status": "partial" if skipped else "ok",
    }


def _money_flow_year(source, client, days):
    """Enrich signed share volume; preserve every other legacy field and every original key."""
    start, end = days[0], days[-1]
    name = "money_flow"
    volume = "net_mf_volume_shares"
    result = _metadata(source, name)
    old = files_for(source, name)
    folder = source / result["table_path"]
    schema = {f.name: f.dtype for f in DEFAULT_CONTRACTS.get(name).fields}
    missing, paths, updates = [], [], []
    filled = added = 0
    with (
        TemporaryDirectory(dir=source, prefix=".money-") as tmp,
        duckdb.connect(config={"threads": 2, "memory_limit": "1GB"}) as db,
    ):
        parts = []
        requests = ({"trade_date": day.strftime("%Y%m%d")} for day in days)
        pages = ordered_pages(client, "moneyflow", requests, limit=5000)
        for idx, (day, raw) in enumerate(zip(days, pages, strict=True)):
            stamp = day.strftime("%Y%m%d")
            if raw.empty:
                missing.append(day.isoformat())
            else:
                if (
                    not raw.trade_date.astype("string").eq(stamp).fillna(False).all()
                    or raw.ts_code.isna().any()
                    or raw.ts_code.duplicated().any()
                ):
                    raise ValueError(f"moneyflow: invalid keys {day}")
                frame = _normalize_money_flow(raw).assign(date=day, _source="moneyflow")
                if volume not in frame or frame[volume].isna().all():
                    raise ValueError(f"moneyflow: missing net_mf_vol {day}")
                parts.append(frame)
            if parts and (idx + 1 == len(days) or days[idx + 1].month != day.month):
                path = Path(tmp) / f"{day:%Y%m}.parquet"
                write_atomic_parquet(pd.concat(parts, ignore_index=True), path, schema=schema)
                paths.append(path)
                parts = []
        if not paths:
            return {**result, "status": "empty", "missing_days": missing}
        db.read_parquet([str(p) for p in paths], union_by_name=True).create_view("fresh")
        db.read_parquet([str(p) for p in files_for(source, "stock_daily")]).create_view("stocks")
        # BJ omissions are separately observable. Never infer their volume from cash flows.
        coverage = db.execute(
            """
            SELECT s.date::date AS day, ends_with(s.symbol, '.BJ') AS bj,
                   count(*) AS expected, count(f.net_mf_volume_shares) AS present
            FROM stocks s LEFT JOIN fresh f ON s.symbol=f.symbol AND s.date::date=f.date
            WHERE s.date::date BETWEEN ? AND ? GROUP BY day,bj
        """,
            [start, end],
        ).fetchall()
        result["missing_bj_rows"] = sum(n - k for _, bj, n, k in coverage if bj)
        result["missing_other_rows"] = sum(n - k for _, bj, n, k in coverage if not bj)
        incomplete = {d.isoformat() for d, bj, n, k in coverage if not bj and k < 0.98 * n}
        missing = sorted(set(missing) | incomplete)
        # Nothing leaves staging on an incomplete response.
        if missing:
            return {**result, "status": "partial", "missing_days": missing}
        if old:
            db.read_parquet([str(p) for p in old], union_by_name=True).create_view("prior")
            if db.execute(
                """
                SELECT 1 FROM prior WHERE date::date BETWEEN ? AND ?
                GROUP BY symbol,date::date HAVING count(*)>1 LIMIT 1
            """,
                [start, end],
            ).fetchall():
                raise ValueError("money_flow: duplicate existing keys")
            for idx, path in enumerate(old):
                # Project just one shard at a time, leaving unmatched dates and extra columns untouched.
                first, last = db.execute(
                    "SELECT min(date::date), max(date::date) FROM read_parquet(?)",
                    [str(path)],
                ).fetchall()[0]
                if not first or first > end or last < start:
                    continue
                has_volume = volume in pq.read_schema(path).names
                where = "p.net_mf_volume_shares IS NULL" if has_volume else "TRUE"
                hits = db.execute(
                    f"""
                    SELECT count(*) FROM read_parquet(?) p JOIN fresh f
                    ON p.symbol=f.symbol AND p.date::date=f.date
                    WHERE f.date BETWEEN ? AND ? AND f.net_mf_volume_shares IS NOT NULL AND {where}
                """,
                    [str(path), first, last],
                ).fetchall()[0][0]
                if not hits:
                    continue
                select = (
                    "p.* REPLACE (coalesce(p.net_mf_volume_shares, f.net_mf_volume_shares)"
                    " AS net_mf_volume_shares)"
                    if has_volume
                    else "p.*, f.net_mf_volume_shares"
                )
                staged = Path(tmp) / f"filled_{idx}.parquet"
                table = db.sql(
                    f"""
                    SELECT {select} FROM read_parquet(?) p LEFT JOIN fresh f
                    ON p.symbol=f.symbol AND p.date::date=f.date AND f.date BETWEEN ? AND ?
                """,
                    params=[str(path), first, last],
                )
                # Keep Arrow types of unrelated fields, including unknown legacy columns.
                table.write_parquet(str(staged), compression="zstd")
                filled += hits
                updates.append((staged, path))
        for path in paths:
            month = date(int(path.stem[:4]), int(path.stem[4:]), 1)
            new = (
                db.execute(
                    """
                SELECT f.* FROM read_parquet(?) f ANTI JOIN prior p
                ON p.symbol=f.symbol AND p.date::date=f.date
                AND p.date::date BETWEEN ?::date AND last_day(?::date)
            """,
                    [str(path), month, month],
                ).df()
                if old
                else pd.read_parquet(path)
            )
            if not new.empty:
                added += len(new)
                staged = Path(tmp) / f"new_{path.name}"
                write_atomic_parquet(new, staged, schema=schema)
                updates.append((staged, folder / f"backfill_{path.stem}_{digest(staged)[:20]}.parquet"))
        folder.mkdir(parents=True, exist_ok=True)
        for staged, target in updates:
            os.replace(staged, target)
    return {
        **result,
        "sessions": len(days),
        "last_session": days[-1].isoformat(),
        "filled_rows": filled,
        "added_rows": added,
        "rows_after": result["rows_before"] + added,
    }
