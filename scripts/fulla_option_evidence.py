"""Append verified IV keys, or explicitly restate a partial derived session.

The numeric tail of an adjusted trading code is the ORIGINAL strike. Both
exchanges publish the new strike in that session's marked short name. Require
the exchange identity and adjustment flag, a matching master strike for
adjustments, plus agreement with the full option_daily / option_stats panel.
https://www.sse.com.cn/assortment/options/disclo/update/c/c_20261201_10839660.shtml
https://www.szse.cn/option/notice/notify/t20251205_617786.html
"""

from __future__ import annotations

import hashlib
import io
import json
import os
import re
import time
import zipfile
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import local
from xml.etree import ElementTree

import numpy as np
import pandas as pd
import requests

from qdata.contracts import DEFAULT_CONTRACTS
from qdata.providers.tushare_etf import TushareETFProvider, match_option_underlying
from qdata.time_utils import parse_date_series
from scripts.fulla_coverage import files_for, read
from scripts.fulla_derived import recent
from scripts.fulla_gaps import calendar, check_reference
from scripts.fulla_option_events import active_terms
from scripts.fulla_panels import _append, _metadata
from scripts.fulla_snapshot import digest as file_digest
from scripts.fulla_views import aggregate_options

TABLE = "etf_option_iv_surface"
RESTATE_SOURCE = "option_daily+option_stats+sse.szse.dated_contracts.restate.v1"
SURFACE_METRICS = tuple(
    field.name for field in DEFAULT_CONTRACTS.get(TABLE).fields if field.dtype in ("int64", "float64")
)
SZSE = "https://www.szse.cn/api/report/ShowReport"
CODES = {
    "SSE": re.compile(r"(5\d{5})([CP])(\d{4})([MAB])(\d{5})"),
    "SZSE": re.compile(r"(1\d{5})([CP])(\d{4})M(\d{6})([AB]?)"),
}


class Pending(ValueError):
    """A single incomplete trading day must not invalidate unrelated days."""


_worker = local()


def _get(url, **params):
    """Reuse one connection pool per reader. Never retry an invalid bulletin as an empty one."""
    if not hasattr(_worker, "session"):
        _worker.session = requests.Session()
    for attempt in range(3):
        try:
            return _request(_worker.session, url, params)
        except (requests.ConnectionError, requests.Timeout, requests.HTTPError) as exc:
            if attempt == 2 or (exc.response is not None and exc.response.status_code < 500):
                raise
            time.sleep(2**attempt)
    raise RuntimeError("Exhausted exchange request budget")


def _request(session, url, params):
    response = session.get(
        url,
        params=params,
        headers={
            "Referer": "https://www.sse.com.cn/"
            if "query.sse" in url
            else "https://www.szse.cn/option/quotation/delay/risk/index.html"
        },
        timeout=(5, 20),
    )
    response.raise_for_status()
    return response


def _shanghai(day):
    response = _get(
        "https://query.sse.com.cn/commonQuery.do",
        isPagination="false",
        trade_date=day.replace("-", ""),
        sqlId="SSE_ZQPZ_YSP_GGQQZSXT_YSHQ_QQFXZB_DATE_L",
        contractSymbol="",
    )
    rows = response.json()["result"]
    if not rows or any(row["TRADE_DATE"] != day for row in rows):
        raise Pending("SSE_date")
    return [(r["SECURITY_ID"] + ".SH", r["CONTRACT_ID"], r["CONTRACT_SYMBOL"]) for r in rows]


def _workbook(payload):
    # SZSE exports one sheet with inline strings, no executable workbook content.
    with zipfile.ZipFile(io.BytesIO(payload)) as archive:
        sheet = archive.getinfo("xl/worksheets/sheet1.xml")
        if sheet.file_size > 8_000_000:
            raise Pending("SZSE_oversize")
        xml = archive.read(sheet)
    if b"<!DOCTYPE" in xml:
        raise Pending("SZSE_schema")
    root = ElementTree.fromstring(xml)
    rows = [[next(cell.itertext(), "") for cell in row] for row in root.findall(".//{*}row")]
    if not rows or rows[0][:4] != ["序号", "合约编码", "合约代码", "合约简称"]:
        raise Pending("SZSE_schema")
    return rows[1:]


def _shenzhen(day):
    # The workbook alone is undated. Bind it to the dated JSON page by
    # record count and a full page of contract identities and risk values.
    params = {"CATALOGID": "option_hyfxzb", "TABKEY": "tab1", "txtSearchDate": day}
    page = _get(SZSE + "/data", SHOWTYPE="JSON", **params).json()[0]
    meta = page["metadata"]
    if meta["subname"] != day or not page["data"] or int(meta["pageno"]) != 1:
        raise Pending("SZSE_date")
    rows = _workbook(_get(SZSE, SHOWTYPE="xlsx", **params).content)
    names = ("rowid", "hybm", "hydm", "hyjc", "delta", "theta", "gamma", "vega", "rho")
    sample = [[str(record[key]) for key in names] for record in page["data"]]
    if (
        len(rows) != int(meta["recordcount"])
        or len(sample) != min(len(rows), int(meta["pagesize"]))
        or rows[: len(sample)] != sample
        or any(len(row) != len(names) or row[0] != str(n) for n, row in enumerate(rows, 1))
    ):
        raise Pending("SZSE_mismatch")
    return [(row[1] + ".SZ", row[2], row[3]) for row in rows]


def _terms(day, record, master):
    symbol, code, name = record
    exchange = master.exchange
    matched = CODES[exchange].fullmatch(code)
    title = re.search(r"([购沽])(\d{1,2})月(\d+)([AB]?)$", name)
    if not matched or not title:
        raise Pending("contract_format")
    fund, side, month, a, b = matched.groups()
    flag, raw = (a.replace("M", ""), b) if exchange == "SSE" else (b, a)
    underlying = match_option_underlying(master.name, exchange, master.underlying)
    expected = fund + (".SH" if exchange == "SSE" else ".SZ")
    if (
        underlying != expected
        or symbol != master.ts_code
        or side != master.call_put
        or month != master.maturity_date.strftime("%y%m")
        or int(title[2]) != int(month[2:])
        or title[1] != ("购" if side == "C" else "沽")
        or title[4] != flag
    ):
        raise Pending("contract_identity")
    strike = int(title[3]) / 1000
    if strike <= 0 or (not flag and int(title[3]) != int(raw)):
        raise Pending("strike")
    # Never pull a post-adjustment price from the numeric tail of a code.
    if flag and (int(title[3]) == int(raw) or strike not in master.strikes):
        raise Pending("adjustment_unconfirmed")
    return {
        "ts_code": symbol,
        "exchange": exchange,
        "name": name,
        "opt_code": fund,
        "call_put": side,
        "exercise_price": strike,
        "maturity_date": master.maturity_date,
        "exchange_trade_date": day,
    }


def _contracts(source):
    original = active_terms(read(source, "option_list"))
    original["exercise_price"] = pd.to_numeric(original.exercise_price, errors="coerce")
    strikes = original.groupby("ts_code").exercise_price.agg(frozenset)
    columns = [
        "ts_code",
        "exchange",
        "underlying",
        "name",
        "call_put",
        "list_date",
        "expiry",
        "maturity_date",
    ]
    fixed = original[columns].drop_duplicates([c for c in columns if c != "name"]).copy()
    fixed["strikes"] = fixed.ts_code.map(strikes)
    return fixed


def _checked_panel(active, bars, stats):
    if active.ts_code.duplicated().any() or active.empty:
        raise Pending("master")
    actual = aggregate_options(active, bars)
    if actual.attrs["coverage"]["missing_by_day"] or actual.empty:
        raise Pending("bars")
    columns = ["contract_count", "total_volume", "open_interest", "total_amount", "call_volume", "put_volume"]
    expected = stats.set_index("underlying_code").sort_index()
    actual = actual.set_index("underlying_code").sort_index()
    if list(expected.index) != list(actual.index) or not np.allclose(
        expected[columns].to_numpy(float), actual[columns].to_numpy(float), rtol=1e-9
    ):
        raise Pending("statistics")


def _risk_quotes(day, active, bars, rows):
    """A closing risk bulletin may omit exactly the contracts expiring today.

    On 2025-04-23 both SSE QQFXZB and SZSE option_hyfxzb published only
    May, June and September terms. April expirations were still traded:
    https://www.szse.cn/option/notice/notify/t20250417_612948.html
    The provider excludes terms with five or fewer days left from every
    IV metric. This exception applies only at zero days, after full bar
    and statistics reconciliation. No term is borrowed from another date.
    """
    seen = {row[0] for row in rows}
    expected = set(active.ts_code)
    if not seen or len(rows) != len(seen) or not seen <= expected:
        raise Pending("exchange_coverage")
    if seen == expected:
        return bars
    stamp = pd.Timestamp(day)
    expiring = active.loc[active.maturity_date.eq(stamp) & active.expiry.eq(stamp), "ts_code"]
    if expected - seen != set(expiring):
        raise Pending("exchange_coverage")
    # The IV builder normally validates these before filtering short maturities.
    mask = bars.ts_code.isin(expiring)
    excluded = bars.loc[mask]
    price = pd.to_numeric(excluded.close, errors="coerce")
    required = price.loc[price.notna() | excluded.volume.ne(0)]
    if (
        not np.isfinite(excluded[["volume", "open_interest", "amount"]].to_numpy(float)).all()
        or not np.isfinite(required.to_numpy(float, na_value=np.nan)).all()
    ):
        raise Pending("bars")
    return bars.loc[~mask]


def _surface(day, active, bars, stats, pool):
    if not all(parse_date_series(panel.date).eq(pd.Timestamp(day)).all() for panel in (bars, stats)):
        raise Pending("panel_date")
    _checked_panel(active, bars, stats)
    jobs = [pool.submit(fetch, day) for fetch in (_shanghai, _shenzhen)]
    rows = jobs[0].result() + jobs[1].result()
    eligible = _risk_quotes(day, active, bars, rows)
    master = {row.ts_code: row for row in active.itertuples(index=False)}
    terms = pd.DataFrame([_terms(day, r, master[r[0]]) for r in rows])
    quotes = eligible.rename(columns={"date": "trade_date", "volume": "vol", "open_interest": "oi"})
    result = TushareETFProvider.option_surface_from_bars(terms, quotes)
    if (
        result.empty
        or len(result) != len(stats)
        or not parse_date_series(result.date).eq(pd.Timestamp(day)).all()
        or result.underlying_code.duplicated().any()
        or set(result.underlying_code) != set(stats.underlying_code)
        or not np.isfinite(result.atm_iv).all()
        or not result.atm_iv.gt(0).all()
    ):
        raise Pending("iv_coverage")
    raw = json.dumps(sorted(rows), separators=(",", ":"), allow_nan=False)
    digest = hashlib.sha256(raw.encode()).hexdigest()
    result.attrs["expiry_contracts"] = len(bars) - len(eligible)
    return result, digest


def _existing_conflicts(existing, surface):
    """Compare every published measurement and null mask, ignoring only provenance."""
    previous = existing.set_index("underlying_code")
    replay = surface.set_index("underlying_code").loc[previous.index]
    conflicts = {}
    for col in SURFACE_METRICS:
        if col not in previous or col not in replay:
            conflicts[col] = len(previous)
            continue
        old, new = previous[col], replay[col]
        left = pd.to_numeric(old, errors="coerce").to_numpy(float, na_value=np.nan)
        right = pd.to_numeric(new, errors="coerce").to_numpy(float, na_value=np.nan)
        # Quotes and counts are exact. Derived ratios and IV may differ only
        # in floating point rounding, e.g. a different summation order.
        tolerance = 0.0 if col in {"total_oi", "total_vol", "n_contracts"} else 1e-12
        same = np.isfinite(left) & np.isfinite(right)
        same &= np.isclose(left, right, rtol=tolerance, atol=tolerance)
        same |= old.isna().to_numpy() & new.isna().to_numpy()
        if not same.all():
            conflicts[col] = int((~same).sum())
    return conflicts


def _daily_groups(source, name, start, stop):
    data = recent(source, name, start, stop)
    return dict(iter(data.groupby(parse_date_series(data.date).dt.strftime("%Y-%m-%d"))))


def _keyed(data):
    keys = list(DEFAULT_CONTRACTS.get(TABLE).storage_key)
    data = data.copy()
    data["date"] = parse_date_series(data.date, errors="raise").dt.date
    if data[keys].isna().any().any() or data.duplicated(keys).any():
        raise ValueError("Invalid IV restatement identity")
    return data.set_index(keys).sort_index()


def _originals(source):
    return {p: file_digest(p) for p in files_for(source, TABLE)}


def _write_restatement(source, fresh, originals, result):
    """Stage affected shards only. Keep old bytes outside the active tree.

    fulla_release independently archives and verifies the original remote
    files, receipts and pointer before a candidate can become current.
    """
    from scripts.fulla_backfill import _table_schema, _write_by_year

    incoming = _keyed(fresh.assign(_source=RESTATE_SOURCE))
    dates = set(incoming.index.get_level_values("date"))
    affected = {}
    for path in originals:
        frame = pd.read_parquet(path)
        if parse_date_series(frame.date, errors="raise").dt.date.isin(dates).any():
            affected[path] = frame
    if not affected:
        raise ValueError("Missing original IV shards")
    prior = _keyed(pd.concat(affected.values(), ignore_index=True))
    revise = prior.index.get_level_values("date").isin(dates)
    old = prior.loc[revise]
    for day in dates:
        before = set(old.xs(day, level="date").index)
        after = set(incoming.xs(day, level="date").index)
        if not before or not before < after:
            raise ValueError("Restatement requires a strict subset of existing keys")
    for field in old.columns.difference(incoming.columns):
        incoming[field] = old[field].reindex(incoming.index)
    combined = pd.concat([prior.loc[~revise], incoming], verify_integrity=True).sort_index()
    if not prior.index.difference(combined.index).empty:
        raise ValueError("IV restatement dropped an original key")
    archive = source.parent / "disclosure_review" / "option_iv_restate"
    if not archive.resolve().is_relative_to(source.parent.resolve() / "disclosure_review"):
        raise ValueError("Unsafe IV restatement archive")
    backups = {}
    with TemporaryDirectory(dir=source.parent, prefix=".iv-restate-") as work:
        staged = Path(work) / "market_data"
        _write_by_year(staged, TABLE, combined.reset_index(), "date", _table_schema(TABLE))
        replay = _keyed(read(staged, TABLE))
        pd.testing.assert_frame_equal(combined, replay, check_dtype=False, check_exact=True, check_names=True)
        if _originals(source) != originals:
            raise ValueError("IV archive changed during verification")
        archive.mkdir(parents=True, exist_ok=True)
        for path in affected:
            checksum = originals[path]
            backup = archive / f"{checksum}.parquet"
            if not backup.exists():
                os.link(path, backup)
            if backup.is_symlink() or file_digest(backup) != checksum:
                raise ValueError("IV original backup mismatch")
            backups[path] = backup
        folder = source / result["table_path"]
        folder.mkdir(parents=True, exist_ok=True)
        installed = []
        removed = []
        try:
            for path in files_for(staged, TABLE):
                target = folder / f"restated_{path.stem}_{file_digest(path)[:24]}.parquet"
                os.link(path, target)
                installed.append(target)
            for path in affected:
                path.unlink()
                removed.append(path)
        except OSError:
            for path in removed:
                os.link(backups[path], path)
            for path in installed:
                path.unlink()
            raise
    added = len(incoming) - len(old)
    result.update(
        recomputed_keys=len(old),
        added_rows=added,
        rows_after=result["rows_before"] + added,
        replaced_files=[path.relative_to(source).as_posix() for path in affected],
        original_sha256={path.relative_to(source).as_posix(): originals[path] for path in affected},
    )


def run(source, start, stop, client=None):
    """Historical jobs may fill complete missing sessions independently."""
    return _history(source, start, stop, restating=False)


def restate(source, start, stop, client=None):
    """Explicit, all-or-nothing recomputation of partial sessions in a candidate workspace."""
    return _history(source, start, stop, restating=True)


def _history(source, start, stop, *, restating):
    if start > stop:
        raise ValueError("Invalid IV evidence interval")
    deadline = time.monotonic() + 70 * 60
    days = calendar(source, start, stop)
    if not days:
        raise ValueError("Expected at least one exchange session")
    originals = _originals(source) if restating else {}
    sealed = _daily_groups(source, TABLE, start, stop) if files_for(source, TABLE) else {}
    stats = _daily_groups(source, "option_stats", start, stop)
    bars = _daily_groups(source, "option_daily", start, stop)
    master = _contracts(source)
    pending: dict[str, str] = {}
    evidence: dict[str, str] = {}
    expiry_by_day: dict[str, int] = {}
    conflicts: dict[str, dict[str, int]] = {}
    restated = {}
    partial_sessions = checked_rows = partial_rows = 0
    additions = []
    try:
        check_reference(source, start, stop)
        all_days = True
    except ValueError:
        all_days = False
    with ThreadPoolExecutor(max_workers=2) as pool:
        failures = 0
        for number, day in enumerate(days):
            if number % 50 == 0:
                print(
                    f"IV {day}: {number}/{len(days)}, verified {len(evidence)}, pending {len(pending)}",
                    flush=True,
                )
            if day not in stats or day not in bars:
                pending[day] = "missing_history"
                continue
            existing = sealed.get(day)
            if restating and existing is None:
                pending[day] = "missing_existing"
                continue
            if existing is not None:
                old = existing.underlying_code
                expected = stats[day].underlying_code
                if expected.isna().any() or expected.duplicated().any():
                    pending[day] = "statistics"
                    continue
                invalid = old.isna() | old.duplicated(keep=False) | ~old.isin(expected)
                if invalid.any():
                    pending[day] = "existing_coverage"
                    conflicts[day] = {"underlying_code": int(invalid.sum())}
                    continue
                if len(old) == len(expected):
                    continue
            if failures >= 6 or time.monotonic() >= deadline:
                pending[day] = "transport_unavailable" if failures >= 6 else "time_budget"
                continue
            stamp = pd.Timestamp(day)
            try:
                if not all_days:
                    check_reference(source, stamp.date(), stamp.date())
                active = master.loc[(master.list_date <= stamp) & (master.expiry >= stamp)]
                surface, digest = _surface(day, active, bars[day], stats[day], pool)
                excluded = surface.attrs["expiry_contracts"]
                if existing is not None:
                    differences = _existing_conflicts(existing, surface)
                    if differences:
                        conflicts[day] = differences
                        if not restating:
                            raise Pending("partial_conflict")
                    missing = surface.loc[~surface.underlying_code.isin(existing.underlying_code)]
                    if len(missing) + len(existing) != len(stats[day]) or missing.empty:
                        raise Pending("partial_coverage")
                    if restating:
                        restated[day] = {
                            "source": RESTATE_SOURCE,
                            "sha256": digest,
                            "prior_rows": len(existing),
                            "added_rows": len(missing),
                            "changed_fields": differences,
                            "expiry_contracts": excluded,
                        }
                    else:
                        surface = missing
            except Pending as error:
                failures = 0
                pending[day] = str(error)
            except requests.RequestException as error:
                failures += 1
                pending[day] = type(error).__name__
            except (
                zipfile.BadZipFile,
                ElementTree.ParseError,
                ValueError,
                TypeError,
                KeyError,
                IndexError,
                AttributeError,
            ) as error:
                failures = 0
                pending[day] = type(error).__name__
            else:
                failures = 0
                if existing is not None:
                    checked_rows += len(existing)
                    partial_rows += len(missing)
                    partial_sessions += 1
                if excluded:
                    expiry_by_day[day] = excluded
                additions.append(surface)
                evidence[day] = digest
    result = _metadata(source, TABLE)
    if restating and pending:
        pending.update(dict.fromkeys(evidence, "restate_batch_blocked"))
        restated.clear()
        evidence.clear()
        expiry_by_day.clear()
        partial_sessions = checked_rows = partial_rows = 0
        result["status"] = "conflict"
    elif restating and additions:
        _write_restatement(source, pd.concat(additions, ignore_index=True), originals, result)
    elif additions:
        data = pd.concat(additions, ignore_index=True)
        result = _append(source, TABLE, data, "option_daily+sse.szse.dated_contracts.v1")
        if result["status"] != "ok" or result["added_rows"] != len(data):
            raise ValueError("Incomplete verified surface append")
    elif pending:
        result["status"] = "empty"
    if restating:
        result.update(restated_by_day=restated, restated_sessions=len(restated))
    result.update(
        maintenance="option_iv_restate" if restating else "option_iv_evidence",
        sessions=len(days),
        added_sessions=len(evidence),
        complete=not pending,
        sealed_sessions=len((set(days) & set(sealed)) - set(pending) - set(evidence)),
        partial_sessions=partial_sessions,
        partial_checked_rows=checked_rows,
        partial_added_rows=partial_rows,
        partial_conflicts=conflicts,
        expiry_sessions=len(expiry_by_day),
        expiry_contracts=sum(expiry_by_day.values()),
        expiry_by_day=expiry_by_day,
        surface_paths={
            "full_dated_bulletins": len(evidence) - len(expiry_by_day),
            "dated_bulletins_excluding_same_day_expirations": len(expiry_by_day),
        },
        pending_sessions=len(pending),
        pending_by_day=pending,
        evidence_sha256=evidence,
    )
    return [result]


def dated_surfaces(source, days):
    """Recover a late master in a rolling update, without writing a partial group."""
    first, last = days[0], days[-1]
    if len(days) > 7 or calendar(source, first, last) != [str(day) for day in days]:
        raise Pending("Use a historical job for non-contiguous or longer intervals")
    check_reference(source, first, last)
    master = _contracts(source)
    stats = _daily_groups(source, "option_stats", first, last)
    bars = _daily_groups(source, "option_daily", first, last)
    frames, hashes = [], {}
    with ThreadPoolExecutor(max_workers=2) as pool:
        for day in days:
            stamp, key = pd.Timestamp(day), str(day)
            active = master.loc[(master.list_date <= stamp) & (master.expiry >= stamp)]
            if key not in bars or key not in stats:
                raise Pending("missing_history")
            data, digest = _surface(key, active, bars[key], stats[key], pool)
            frames.append(data)
            hashes[key] = digest
    result = pd.concat(frames, ignore_index=True)
    result["date"] = parse_date_series(result.date, errors="raise")
    return result, hashes
