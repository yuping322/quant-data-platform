"""Reconcile individual instruments after paged, market-wide FullA backfills.

Only run inside the disposable copy used by fulla_backfill. Reference keys
remain in the denominator even if a provider does not cover the exchange.
"""

from __future__ import annotations

import hashlib
import os
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb
import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from qdata.contracts import DEFAULT_CONTRACTS
from qdata.storage._parquet import write_atomic_parquet
from qdata.time_utils import parse_date_series
from scripts.fulla_coverage import files_for
from scripts.fulla_gaps import check_reference
from scripts.fulla_metrics import _replace
from scripts.fulla_panels import _metadata
from scripts.fulla_prefetch import ordered_pages
from scripts.fulla_sessions import transform
from scripts.fulla_snapshot import digest
from scripts.fulla_supplement import normalize_daily_basic

KEYS = ["symbol", "date"]
TABLES = ("daily_basic", "stock_valuation", "money_flow")
EVIDENCE = ("_bse_source_code", "_bse_list_date", "_bse_mapping_sha256")


def _gaps(source, start, stop):
    """Bound the working set to a single year and distinguish missing keys from missing fields."""
    frames = []
    with duckdb.connect(config={"threads": 2, "memory_limit": "1500MB"}) as db:
        for name in ("stock_daily", *TABLES):
            paths = [str(p) for p in files_for(source, name)]
            if not paths:
                raise ValueError(f"Missing reference table: {name}")
            db.read_parquet(paths, union_by_name=True, hive_partitioning=False).create_view(name)
        for year in range(start.year, stop.year + 1):
            bounds = [max(start, date(year, 1, 1)), min(stop, date(year, 12, 31))]
            for name in TABLES:
                if db.execute(
                    f"""SELECT 1 FROM {name} WHERE date::date BETWEEN ? AND ?
                    GROUP BY symbol,date::date HAVING count(*) > 1 LIMIT 1""",
                    bounds,
                ).fetchone():
                    raise ValueError(f"Duplicate {name} member")
            part = db.execute(
                """WITH s AS (
                    SELECT symbol,date::date AS d,close,volume,turnover_rate,adjust FROM stock_daily
                    WHERE date::date BETWEEN ? AND ?
                ), b AS (
                    SELECT symbol,date::date AS d, turnover_rate_f, turnover_rate AS ordinary, circ_mv
                    FROM daily_basic WHERE date::date BETWEEN ? AND ?
                ), v AS (SELECT symbol,date::date AS d FROM stock_valuation WHERE date::date BETWEEN ? AND ?),
                m AS (SELECT symbol,date::date AS d FROM money_flow WHERE date::date BETWEEN ? AND ?)
                SELECT s.symbol,s.d AS date,close,volume,adjust,ordinary,circ_mv,
                       s.turnover_rate AS daily_rate,
                       b.d IS NULL AS daily_basic, v.d IS NULL AS stock_valuation,
                       m.d IS NULL AS money_flow, s.turnover_rate IS NULL AS stock_daily,
                       (b.d IS NOT NULL AND turnover_rate_f IS NULL) AS free_float
                FROM s LEFT JOIN b USING(symbol,d) LEFT JOIN v USING(symbol,d) LEFT JOIN m USING(symbol,d)
                WHERE b.d IS NULL OR v.d IS NULL OR m.d IS NULL OR s.turnover_rate IS NULL
                   OR turnover_rate_f IS NULL""",
                bounds * 4,
            ).df()
            frames.append(part)
    gaps = pd.concat(frames, ignore_index=True)
    if (
        not gaps.symbol.astype("string").str.fullmatch(r"\d{6}\.(SH|SZ|BJ)", na=False).all()
        or gaps.duplicated(KEYS).any()
    ):
        raise ValueError("Invalid reference symbol or duplicate key")
    if not gaps.adjust.eq("none").fillna(False).all():
        raise ValueError("Expected unadjusted closing prices")
    return gaps


def _listings(source, gaps):
    paths = [str(p) for p in files_for(source, "stock_info")]
    if not paths:
        return pd.Series(False, index=gaps.index)
    with duckdb.connect() as db:
        directory = db.read_parquet(paths, union_by_name=True, hive_partitioning=False)
        if "list_date" not in directory.columns:
            return pd.Series(False, index=gaps.index)
        rows = directory.project("symbol, list_date").distinct().df()
    rows["list_date"] = parse_date_series(rows.list_date)
    known = rows.dropna().drop_duplicates()
    known = known.loc[~known.symbol.duplicated(keep=False)].set_index("symbol").list_date
    return gaps.date.lt(gaps.symbol.map(known))


def _probe(client, api, needed, *, rejected=None):
    if needed.empty:
        return pd.DataFrame()
    spans = needed.groupby("symbol").date.agg(["min", "max"])
    queries = [
        {"ts_code": symbol, "start_date": first.strftime("%Y%m%d"), "end_date": last.strftime("%Y%m%d")}
        for symbol, first, last in spans.itertuples()
    ]
    print(f"{api}: checking {len(needed)} specific observations across {len(spans)} symbols", flush=True)
    output = []
    windows = ordered_pages(client, api, queries, limit=4000, max_pages=5)
    for query, raw in zip(queries, windows, strict=True):
        if raw.empty:
            continue
        reason = None
        if "ts_code" not in raw or not raw.ts_code.eq(query["ts_code"]).fillna(False).all():
            reason = "wrong_code"
        elif "trade_date" not in raw:
            reason = "wrong_date"
        else:
            dates = parse_date_series(raw.trade_date, errors="raise" if rejected is None else "coerce")
            if not dates.between(pd.Timestamp(query["start_date"]), pd.Timestamp(query["end_date"])).all():
                reason = "wrong_date"
            elif dates.duplicated().any():
                reason = "duplicate"
        if reason:
            if rejected is None:
                raise ValueError(f"{api}: ignored filter or ambiguous observation")
            # Some retired codes return the *new* symbol, or a market-wide
            # response. Never cherry-pick rows from a mis-scoped request.
            rejected[reason] = rejected.get(reason, 0) + 1
            continue
        output.append(raw.assign(symbol=raw.ts_code, date=dates))
    if not output:
        return pd.DataFrame()
    answers = pd.concat(output, ignore_index=True)
    result = answers.merge(
        needed[[*KEYS, "close", "ordinary", "circ_mv"]], on=KEYS, suffixes=("", "_ref"), validate="1:1"
    )
    if api == "daily_basic" and not result.empty:
        if "close_ref" not in result or "circ_mv_ref" not in result:
            raise ValueError("daily_basic: missing confirmation fields")
        for field in ("close", "turnover_rate", "circ_mv"):
            result[field] = pd.to_numeric(result[field], errors="raise").astype(float)
        matched = np.isclose(result.close, result.close_ref, rtol=0, atol=1e-6)
        matched &= np.isfinite(result[["close", "turnover_rate", "circ_mv"]]).all(axis=1)
        matched &= result.close.gt(0) & result.turnover_rate.ge(0) & result.circ_mv.gt(0)
        matched &= result.ordinary.isna() | np.isclose(result.turnover_rate / 100, result.ordinary)
        matched &= result.circ_mv_ref.isna() | np.isclose(result.circ_mv_ref, result.circ_mv, rtol=1e-7)
        result = result.loc[matched.fillna(False)]
    elif api == "moneyflow" and not result.empty:
        required = ["net_mf_amount", "net_mf_vol"] + [
            f"{side}_{size}_amount" for side in ("buy", "sell") for size in ("sm", "md", "lg", "elg")
        ]
        result[required] = result[required].astype(float)
        result = result.loc[np.isfinite(result[required]).all(axis=1)]
    return result.drop(columns=["symbol", "date", "close_ref", "ordinary", "circ_mv_ref"], errors="ignore")


def _converted(name, raw, keys):
    if raw.empty or keys.empty:
        return pd.DataFrame()
    days = parse_date_series(raw.trade_date, errors="raise")
    if name == "daily_basic":
        result = normalize_daily_basic(raw)
    elif name == "stock_valuation":
        result = transform(name, raw, days.iloc[0], None).assign(pub_date=days)
        result = result.loc[result.market_cap.gt(0) & result.circulating_shares.gt(0)]
    else:
        result = transform(name, raw, None, None)
    result["date"] = days
    result = result.merge(keys[KEYS], on=KEYS, validate="1:1")
    return result.assign(_source="moneyflow" if name == "money_flow" else "daily_basic")


def _stage_new(work, source, report, patch, pending):
    if patch.empty:
        return
    name = report["table"]
    schema = {f.name: f.dtype for f in DEFAULT_CONTRACTS.get(name).fields}
    if name == "stock_valuation":
        schema["_unit_version"] = "string"
    if EVIDENCE[0] in patch:
        schema.update(dict.fromkeys(EVIDENCE, "string"))
    patch = patch.reindex(columns=list(schema)).sort_values(KEYS)
    if not np.isfinite(patch.select_dtypes("number").fillna(0)).all().all():
        raise ValueError(f"Non-finite {name} values")
    tmp = work / f"{name}.parquet"
    write_atomic_parquet(patch, tmp, schema=schema)
    stored = pq.ParquetFile(tmp).read(columns=KEYS).to_pandas()
    stored["date"] = parse_date_series(stored.date, errors="raise")
    if not pd.MultiIndex.from_frame(stored).equals(pd.MultiIndex.from_frame(patch[KEYS])):
        raise ValueError(f"{name}: failed key readback")
    target = source / report["table_path"] / f"members_{digest(tmp)[:24]}.parquet"
    if target.exists():
        raise ValueError(f"Unexpected existing patch for {name}")
    pending.append((tmp, target))
    report["added_rows"] = len(patch)
    report["rows_after"] += len(patch)


def _fill(work, source, name, field, confirmed, pending):
    if confirmed.empty or field not in confirmed:
        return 0
    values = confirmed.set_index(KEYS)[field].dropna()
    values = values.loc[values.ge(0) & np.isfinite(values)]
    if values.empty:
        return 0
    count = 0
    for path in files_for(source, name):
        pf = pq.ParquetFile(path)
        sample = pf.read(columns=[*KEYS, field]).to_pandas()
        missing = sample.reindex(columns=[field])[field].isna()
        if not missing.any():
            continue
        dates = parse_date_series(sample.date.loc[missing], errors="raise")
        selected = pd.MultiIndex.from_arrays([sample.symbol.loc[missing], dates])
        matches = values.reindex(selected).set_axis(dates.index).dropna()
        if matches.empty:
            continue
        table = pf.read()
        column = pd.to_numeric(sample.reindex(columns=[field])[field], errors="raise").astype(float)
        column.loc[matches.index] = matches
        updated = _replace(table, field, column, pa.float64())
        if EVIDENCE[0] in confirmed:
            proof = confirmed.set_index(KEYS).reindex(selected).set_axis(dates.index).loc[matches.index]
            for key in EVIDENCE:
                # Field-level repairs can occur after an earlier whole-row repair.
                # Keep their evidence separate, even if the mapping has changed.
                tag = f"_{field}{key}"
                previous = (
                    table[tag].to_pandas().astype("string")
                    if tag in table.column_names
                    else pd.Series(pd.NA, index=sample.index, dtype="string")
                )
                if previous.loc[matches.index].notna().any() or proof[key].isna().any():
                    raise ValueError("Conflicting or incomplete code mapping provenance")
                previous.loc[matches.index] = proof[key]
                updated = _replace(updated, tag, previous, pa.string())
        tmp = work / f"part-{len(pending)}.parquet"
        pq.write_table(updated, tmp, compression="zstd")
        if pq.read_metadata(tmp).num_rows != len(sample):
            raise ValueError("Updated file failed readback")
        pending.append((tmp, path))
        count += len(matches)
    return count


def run(source: Path, start: date, stop: date, client):
    sessions = check_reference(source, start, stop)
    gaps = _gaps(source, start, stop)
    gaps["pre_listing"] = _listings(source, gaps)
    basic_keys = gaps[["daily_basic", "stock_valuation", "free_float", "stock_daily"]].any(axis=1)
    basic = _probe(client, "daily_basic", gaps.loc[basic_keys])
    money = _probe(client, "moneyflow", gaps.loc[gaps.money_flow])
    return _store(source, sessions, gaps, basic, money)


def _store(source, sessions, gaps, basic, money, mapping=None):
    reports = []
    pending: list[tuple[Path, Path]] = []
    with TemporaryDirectory(dir=source, prefix=".members-") as folder:
        work = Path(folder)
        for name in (*TABLES, "stock_daily"):
            info = _metadata(source, name)
            needed = gaps.loc[gaps[name]]
            info.update(maintenance="member_repair", sessions=sessions, missing_before=len(needed))
            targets = needed
            if mapping is not None:
                info.update(maintenance="bse_aliases", **mapping, **_counts(needed, name))
                targets = needed.loc[needed[f"query_{name}"]]
            if name == "stock_daily":
                fields = _converted("daily_basic", basic, targets)
                if mapping is None:
                    if not fields.empty:
                        fields = fields[[*KEYS, "turnover_rate"]]
                    existing = needed.loc[needed.ordinary.notna(), [*KEYS, "ordinary"]].rename(
                        columns={"ordinary": "turnover_rate"}
                    )
                    fields = pd.concat([existing, fields], ignore_index=True).drop_duplicates(KEYS)
                added = _fill(work, source, name, "turnover_rate", fields, pending)
                info["turnover_filled"] = added
                patch = fields
            else:
                patch = _converted(name, money if name == "money_flow" else basic, targets)
                _stage_new(work, source, info, patch, pending)
                added = len(patch)
                if name == "daily_basic":
                    missing_free = gaps.loc[gaps.free_float]
                    info["free_float_missing_before"] = len(missing_free)
                    if mapping is not None:
                        info["free_float_counts"] = _counts(missing_free, name)
                        missing_free = missing_free.loc[missing_free.query_daily_basic]
                    free = _converted(name, basic, missing_free)
                    info["free_float_filled"] = _fill(work, source, name, "turnover_rate_f", free, pending)
                    if mapping is not None:
                        new_missing = len(patch) - int(
                            patch.get("turnover_rate_f", pd.Series()).notna().sum()
                        )
                        info["free_float_unresolved"] = (
                            info["free_float_missing_before"] - info["free_float_filled"] + new_missing
                        )
            remaining = (
                needed
                if not added
                else needed.loc[
                    ~pd.MultiIndex.from_frame(needed[KEYS]).isin(pd.MultiIndex.from_frame(patch[KEYS]))
                ]
            )
            if len(remaining) + added != len(needed):
                raise ValueError(f"Member reconciliation failed for {name}")
            if mapping is not None:
                info.update(
                    alias_filled=added,
                    complete=not len(remaining) and not info.get("free_float_unresolved", 0),
                )
            info.update(
                unresolved=len(remaining),
                unresolved_market=remaining.symbol.str[-2:].value_counts().to_dict(),
                unresolved_year=remaining.date.dt.year.value_counts().to_dict(),
                before_known_listing=int(remaining.pre_listing.sum()),
                without_volume=int(remaining.volume.eq(0).sum()),
            )
            old_paths = set(files_for(source, name))
            info["replaced_files"] = [
                target.relative_to(source).as_posix() for _, target in pending if target in old_paths
            ]
            reports.append(info)
        for tmp, target in pending:
            target.parent.mkdir(parents=True, exist_ok=True)
            os.replace(tmp, target)
    return reports


def _code_map(client):
    """Digest all three official fields, including rows rejected from the one-to-one relation."""
    # https://tushare.pro/document/2?doc_id=375 documents the unfiltered request.
    raw = client.call("bse_mapping")
    columns = ["o_code", "n_code", "list_date"]
    if not raw.empty and not set(columns).issubset(raw):
        raise ValueError("Incomplete bse_mapping schema")
    records = raw.reindex(columns=columns).astype("string")
    payload = records.sort_values(columns).to_csv(index=False, lineterminator="\n")
    both = pd.concat([records.o_code, records.n_code], ignore_index=True)
    unique = both[both.str.fullmatch(r"[0-9]{6}\.BJ", na=False) & ~both.duplicated(keep=False)]
    stamps = records.list_date.where(records.list_date.str.fullmatch("[0-9]{8}", na=False))
    records["list_date"] = pd.to_datetime(stamps, format="%Y%m%d", errors="coerce")
    valid = records.loc[records.o_code.isin(unique) & records.n_code.isin(unique) & records.list_date.notna()]
    stats = {
        "mapping_sha256": hashlib.sha256(payload.encode("utf-8")).hexdigest(),
        "mapping_rows": len(records),
        "mapping_valid": len(valid),
        "mapping_rejected": len(records) - len(valid),
    }
    return pd.concat(
        [
            valid.rename(columns={"o_code": "symbol", "n_code": "other"}),
            valid.rename(columns={"n_code": "symbol", "o_code": "other"}),
        ],
        ignore_index=True,
    ), stats


def _other_keys(source, gaps, start, stop):
    """Consult the full lake, including partner bars with no gaps of their own."""
    lookup = gaps.loc[gaps.other.notna(), ["other", "date"]].reset_index(names="row_id")
    with duckdb.connect(config={"threads": 2, "memory_limit": "1GB"}) as db:
        db.register("candidates", lookup)
        for name in (*TABLES, "stock_daily"):
            field = f"other_{name}"
            gaps[field] = False
            if lookup.empty:
                continue
            paths = [str(p) for p in files_for(source, name)]
            rows = db.execute(
                """SELECT c.row_id FROM candidates c SEMI JOIN
                (SELECT symbol, date::date AS d FROM read_parquet(?, union_by_name=true,
                    hive_partitioning=false) WHERE date::date BETWEEN ? AND ?) t
                ON c.other=t.symbol AND c.date=t.d""",
                [paths, start, stop],
            ).df()
            gaps.loc[rows.row_id, field] = True


def _counts(needed, name):
    bj = needed.symbol.str.endswith(".BJ")
    return {
        "missing_market": needed.symbol.str[-2:].value_counts().to_dict(),
        "non_bj": int((~bj).sum()),
        "unmapped": int((bj & needed.other.isna()).sum()),
        "pre_listing": int(needed.pre_listing.sum()),
        "post_listing": int(needed.post_listing.sum()),
        "listing_disputed": int((needed.post_listing & needed.directory_pre_listing).sum()),
        "both_daily_codes": int(needed.other_stock_daily.sum()),
        "existing_alias_keys": int(needed[f"other_{name}"].sum()),
        "queried_alias_keys": int(needed[f"query_{name}"].sum()),
    }


def _alias_probe(client, api, targets, mapping):
    """Only translate a returned key after an exact partner-code and session join."""
    candidate = targets.assign(symbol=targets.other, ordinary=targets.ordinary.fillna(targets.daily_rate))
    rejected: dict[str, int] = {}
    raw = _probe(client, api, candidate, rejected=rejected)
    mapping[f"{api}_rejected_queries"] = rejected
    mapping[f"{api}_alias_queries"] = int(candidate.symbol.nunique())
    if raw.empty:
        return raw
    keyed = raw.rename(columns={"ts_code": "other"}).assign(date=parse_date_series(raw.trade_date))
    verified = keyed.merge(
        targets[["other", "date", "symbol", "list_date"]], on=["other", "date"], validate="1:1"
    )
    if len(verified) != len(raw):
        raise ValueError("Unmatched alias response")
    verified["trade_date"] = verified.date.dt.strftime("%Y%m%d")
    verified["_bse_mapping_sha256"] = mapping["mapping_sha256"]
    verified["_bse_list_date"] = verified.list_date.dt.strftime("%Y-%m-%d")
    return verified.drop(columns=["date", "list_date"]).rename(
        columns={"symbol": "ts_code", "other": "_bse_source_code"}
    )


def run_aliases(source: Path, start: date, stop: date, client):
    """Try only official BSE aliases, retaining the exact stock_daily identity and denominator."""
    sessions = check_reference(source, start, stop)
    gaps = _gaps(source, start, stop)
    relation, mapping = _code_map(client)
    gaps = gaps.merge(relation, on="symbol", how="left", validate="m:1")
    gaps["pre_listing"] = gaps.date.lt(gaps.list_date)
    gaps["post_listing"] = gaps.date.ge(gaps.list_date)
    gaps["directory_pre_listing"] = _listings(source, gaps)
    _other_keys(source, gaps, start, stop)
    safe = gaps.post_listing & ~gaps.directory_pre_listing & ~gaps.other_stock_daily
    safe &= np.isfinite(gaps.close) & gaps.close.gt(0)
    safe &= gaps.ordinary.isna() | gaps.daily_rate.isna() | np.isclose(gaps.ordinary, gaps.daily_rate)
    for name in (*TABLES, "stock_daily"):
        # Never append a second economic observation when the other code already exists.
        wanted = (gaps.daily_basic | gaps.free_float) if name == "daily_basic" else gaps[name]
        gaps[f"query_{name}"] = safe & wanted & ~gaps[f"other_{name}"]

    # moneyflow does not carry the closing quote. Require independent price
    # confirmation on the mapped code, even if only money_flow is missing.
    basic_keys = gaps[[f"query_{name}" for name in (*TABLES, "stock_daily")]].any(axis=1)
    basic = _alias_probe(client, "daily_basic", gaps.loc[basic_keys], mapping)
    money = _alias_probe(client, "moneyflow", gaps.loc[gaps.query_money_flow], mapping)
    mapping.update(confirmation_keys=int(basic_keys.sum()), confirmed_close=len(basic))
    if not money.empty:
        keys = ["ts_code", "_bse_source_code", "trade_date"]
        matched = money.merge(basic[keys], on=keys, validate="1:1") if not basic.empty else money.iloc[:0]
        mapping["money_without_confirmed_close"] = len(money) - len(matched)
        money = matched
    else:
        mapping["money_without_confirmed_close"] = 0
    return _store(source, sessions, gaps, basic, money, mapping)
