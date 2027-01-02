"""Opt-in compatibility repairs in a disposable backfill workspace.

Only fulla_release may install the resulting candidate. A flat file is often
the base of an append-only dataset. Moving it into the shard directory keeps
every historical observation, including older versions with nullable keys.
"""

from __future__ import annotations

import os
import re
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb
import pyarrow.parquet as pq

from scripts.fulla_coverage import files_for
from scripts.fulla_panels import _metadata
from scripts.fulla_snapshot import digest

LAYOUTS = (
    "shibor_rate",
    "concept_list",
    "convert_bond_list",
    "etf_list",
    "fund_list",
    "name_history",
    "stock_info",
)
COMPACT = ("daily_basic", "money_flow")
MAINTENANCE = (
    "compat_compact",
    "history_metrics",
    "member_repair",
    "price_members",
    "release_units",
    "forecast_units",
    "bse_aliases",
    "field_repair",
    "verified_filings",
    "verified_quotes",
    "halt_evidence",
    "hygiene",
    "option_iv_evidence",
    "option_iv_restate",
    "official_indices",
    "etf_evidence",
)


def _paths(source, name):
    paths = files_for(source, name)
    if not paths or len({p.relative_to(source).parts[0] for p in paths}) != 1:
        raise ValueError(f"Expected one nonempty layer for {name}")
    return paths


def _layout(source, name):
    info = _metadata(source, name)
    old = _paths(source, name)
    for path in old:
        if len(path.relative_to(source).parts) != 2:
            continue
        target = path.parent / name / f"base_{digest(path)[:24]}.parquet"
        target.parent.mkdir(exist_ok=True)
        if target.exists():
            raise ValueError(f"Ambiguous duplicate base for {name}")
        os.replace(path, target)
        info["replaced_files"].append(path.relative_to(source).as_posix())
    info["maintenance"] = "layout"
    return info


def _compact(source, name):
    info = _metadata(source, name)
    original = _paths(source, name)
    # The independent online health check reads individual recent sessions.
    dated = sorted(p for p in original if re.fullmatch(r"\d{4}_\d\d_\d\d", p.stem))
    keep = set(dated[-10:]) if name == "money_flow" else set()
    paths = [p for p in original if p not in keep]
    info["maintenance"] = "compact"
    if not paths:
        return info
    with (
        TemporaryDirectory(dir=source, prefix=".compact-") as work,
        duckdb.connect(config={"memory_limit": "1500MB", "threads": 2}) as db,
    ):
        db.read_parquet([str(p) for p in paths], union_by_name=True, hive_partitioning=False).create_view(
            "old"
        )
        if db.execute("SELECT 1 FROM old WHERE date IS NULL OR symbol IS NULL LIMIT 1").fetchone():
            raise ValueError(f"{name}: invalid date or symbol")
        years = db.execute("SELECT DISTINCT year(date::date) FROM old ORDER BY 1").fetchall()
        target = source / info["table_path"]
        target.mkdir(exist_ok=True)
        staged = []
        for (year,) in years:
            part = db.sql(f"SELECT * FROM old WHERE year(date::date) = {int(year)}")
            if part.aggregate("count(*) - count(distinct (symbol,date::date))").fetchall()[0][0]:
                raise ValueError(f"{name}: duplicate keys in {year}")
            dest = Path(work) / f"{year}.parquet"
            part.order("date, symbol").write_parquet(str(dest), compression="zstd")
            check = db.read_parquet(str(dest), hive_partitioning=False)
            if part.shape != check.shape or part.except_(check).limit(1).fetchall():
                raise ValueError(f"{name}: changed observations in {year}")
            staged.append(dest)
        if sum(pq.read_metadata(p).num_rows for p in [*staged, *keep]) != info["rows_before"]:
            raise ValueError("Compaction changed total")
        for path in staged:
            os.replace(path, target / path.name)
        active = {target / p.name for p in staged}
        for path in paths:
            if path not in active:
                path.unlink()
                info["replaced_files"].append(path.relative_to(source).as_posix())
    return info


def run_maintenance(source: Path, operation: str, start, stop, client=None):
    if operation == "compat_compact":
        return [_layout(source, n) for n in LAYOUTS if files_for(source, n)] + [
            _compact(source, n) for n in COMPACT if files_for(source, n)
        ]
    if operation == "etf_evidence":
        from scripts.fulla_etf_evidence import run as shares

        return shares(source, start, stop, client)
    if operation == "official_indices":
        from scripts.fulla_official_indices import run as official_indices

        return official_indices(source, start, stop, client)
    if operation == "hygiene":
        from scripts.fulla_hygiene import run as hygiene

        return hygiene(source, start, stop, client)
    if operation == "option_iv_evidence":
        from scripts.fulla_option_evidence import run as dated_options

        return dated_options(source, start, stop, client)
    if operation == "option_iv_restate":
        from scripts.fulla_option_evidence import restate

        return restate(source, start, stop, client)
    if operation == "halt_evidence":
        from scripts.fulla_halts import run as halts

        return halts(source, start, stop, client)
    if operation == "bse_aliases":
        from scripts.fulla_member_repair import run_aliases

        return run_aliases(source, start, stop, client)
    if operation in {"release_units", "forecast_units"}:
        from scripts.fulla_release_units import run as release_units

        return release_units(source, start, stop, client, forecasts_only=operation == "forecast_units")
    if operation == "price_members":
        from scripts.fulla_price_members import run as price_members

        return price_members(source, start, stop, client)
    if operation == "member_repair":
        from scripts.fulla_member_repair import run as member_repair

        return member_repair(source, start, stop, client)
    if operation in ("verified_filings", "verified_quotes"):
        from scripts.fulla_verified_fields import run as verified_fields

        return verified_fields(source, operation, start, stop, client)
    if operation == "field_repair":
        from scripts.fulla_field_repair import run as field_repair

        return field_repair(source, start, stop, client)
    if operation == "history_metrics":
        from scripts.fulla_metrics import enrich_history

        return enrich_history(source, start, stop, client=client)
    raise ValueError("Unsupported maintenance operation")
