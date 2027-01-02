"""Replay independent history groups in disposable local snapshots. No publish operation."""

from __future__ import annotations

import argparse
import json
import os
import shutil
import traceback
from datetime import date, datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from zoneinfo import ZoneInfo

from scripts import fulla_backfill as bf
from scripts import fulla_baseline, fulla_release, fulla_snapshot
from scripts.fulla_index_resolution import BenchmarkError
from scripts.fulla_market_fields import INPUTS as MARKET_INPUTS
from scripts.fulla_verified_fields import GROUPS as VERIFIED_FIELDS

OPTIONS = {"option_stats", "option_daily", "option_list"}
OPTION_EVIDENCE = {"option_iv_evidence", "option_iv_restate"}
SUPPORTED = (
    set(bf.ALL_TABLES)
    - (
        set(bf.MAINTENANCE)
        - (
            OPTION_EVIDENCE
            | {"official_indices", "price_members", "release_units", "forecast_units"}
            | set(VERIFIED_FIELDS)
        )
    )
    - {
        "industry",
        "audit_opinion",
        "shareholder_changes",
        "equity_pledge",
        "stock_pledge_detail",
    }
)


def plan(tables, start, stop, files):
    options_only = set(tables) <= (OPTIONS | OPTION_EVIDENCE | set(bf.OPTION_REBUILDS))
    if (
        not tables
        or set(tables) - SUPPORTED
        or not start <= stop
        or start.year != stop.year
        or (stop - start).days > (61 if options_only else 30)
    ):
        raise ValueError("Select sources within 31 days (62 for options only) and one year")
    groups = {}
    for name in tables:
        names = OPTIONS if name in OPTIONS or name == "option_stats_rebuild" else {name}
        if name in ("option_iv_rebuild", "etf_option_iv_surface", *OPTION_EVIDENCE):
            names = OPTIONS | {"etf_option_iv_surface"}
        if name in VERIFIED_FIELDS:
            names = VERIFIED_FIELDS[name]
            if name == "verified_quotes":
                names = names | MARKET_INPUTS
        if name == "forecast_units":
            names = {"performance_forecast"}
        if name == "release_units":
            names = {"performance_forecast", "restricted_release"}
        if name == "price_members":
            names = {"stock_daily", "adj_factor", "stk_limit_price"}
        if name == "official_indices":
            names = {"index_weight", "index_components", "stock_info", "stock_daily", "stock_suspend"}
        if name in bf.DERIVED_STATEMENTS:
            names = {name, bf.DERIVED_STATEMENTS[name]}
        if name in OPTIONS:
            name = "option_stats"
        wanted = names | {"trading_calendar"}
        if name in (
            "daily_basic",
            "money_flow",
            "option_stats",
            *bf.OPTION_REBUILDS,
            "etf_option_iv_surface",
            *OPTION_EVIDENCE,
            "stock_suspend",
            *bf.PRIMARY,
        ):
            wanted.add("stock_daily")
        if name == "index_components":
            wanted.add("index_weight")
        if name == "etf_nav_premium":
            wanted.add("etf_hist")
        selected = []
        for path in files:
            if not fulla_release.SHARD.fullmatch(path):
                raise ValueError("Invalid sample file")
            table = path.split("/")[1].removesuffix(".parquet")
            if table not in wanted:
                continue
            stem = Path(path).stem
            if table in (*bf.PRIMARY, "money_flow") and stem[:4].isdigit() and int(stem[:4]) != start.year:
                continue
            selected.append(path)
        if not selected:
            raise ValueError("No matching shards")
        groups[name] = sorted(selected)
    return groups


def replay(root, doc, groups, start, stop, observed, client, *, confirmed_only=False):
    bf.check_scope(groups, confirmed_only)
    source = root / "market_data"
    hashes = doc["metadata"]["fulla_files"]
    paths = set().union(*groups.values())
    fulla_release.check_files(source, {p: hashes[p] for p in paths})
    report = {
        "snapshot": doc["snapshot_id"],
        "publishable": False,
        "confirmed_only": confirmed_only,
        "files": len(paths),
        "start": str(start),
        "end": str(stop),
        "groups": {},
    }
    for name, selected in groups.items():
        try:
            with TemporaryDirectory() as tmp:
                work = Path(tmp)
                for rel in selected:
                    dest = work / "market_data" / rel
                    dest.parent.mkdir(parents=True, exist_ok=True)
                    shutil.copyfile(source / rel, dest)
                fulla_snapshot.build(work, work / "market_data", minimum=1)
                result = bf.run_backfill(
                    work,
                    client,
                    tables=[name],
                    start_year=start.year,
                    end_year=stop.year,
                    start_date=start,
                    end_date=stop,
                    observed=observed,
                    minimum_tables=1,
                    confirmed_only=confirmed_only,
                )
                group = {
                    "scope_accepted": result["publishable"],
                    "complete": result["publishable"]
                    and all(r.get("complete", True) for r in result["results"]),
                    "tables": [
                        {
                            k: v
                            for k, v in {**item.get("coverage", {}), **item.get("audit", {}), **item}.items()
                            if k
                            in {
                                "table",
                                "status",
                                "rows_before",
                                "rows_after",
                                "added_rows",
                                "missing_periods",
                                "filing_checks",
                                "added_sessions",
                                "sealed_sessions",
                                "pending_sessions",
                                "pending_by_day",
                                "expiry_sessions",
                                "expiry_contracts",
                                "partial_sessions",
                                "partial_checked_rows",
                                "partial_added_rows",
                                "partial_conflicts",
                                "surface_paths",
                                "restated_sessions",
                                "restated_by_day",
                                "benchmarks",
                                "benchmark_gaps",
                                "benchmark_lag",
                                "accepted_benchmarks",
                                "missing_org_rows",
                                "missing_publication",
                                "missing_bj_rows",
                                "missing_other_rows",
                                "unresolved",
                                "unresolved_by_day",
                                "missing_before",
                                "unresolved_market",
                                "unresolved_year",
                                "missing_session_keys",
                                "unconfirmed_bars",
                                "rejected_requests",
                                "daily_checks",
                                "code_checks",
                                "date_checks",
                                "checked_dates",
                                "unchecked_dates",
                                "market_checks",
                                "filled_rows",
                                "filled_values",
                                "filled",
                                "methods",
                                "window_rows",
                                "share_unit_checks",
                                "capital_requests",
                                "batch_requests",
                                "company_requests",
                                "converted_rows",
                                "current_rows",
                                "previously_converted",
                                "unverified_unit_rows",
                                "unit_unverified_reasons",
                                "unmatched_source_counts",
                                "unmatched_field_counts",
                                "remaining_null",
                                "recomputed_keys",
                                "conflicting_rows_held",
                                "revisions_resolved",
                                "observation_only",
                                "unavailable_fields",
                                "staged_rows_verified",
                                "recovered_rows",
                                "absent_bars_by_day",
                                "absent_contracts",
                                "absent_codes",
                                "szse_checked",
                                "szse_examples",
                                "szse_oi_differences",
                                "szse_mismatches",
                                "unmatched_rows",
                                "first_observation",
                                "last_observation",
                                "observed_sessions",
                                "excluded_off_exchange",
                                "share_identifier_exceptions",
                                "existing_key_changes",
                                "changed_fields",
                                "held_disclosure_dates",
                                "held",
                                "scope",
                                *bf.CONFIRMED_COUNTS,
                                "nav_diagnostics",
                                "invalid_nav",
                                "nav_rechecked",
                                "nav_recovered",
                                "nav_recheck_failed",
                                "missing_days",
                            }
                        }
                        for item in result["results"]
                    ],
                }
                if name in VERIFIED_FIELDS:
                    # Distinguish successful replay from a net coverage gain.
                    group["filled_values"] = sum(r["filled_values"] for r in result["results"])
                    group["coverage_improved"] = bool(group["filled_values"])
        except Exception as exc:
            frame = traceback.extract_tb(exc.__traceback__)[-1]
            group = {
                "complete": False,
                "failure": type(exc).__name__,
                "location": f"{frame.name}@{frame.lineno}",
            }
            if isinstance(exc, BenchmarkError):
                group["benchmarks"] = exc.benchmarks
        print(name, group, flush=True)
        report["groups"][name] = group
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    target = parser.add_mutually_exclusive_group(required=True)
    target.add_argument("--files", type=Path)
    target.add_argument("--report", type=Path)
    args = parser.parse_args()
    doc, _, _, _ = fulla_baseline.inputs(args.root)
    observed = datetime.now(ZoneInfo("Asia/Shanghai")).date()
    start, stop = (date.fromisoformat(os.environ[k]) for k in ("SAMPLE_START", "SAMPLE_END"))
    if stop > observed:
        raise ValueError("Future end date")
    groups = plan(bf._parse_tables(os.environ["SAMPLE_TABLES"]), start, stop, doc["metadata"]["fulla_files"])
    confirmed_only = os.environ.get("CONFIRMED_ONLY") == "true"
    bf.check_scope(groups, confirmed_only)
    if args.files:
        args.files.write_text("".join(f"market_data/{p}\n" for p in sorted(set().union(*groups.values()))))
        return
    with TemporaryDirectory() as cache:
        result = replay(
            args.root,
            doc,
            groups,
            start,
            stop,
            observed,
            bf.TushareBackfillClient(checkpoint_dir=Path(cache)),
            confirmed_only=confirmed_only,
        )
    args.report.write_text(json.dumps(result, allow_nan=False))
    criterion = "scope_accepted" if confirmed_only else "complete"
    if any(not g.get(criterion) for g in result["groups"].values()):
        raise SystemExit("Some samples need review. See the aggregate history report.")


if __name__ == "__main__":
    main()
