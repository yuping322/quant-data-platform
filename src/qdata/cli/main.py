"""Operational CLI for qdata.

Read-only commands (``datasets``, ``describe``, ``query``, ``snapshots``,
``status``) never import a provider SDK and never create a directory, so they
stay usable for inspecting a broken environment or read-only mounted Drive lake.
Write commands all accept ``--dry-run`` and report a structured exit code.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from collections.abc import Sequence
from typing import Any

# Exit codes are part of the interface: a scheduler distinguishes "the data has
# a gap" from "the command itself blew up".
EXIT_OK = 0
EXIT_PARTIAL = 2
EXIT_FAILED = 3
EXIT_USAGE = 4


def _print(payload: Any, as_json: bool) -> None:
    if as_json:
        print(json.dumps(payload, default=str, ensure_ascii=False, indent=2, allow_nan=False))
        return
    if isinstance(payload, list):
        for item in payload:
            print(_line(item))
    elif isinstance(payload, dict):
        for key, value in payload.items():
            print(f"{key}: {_line(value)}")
    else:
        print(payload)


def _line(item: Any) -> str:
    if isinstance(item, dict):
        return "  ".join(f"{k}={v}" for k, v in item.items())
    return str(item)


# --------------------------------------------------------------------- commands


def cmd_datasets(args: argparse.Namespace) -> int:
    from qdata.contracts import DEFAULT_CONTRACTS

    rows = [
        {
            "dataset": c.name,
            "version": c.version,
            "primary_key": ",".join(c.primary_key),
            "partition": c.partition_spec or "-",
            "pit": c.time_semantics.pit_policy,
        }
        for c in DEFAULT_CONTRACTS.list()
        if not args.pattern or args.pattern in c.name
    ]
    _print(rows, args.json)
    return EXIT_OK


def cmd_describe(args: argparse.Namespace) -> int:
    from qdata.contracts import DEFAULT_CONTRACTS

    contract = DEFAULT_CONTRACTS.get_or_none(args.dataset)
    if contract is None:
        print(f"unknown dataset: {args.dataset}", file=sys.stderr)
        return EXIT_USAGE
    payload = {
        "dataset": contract.name,
        "version": contract.version,
        "primary_key": list(contract.primary_key),
        "partition_spec": contract.partition_spec,
        "partition_granularity": contract.partition_granularity,
        "time_semantics": contract.time_semantics.__dict__,
        "adjustment": contract.adjustment_policy.__dict__,
        "quality": contract.quality_policy.__dict__,
        "fields": [
            {
                "name": f.name,
                "dtype": f.dtype,
                "unit": f.unit,
                "currency": f.currency,
                "required": f.required,
                "description": f.description,
            }
            for f in contract.fields
        ],
    }
    _print(payload, args.json or True)
    return EXIT_OK


def cmd_query(args: argparse.Namespace) -> int:
    from qdata.api import DataQuery, ResultStatus, open_client

    client = open_client(args.root, snapshot=args.snapshot)
    result = client.query(
        DataQuery(
            dataset=args.dataset,
            instruments=tuple(args.symbols or ()),
            start=args.start,
            end=args.end,
            columns=tuple(args.columns or ()),
            knowledge_time=args.knowledge_time,
            adjustment=args.adjust,
            limit=args.limit,
            all_revisions=args.all_revisions,
        )
    )
    if args.json:
        _print(
            {
                "status": result.status.value,
                "snapshot_id": result.snapshot_id,
                "rows": len(result.data),
                "coverage": result.coverage.__dict__,
                "warnings": [w.__dict__ for w in result.warnings],
                "data": json.loads(result.data.to_json(orient="records", date_format="iso")),
            },
            True,
        )
    else:
        print(f"status={result.status.value} snapshot={result.snapshot_id} rows={len(result.data)}")
        if result.coverage.missing_partitions:
            print(f"missing partitions: {list(result.coverage.missing_partitions)[:10]}")
        for warning in result.warnings:
            print(f"warning[{warning.code}]: {warning.message}")
        print(result.data.to_string(index=False) if not result.data.empty else "(no rows)")
    return EXIT_OK if result.status in (ResultStatus.COMPLETE, ResultStatus.EMPTY) else EXIT_PARTIAL


def cmd_snapshots(args: argparse.Namespace) -> int:
    from qdata.catalog import Catalog

    catalog = Catalog(args.root, read_only=True)
    _print(catalog.list_snapshots(limit=args.limit), args.json)
    return EXIT_OK


def cmd_status(args: argparse.Namespace) -> int:
    from qdata.catalog import Catalog

    catalog = Catalog(args.root, read_only=True)
    current = catalog.current_snapshot()
    if not catalog.path.exists() and current is None:
        print(f"no catalog or snapshots under {args.root}", file=sys.stderr)
        return EXIT_USAGE
    datasets = [args.dataset] if args.dataset else catalog.snapshot_datasets(current or "")
    payload = [catalog.dataset_status(name) for name in datasets]
    _print(payload if args.json else [_status_line(p) for p in payload], args.json)
    return EXIT_OK


def _status_line(payload: dict[str, Any]) -> str:
    return (
        f"{payload['dataset']}: partitions={payload['partitions']} "
        f"latest={payload['latest_partition']} conflicts={payload['conflicts']}"
    )


def cmd_ingest(args: argparse.Namespace) -> int:
    from qdata.ingestion import IngestionService, IngestionStatus
    from qdata.providers import (
        ProviderRegistry,
        default_bindings,
        register_free_providers,
        register_tushare_etf_provider,
        register_tushare_provider,
    )
    from qdata.providers._free_utils import is_valid_secucode, normalize_cn_symbol

    registry = ProviderRegistry()
    if args.source == "snapshot":
        from pathlib import Path

        from qdata.ingestion.replay import SnapshotProvider

        if not args.from_root or any((args.start, args.end, args.symbols, args.granularity)):
            raise ValueError("Snapshot ingestion needs --from-root and copies complete partitions only")
        source = Path(args.from_root).expanduser().resolve()
        if source == args.root.resolve():
            raise ValueError("Use a different destination for snapshot ingestion")
        snapshot = SnapshotProvider(source, args.datasets)
        service = IngestionService(args.root, providers=registry)
        service.register_contracts()
        plan = snapshot.plan(service)
    else:
        if args.from_root:
            raise ValueError("--from-root requires --source snapshot")
        if args.source in ("tushare", "all"):
            register_tushare_etf_provider(registry)
            register_tushare_provider(registry)
        if args.source in ("free", "all"):
            register_free_providers(registry)
        bindings = [b for b in default_bindings() if b.source_id in registry.available()]
        unsupported = set(args.datasets) - {b.dataset for b in bindings if b.role != "verification"}
        if unsupported:
            raise ValueError(
                f"No publishing provider in {args.source} for {sorted(unsupported)}. "
                "Use FullA refresh or --source snapshot --from-root PATH for existing data."
            )
        needed = {"fund_nav", "etf_nav_premium", "etf_share_flow"}
        if args.source == "free":
            needed.update({"stock_daily", "stock_valuation", "etf_hist", "index_daily",
                           "financial_income", "financial_balance", "financial_cashflow"})
        if not args.symbols and needed.intersection(args.datasets):
            raise ValueError("Specify --symbols for " + ", ".join(sorted(needed.intersection(args.datasets))))
        symbols = tuple(dict.fromkeys(normalize_cn_symbol(sym)[1] for sym in (args.symbols or ())))
        if symbols:
            if len(args.datasets) != 1 or args.datasets[0] in {
                "stock_info", "trading_calendar", "currency_exchange_rate", "bond_yield", "north_money",
                "option_stats", "etf_option_iv_surface",
            }:
                raise ValueError("--symbols requires a single instrument-scoped dataset")
            if not all(is_valid_secucode(sym) for sym in symbols):
                raise ValueError("Invalid --symbols")
        service = IngestionService(args.root, providers=registry)
        service.register_contracts()
        service.register_bindings(bindings)
        plan = service.plan(
            args.datasets,
            start=args.start,
            end=args.end,
            mode=args.mode,
            partition_granularity=args.granularity,
            instruments=symbols,
        )
    receipt = service.run(plan, publish=not args.no_publish, dry_run=args.dry_run)
    _print(receipt.summary(), args.json or not args.dry_run)
    if receipt.status is IngestionStatus.SUCCEEDED or receipt.status is IngestionStatus.PLANNED:
        return EXIT_OK
    return EXIT_PARTIAL if receipt.status is IngestionStatus.PARTIAL else EXIT_FAILED


def cmd_migrate(args: argparse.Namespace) -> int:
    from qdata.migration import migrate_legacy

    report = migrate_legacy(
        args.source,
        args.root,
        publish=not args.no_publish,
        dry_run=args.dry_run,
        granularity=args.granularity,
        incremental=args.incremental,
    )
    _print(report.summary(), True)
    return EXIT_OK if not report.quarantine else EXIT_PARTIAL


def cmd_export_legacy(args: argparse.Namespace) -> int:
    from qdata.migration import export_legacy_view

    report = export_legacy_view(
        args.root,
        args.out,
        datasets=args.datasets or None,
        snapshot_id=args.snapshot,
        incremental=not args.full,
    )
    _print(report.summary(), True)
    return EXIT_OK if report.snapshot_id else EXIT_USAGE


def cmd_catalog_rebuild(args: argparse.Namespace) -> int:
    from qdata.catalog import Catalog

    catalog = Catalog(args.root)
    summary = catalog.rebuild_from_snapshots()
    _print(summary, args.json or True)
    return EXIT_OK


def cmd_verify(args: argparse.Namespace) -> int:
    from qdata.migration import compare_legacy

    report = compare_legacy(
        legacy_root=args.legacy,
        qdata_root=args.root,
        datasets=args.datasets or None,
        snapshot_id=args.snapshot,
        tolerance=args.tolerance,
    )
    _print(report.summary(), True)
    return EXIT_OK if report.matched else EXIT_PARTIAL


def cmd_gc(args: argparse.Namespace) -> int:
    from qdata.catalog import Catalog
    from qdata.ingestion import RawArtifactStore
    from qdata.storage import CanonicalStore

    catalog = Catalog(args.root)
    removed = RawArtifactStore(args.root).gc(catalog=catalog, retention_days=args.retention_days)
    staged = CanonicalStore(args.root).gc_staging()
    _print({"removed_raw": len(removed), "removed_staging": len(staged)}, args.json)
    return EXIT_OK


def cmd_export_etf_bundle(args: argparse.Namespace) -> int:
    from qdata.export.etf_bundle import (
        build_historical_pit_bundle,
        export_etf_pit_bundle,
        sync_macro_datasets_to_bundle,
        sync_orthogonal_datasets_to_bundle,
        update_etf_pit_bundle,
        verify_etf_bundle_manifest,
    )

    action = args.bundle_action
    if action == "build":
        symbols = [s.strip() for s in args.symbols.split(",") if s.strip()] if args.symbols else None
        out = export_etf_pit_bundle(
            args.output,
            symbols=symbols,
            start=args.start,
            end=args.end,
            catalog_config=args.catalog_config,
            price_basis=args.price_basis,
            skip_nav=args.skip_nav,
        )
        print(
            json.dumps(
                {"ok": True, "action": "build", "output": str(out)},
                ensure_ascii=False,
                allow_nan=False,
            )
        )
        return EXIT_OK
    if action == "update":
        out = update_etf_pit_bundle(
            args.previous,
            args.output_root,
            args.target_date,
            pointer=args.pointer,
            price_basis=args.price_basis,
            skip_nav=args.skip_nav,
        )
        print(
            json.dumps(
                {"ok": True, "action": "update", "output": str(out)},
                ensure_ascii=False,
                allow_nan=False,
            )
        )
        return EXIT_OK
    if action == "sync-macro":
        written = sync_macro_datasets_to_bundle(
            args.output_dir,
            start_date=args.start_date,
            fx_only=args.fx_only,
            skip_fx=args.skip_fx,
            fx_source=args.fx_source,
            expand_daily=not args.no_expand_daily,
            proxy_code=args.proxy_code,
            refresh_manifest=args.refresh_manifest,
            refresh_manifest_only=args.refresh_manifest_only,
        )
        print(
            json.dumps(
                {"ok": True, "action": "sync-macro", "written": written},
                ensure_ascii=False,
                allow_nan=False,
            )
        )
        return EXIT_OK
    if action == "sync-orthogonal":
        codes = [s.strip() for s in args.codes.split(",") if s.strip()] if args.codes else None
        written = sync_orthogonal_datasets_to_bundle(
            args.output_dir,
            codes=codes,
            start_date=args.start_date,
            end_date=args.end_date,
            token=args.token,
            skip_options=args.skip_options,
            max_option_days=args.max_option_days,
            refresh_manifest=args.refresh_manifest,
        )
        print(
            json.dumps(
                {"ok": True, "action": "sync-orthogonal", "written": written},
                ensure_ascii=False,
                allow_nan=False,
            )
        )
        return EXIT_OK
    if action == "build-historical-pit":
        out = build_historical_pit_bundle(args.source, args.output)
        print(
            json.dumps(
                {"ok": True, "action": "build-historical-pit", "output": str(out)},
                ensure_ascii=False,
                allow_nan=False,
            )
        )
        return EXIT_OK
    if action == "verify":
        receipt = verify_etf_bundle_manifest(args.root_dir)
        print(json.dumps(receipt, ensure_ascii=False, allow_nan=False))
        return EXIT_OK if receipt.get("ok") else EXIT_FAILED
    return EXIT_USAGE


# ----------------------------------------------------------------------- parser


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="qdata", description="Quant data platform")
    default_root = (
        os.environ.get("QDATA_ROOT", "").strip()
        or os.environ.get("QDATA_MARKET_DATA_DIR", "").strip()
        or "./data"
    )
    parser.add_argument(
        "--root",
        default=default_root,
        help="platform root directory (or QDATA_ROOT / QDATA_MARKET_DATA_DIR)",
    )
    parser.add_argument("--json", action="store_true", help="machine readable output")
    sub = parser.add_subparsers(dest="command", required=True)

    p = sub.add_parser("datasets", help="list dataset contracts")
    p.add_argument("--pattern", help="substring filter")
    p.set_defaults(func=cmd_datasets)

    p = sub.add_parser("describe", help="show one dataset contract")
    p.add_argument("dataset")
    p.set_defaults(func=cmd_describe)

    p = sub.add_parser("query", help="read published data")
    p.add_argument("dataset")
    p.add_argument("--symbols", nargs="*")
    p.add_argument("--start")
    p.add_argument("--end")
    p.add_argument("--columns", nargs="*")
    p.add_argument("--snapshot", default="latest")
    p.add_argument("--knowledge-time", dest="knowledge_time")
    p.add_argument("--adjust", choices=("none", "qfq", "hfq"), default="none")
    p.add_argument("--limit", type=int)
    p.add_argument("--all-revisions", action="store_true", dest="all_revisions")
    p.set_defaults(func=cmd_query)

    p = sub.add_parser("snapshots", help="list committed snapshots")
    p.add_argument("--limit", type=int, default=20)
    p.set_defaults(func=cmd_snapshots)

    p = sub.add_parser("status", help="per-dataset state panel")
    p.add_argument("dataset", nargs="?")
    p.set_defaults(func=cmd_status)

    p = sub.add_parser("ingest", help="fetch, validate and publish")
    p.add_argument("datasets", nargs="+")
    p.add_argument("--start")
    p.add_argument("--end")
    p.add_argument("--mode", choices=("incremental", "full"), default="incremental")
    p.add_argument("--source", choices=("tushare", "free", "all", "snapshot"), default="tushare")
    p.add_argument("--from-root", help="read complete partitions from this qdata root's CURRENT")
    p.add_argument("--symbols", nargs="+", help="instrument scope for one table, e.g. 510300.SH")
    p.add_argument("--granularity", choices=("day", "month", "year"), default=None)
    p.add_argument("--dry-run", action="store_true")
    p.add_argument("--no-publish", action="store_true", help="commit without moving the current pointer")
    p.set_defaults(func=cmd_ingest)

    p = sub.add_parser("migrate", help="import a legacy parquet tree")
    p.add_argument("source")
    p.add_argument("--granularity", choices=("day", "month", "year"), default="day")
    p.add_argument("--incremental", action="store_true")
    p.add_argument("--dry-run", action="store_true")
    p.add_argument("--no-publish", action="store_true")
    p.set_defaults(func=cmd_migrate)

    p = sub.add_parser("export-legacy", help="project snapshot into coarse market_data/ view")
    p.add_argument("--out", required=True, help="destination market_data directory")
    p.add_argument("--datasets", nargs="*")
    p.add_argument("--snapshot", default="latest")
    p.add_argument("--full", action="store_true", help="rewrite all shards instead of incremental")
    p.set_defaults(func=cmd_export_legacy)

    p = sub.add_parser("catalog-rebuild", help="rebuild local qdata.duckdb from snapshots/")
    p.set_defaults(func=cmd_catalog_rebuild)

    p = sub.add_parser("verify", help="compare legacy store against a qdata snapshot")
    p.add_argument("--legacy", required=True, help="legacy market_data root")
    p.add_argument("--datasets", nargs="*")
    p.add_argument("--snapshot", default="latest")
    p.add_argument("--tolerance", type=float, default=1e-9)
    p.set_defaults(func=cmd_verify)

    p = sub.add_parser("gc", help="drop unreferenced raw artifacts and stale staging")
    p.add_argument("--retention-days", type=int, default=90)
    p.set_defaults(func=cmd_gc)

    p_eb = sub.add_parser("export-etf-bundle", help="export/update/verify standardized ETF PIT bundles")
    eb_sub = p_eb.add_subparsers(dest="bundle_action", required=True)

    pb = eb_sub.add_parser("build", help="export full ETF PIT bundle")
    pb.add_argument("--output", required=True)
    pb.add_argument("--symbols", default="")
    pb.add_argument("--catalog-config", default=None)
    pb.add_argument("--start", default="2015-01-01")
    pb.add_argument("--end", default=None)
    pb.add_argument("--price-basis", default="raw_with_adj_factor")
    pb.add_argument("--skip-nav", action="store_true")
    pb.set_defaults(func=cmd_export_etf_bundle)

    pu = eb_sub.add_parser("update", help="incrementally update ETF PIT bundle")
    pu.add_argument("--previous", required=True)
    pu.add_argument("--output-root", required=True)
    pu.add_argument("--target-date", required=True)
    pu.add_argument("--pointer", default=None)
    pu.add_argument("--price-basis", default="raw_with_adj_factor")
    pu.add_argument("--skip-nav", action="store_true")
    pu.set_defaults(func=cmd_export_etf_bundle)

    pm = eb_sub.add_parser("sync-macro", help="sync macro/valuation/FX tables into a bundle")
    pm.add_argument("--output-dir", required=True)
    pm.add_argument("--start-date", default="2015-01-01")
    pm.add_argument("--fx-only", action="store_true")
    pm.add_argument("--skip-fx", action="store_true")
    pm.add_argument("--fx-source", default="auto", choices=("auto", "akshare", "safe", "fred"))
    pm.add_argument("--no-expand-daily", action="store_true")
    pm.add_argument("--proxy-code", default="510300.SH")
    pm.add_argument("--refresh-manifest", action="store_true")
    pm.add_argument("--refresh-manifest-only", action="store_true")
    pm.set_defaults(func=cmd_export_etf_bundle)

    po = eb_sub.add_parser("sync-orthogonal", help="sync Tushare orthogonal ETF tables into a bundle")
    po.add_argument("--output-dir", required=True)
    po.add_argument("--codes", default="")
    po.add_argument("--start-date", default="2018-01-01")
    po.add_argument("--end-date", default=None)
    po.add_argument("--token", default=None)
    po.add_argument("--skip-options", action="store_true")
    po.add_argument("--max-option-days", type=int, default=0)
    po.add_argument("--refresh-manifest", action="store_true")
    po.set_defaults(func=cmd_export_etf_bundle)

    ph = eb_sub.add_parser("build-historical-pit", help="reconstruct historical publication-time PIT bundle")
    ph.add_argument("--source", required=True)
    ph.add_argument("--output", required=True)
    ph.set_defaults(func=cmd_export_etf_bundle)

    pv = eb_sub.add_parser("verify", help="verify bundle_manifest.yaml integrity")
    pv.add_argument("--root", dest="root_dir", required=True)
    pv.set_defaults(func=cmd_export_etf_bundle)

    return parser


def main(argv: Sequence[str] | None = None) -> int:
    from qdata.storage._io import normalize_root_path

    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        args.root = normalize_root_path(args.root)
        return int(args.func(args))
    except KeyboardInterrupt:
        return EXIT_FAILED
    except PermissionError as exc:
        print(f"PermissionError: {exc}", file=sys.stderr)
        return EXIT_FAILED
    except (FileNotFoundError, KeyError, NotADirectoryError, ValueError) as exc:
        print(f"{type(exc).__name__}: {exc}", file=sys.stderr)
        return EXIT_USAGE


__all__ = ["EXIT_FAILED", "EXIT_OK", "EXIT_PARTIAL", "EXIT_USAGE", "build_parser", "main"]
