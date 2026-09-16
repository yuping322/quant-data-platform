"""Operational CLI for the v1 kernel.

Read-only commands (``datasets``, ``describe``, ``query``, ``snapshots``,
``status``) never import a provider SDK and never create a directory, so they
stay usable for inspecting a broken environment.  Write commands all accept
``--dry-run`` and report a structured exit code.
"""
from __future__ import annotations

import argparse
import json
import sys
from collections.abc import Sequence
from pathlib import Path
from typing import Any

# Exit codes are part of the interface: a scheduler distinguishes "the data has
# a gap" from "the command itself blew up".
EXIT_OK = 0
EXIT_PARTIAL = 2
EXIT_FAILED = 3
EXIT_USAGE = 4


def _print(payload: Any, as_json: bool) -> None:
    if as_json:
        print(json.dumps(payload, default=str, ensure_ascii=False, indent=2))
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
        "time_semantics": contract.time_semantics.__dict__,
        "adjustment": contract.adjustment_policy.__dict__,
        "quality": contract.quality_policy.__dict__,
        "fields": [
            {
                "name": f.name, "dtype": f.dtype, "unit": f.unit, "currency": f.currency,
                "required": f.required, "description": f.description,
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
    return EXIT_OK if result.status is ResultStatus.COMPLETE else EXIT_PARTIAL


def cmd_snapshots(args: argparse.Namespace) -> int:
    from qdata.catalog import Catalog

    catalog = Catalog(args.root, read_only=True)
    _print(catalog.list_snapshots(limit=args.limit), args.json)
    return EXIT_OK


def cmd_status(args: argparse.Namespace) -> int:
    from qdata.catalog import Catalog

    catalog = Catalog(args.root, read_only=True)
    if not catalog.path.exists():
        print(f"no catalog under {args.root}", file=sys.stderr)
        return EXIT_USAGE
    datasets = [args.dataset] if args.dataset else catalog.snapshot_datasets(catalog.current_snapshot() or "")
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
    from qdata.providers import LegacyRouterProvider, ProviderRegistry, legacy_bindings

    registry = ProviderRegistry()
    bindings = legacy_bindings()
    for binding in bindings:
        if binding.provider_family == "legacy":
            # Bound lazily: the SDK is imported only if this source is actually used.
            registry.register_factory(
                binding.source_id, lambda b=binding: LegacyRouterProvider(b)
            )
    service = IngestionService(args.root, providers=registry)
    service.register_contracts()
    service.register_bindings(bindings)
    plan = service.plan(args.datasets, start=args.start, end=args.end, mode=args.mode)
    receipt = service.run(plan, publish=not args.no_publish, dry_run=args.dry_run)
    _print(receipt.summary(), args.json or not args.dry_run)
    if receipt.status is IngestionStatus.SUCCEEDED or receipt.status is IngestionStatus.PLANNED:
        return EXIT_OK
    return EXIT_PARTIAL if receipt.status is IngestionStatus.PARTIAL else EXIT_FAILED


def cmd_migrate(args: argparse.Namespace) -> int:
    from qdata.migration import migrate_legacy

    report = migrate_legacy(args.source, args.root, publish=not args.no_publish, dry_run=args.dry_run)
    _print(report.summary(), True)
    return EXIT_OK if not report.quarantine else EXIT_PARTIAL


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


def cmd_download(args: argparse.Namespace) -> int:
    """The migrated downloader, kept reachable during the transition."""
    from qdata.data_download.cli import main as downloader_main

    sys.argv = ["qdata-download", *args.passthrough]
    result = downloader_main()
    return 0 if result is None else int(result)


# ----------------------------------------------------------------------- parser


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="qdata", description="Quant data platform")
    parser.add_argument("--root", default="./data", help="platform root directory")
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
    p.add_argument("--dry-run", action="store_true")
    p.add_argument("--no-publish", action="store_true", help="commit without moving the current pointer")
    p.set_defaults(func=cmd_ingest)

    p = sub.add_parser("migrate", help="import a legacy parquet tree")
    p.add_argument("source")
    p.add_argument("--dry-run", action="store_true")
    p.add_argument("--no-publish", action="store_true")
    p.set_defaults(func=cmd_migrate)

    p = sub.add_parser("verify", help="compare legacy store against a qdata snapshot")
    p.add_argument("--legacy", required=True, help="legacy market_data root")
    p.add_argument("--datasets", nargs="*")
    p.add_argument("--snapshot", default="latest")
    p.add_argument("--tolerance", type=float, default=1e-9)
    p.set_defaults(func=cmd_verify)

    p = sub.add_parser("gc", help="drop unreferenced raw artifacts and stale staging")
    p.add_argument("--retention-days", type=int, default=90)
    p.set_defaults(func=cmd_gc)

    p = sub.add_parser("download", help="legacy downloader (migration only)")
    p.add_argument("passthrough", nargs=argparse.REMAINDER)
    p.set_defaults(func=cmd_download)

    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    args.root = Path(args.root)
    try:
        return int(args.func(args))
    except KeyboardInterrupt:
        return EXIT_FAILED
    except (FileNotFoundError, KeyError, ValueError) as exc:
        print(f"{type(exc).__name__}: {exc}", file=sys.stderr)
        return EXIT_USAGE


__all__ = ["EXIT_FAILED", "EXIT_OK", "EXIT_PARTIAL", "EXIT_USAGE", "build_parser", "main"]
