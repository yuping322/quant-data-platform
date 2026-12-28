#!/usr/bin/env python3
"""One-command backfill script for upstream-referenced missing lake tables.

Reuses ``MacroFreeProvider`` (bond_yield, currency_exchange_rate, index_valuation)
and ``AkShareOptionStatsProvider`` (option_stats), plus native v2 Tushare ``IngestionService`` /
``TushareProvider`` for historical equity/option/event tables absent from Shared_Quant_Market_Data_FullA.
"""

from __future__ import annotations

import argparse
import json
import os
import time
from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import pandas as pd

from qdata.providers.akshare_option_stats import AkShareOptionStatsProvider
from qdata.providers.akshare_staging import atomic_write_parquet
from qdata.providers.macro import MacroFreeProvider
from qdata.providers.spi import ProviderRequest

SH_TZ = ZoneInfo("Asia/Shanghai")


@dataclass(frozen=True)
class BackfillSpec:
    table: str
    storage_relpath: str  # relative to <root>/market_data/
    tier: str  # "p0" | "p1" | "p2"
    source: str  # "akshare" | "tushare"
    consumers: tuple[str, ...]
    description: str


BACKFILL_SPECS: tuple[BackfillSpec, ...] = (
    # --- P0: Free providers (MacroFreeProvider + AkShareOptionStatsProvider) ---
    BackfillSpec(
        "bond_yield",
        "macro/bond_yield.parquet",
        "p0",
        "akshare",
        ("factor-compute", "etf-strategy-admission"),
        "CN/US treasury yield curve (MacroFreeProvider / ak.bond_zh_us_rate)",
    ),
    BackfillSpec(
        "currency_exchange_rate",
        "macro/currency_exchange_rate.parquet",
        "p0",
        "akshare",
        ("factor-compute", "etf-strategy-admission"),
        "SAFE CNY midpoint FX rates (MacroFreeProvider / ak.currency_boc_safe)",
    ),
    BackfillSpec(
        "index_valuation",
        "daily/index_valuation/index_valuation.parquet",
        "p0",
        "akshare",
        ("etf-strategy-admission",),
        "Broad index PE valuation (MacroFreeProvider / ak.stock_index_pe_lg)",
    ),
    BackfillSpec(
        "option_stats",
        "daily/option_stats/option_stats.parquet",
        "p0",
        "akshare",
        ("short-alpha-admission",),
        "SSE ETF option daily volume & PCR stats (ak.option_daily_stats_sse)",
    ),
    # --- P0: Tushare Pro core historical tables ---
    BackfillSpec(
        "industry",
        "meta/industry.parquet",
        "p0",
        "tushare",
        (
            "factor-compute",
            "factor-evaluation",
            "qsearch",
            "strategy-builder",
            "strategy-evaluation",
            "short-alpha-admission",
        ),
        "Shenwan industry classification & historical members",
    ),
    BackfillSpec(
        "dragon_tiger_detail",
        "daily/dragon_tiger_detail",
        "p0",
        "tushare",
        ("factor-compute", "short-alpha-admission"),
        "Dragon-tiger brokerage & institutional seat detail",
    ),
    BackfillSpec(
        "north_holdings",
        "daily/north_holdings",
        "p0",
        "tushare",
        ("factor-compute", "qsearch"),
        "Stock-level Northbound Connect holdings",
    ),
    BackfillSpec(
        "st_history",
        "meta/st_history.parquet",
        "p0",
        "tushare",
        ("qsearch", "short-alpha-admission"),
        "Historical ST / delist warning periods",
    ),
    BackfillSpec(
        "ah_premium",
        "daily/ah_premium",
        "p0",
        "tushare",
        ("factor-compute", "short-alpha-admission"),
        "AH dual-listed share premium series",
    ),
    BackfillSpec(
        "equity_pledge",
        "event/equity_pledge",
        "p0",
        "tushare",
        ("factor-compute",),
        "Equity pledge ratio & margin-call risk gate",
    ),
    BackfillSpec(
        "shareholder_changes",
        "event/shareholder_changes",
        "p0",
        "tushare",
        ("factor-compute",),
        "Major shareholder / insider buy-sell changes",
    ),
    BackfillSpec(
        "audit_opinion",
        "event/audit_opinion",
        "p0",
        "tushare",
        ("factor-compute",),
        "Annual report audit opinions (non-standard gate)",
    ),
    BackfillSpec(
        "goodwill",
        "quarterly/goodwill",
        "p0",
        "tushare",
        ("factor-compute", "qsearch"),
        "Quarterly goodwill balance & impairment exposure",
    ),
    BackfillSpec(
        "option_list",
        "meta/option_list.parquet",
        "p0",
        "tushare",
        ("short-alpha-admission",),
        "ETF option contract master metadata (opt_basic)",
    ),
    BackfillSpec(
        "option_daily",
        "daily/option_daily",
        "p0",
        "tushare",
        ("short-alpha-admission",),
        "ETF option daily OHLCV & OI (opt_daily)",
    ),
    # --- P1: High-reuse Tushare tables ---
    BackfillSpec(
        "top_shareholders",
        "quarterly/top_shareholders",
        "p1",
        "tushare",
        ("short-alpha-admission", "factor-compute"),
        "Top-10 shareholders concentration",
    ),
    BackfillSpec(
        "top10_float_shareholders",
        "quarterly/top10_float_shareholders",
        "p1",
        "tushare",
        ("factor-compute",),
        "Top-10 float shareholders concentration",
    ),
    BackfillSpec(
        "institutional_research",
        "event/institutional_research",
        "p1",
        "tushare",
        ("factor-compute",),
        "Institutional investor research visits",
    ),
    BackfillSpec(
        "concept_member",
        "meta/concept_member.parquet",
        "p1",
        "tushare",
        ("factor-compute", "qsearch"),
        "Concept board constituent mapping",
    ),
    BackfillSpec(
        "analyst_forecast",
        "quarterly/analyst_forecast",
        "p1",
        "tushare",
        ("factor-compute",),
        "Analyst consensus EPS/revenue forecasts",
    ),
    BackfillSpec(
        "etf_nav_premium",
        "meta/etf_nav_premium.parquet",
        "p1",
        "tushare",
        ("etf-strategy-admission",),
        "ETF unit NAV and close premium/discount (v5.5 schema)",
    ),
    BackfillSpec(
        "chip_distribution",
        "daily/chip_distribution",
        "p1",
        "tushare",
        ("factor-compute", "qsearch"),
        "Tushare CYQ chip distribution & winner rate",
    ),
    BackfillSpec(
        "broker_recommend",
        "daily/broker_recommend",
        "p1",
        "tushare",
        ("factor-compute",),
        "Monthly broker top-pick stock recommendations",
    ),
    # --- P2: Cross-asset & auxiliary ---
    BackfillSpec(
        "commodity_futures_daily",
        "daily/commodity_futures_daily",
        "p2",
        "tushare",
        ("factor-compute",),
        "Domestic commodity futures daily bars",
    ),
    BackfillSpec(
        "gold_price",
        "macro/gold_price.parquet",
        "p2",
        "tushare",
        ("factor-compute",),
        "SGE gold daily spot price",
    ),
    BackfillSpec(
        "stock_suspend",
        "daily/stock_suspend",
        "p2",
        "tushare",
        ("qsearch", "short-alpha-admission"),
        "Daily stock suspension/resumption records",
    ),
)


def select_specs(
    *,
    tier: str,
    source: str,
    tables: list[str] | None = None,
) -> list[BackfillSpec]:
    if tables:
        wanted = set(tables)
        return [s for s in BACKFILL_SPECS if s.table in wanted]
    tier_order = {
        "p0": {"p0"},
        "p1": {"p0", "p1"},
        "p2": {"p0", "p1", "p2"},
        "all": {"p0", "p1", "p2"},
    }
    allowed_tiers = tier_order[tier]
    return [
        s
        for s in BACKFILL_SPECS
        if s.tier in allowed_tiers and (source == "all" or s.source == source)
    ]


def _parse_iso_date(val: str) -> date:
    return datetime.strptime(val, "%Y-%m-%d").date()


def backfill_akshare_table(
    spec: BackfillSpec,
    market_data_dir: Path,
    *,
    start_date: str,
    end_date: str,
    macro_provider: Any | None = None,
    option_provider: Any | None = None,
) -> dict[str, Any]:
    t0 = time.monotonic()
    prov = (
        (option_provider or AkShareOptionStatsProvider())
        if spec.table == "option_stats"
        else (macro_provider or MacroFreeProvider())
    )
    req = ProviderRequest(
        dataset=spec.table,
        start=_parse_iso_date(start_date),
        end=_parse_iso_date(end_date),
    )
    resp = prov.fetch(req)
    if resp.error:
        return {
            "table": spec.table,
            "source": spec.source,
            "status": "failed",
            "rows": 0,
            "error": resp.error,
            "elapsed_s": round(time.monotonic() - t0, 2),
        }
    df = resp.data if isinstance(resp.data, pd.DataFrame) else pd.DataFrame()
    if df.empty:
        return {
            "table": spec.table,
            "source": spec.source,
            "status": "empty",
            "rows": 0,
            "elapsed_s": round(time.monotonic() - t0, 2),
        }
    target = market_data_dir / spec.storage_relpath
    if target.exists():
        existing = pd.read_parquet(target)
        df = pd.concat([existing, df], ignore_index=True)
        if "date" in df.columns:
            df["date"] = df["date"].astype(str).str.slice(0, 10)
        dedup_cols = [
            c
            for c in ("date", "index_code", "underlying_code", "etf_code", "pair", "currency")
            if c in df.columns
        ]
        if dedup_cols:
            df = df.drop_duplicates(subset=dedup_cols, keep="last")
        if "date" in df.columns:
            df = df.sort_values("date").reset_index(drop=True)
    atomic_write_parquet(df, target)
    return {
        "table": spec.table,
        "source": spec.source,
        "status": "ok",
        "rows": len(df),
        "file": str(target.relative_to(market_data_dir)),
        "elapsed_s": round(time.monotonic() - t0, 2),
    }


def backfill_tushare_table(
    spec: BackfillSpec,
    market_data_dir: Path,
    *,
    start_date: str,
    end_date: str,
    etf_provider: Any | None = None,
) -> dict[str, Any]:
    t0 = time.monotonic()
    token = (
        os.environ.get("QDATA_TUSHARE_TOKEN")
        or os.environ.get("TUSHARE_TOKEN")
        or os.environ.get("ANALYSIS_TUSHARE_TOKEN")
        or ""
    ).strip()
    if not token and etf_provider is None:
        return {
            "table": spec.table,
            "source": spec.source,
            "status": "skipped_no_token",
            "rows": 0,
            "error": "Missing TUSHARE_TOKEN / QDATA_TUSHARE_TOKEN",
            "elapsed_s": round(time.monotonic() - t0, 2),
        }

    if spec.table == "etf_nav_premium":
        from qdata.providers.tushare_etf import TushareETFProvider

        prov = etf_provider or TushareETFProvider(token=token)
        req = ProviderRequest(
            dataset="etf_nav_premium",
            start=_parse_iso_date(start_date),
            end=_parse_iso_date(end_date),
        )
        resp = prov.fetch(req)
        if resp.error:
            return {
                "table": spec.table,
                "source": spec.source,
                "status": "failed",
                "rows": 0,
                "error": resp.error,
                "elapsed_s": round(time.monotonic() - t0, 2),
            }
        df = resp.data if isinstance(resp.data, pd.DataFrame) else pd.DataFrame()
        if df.empty:
            return {
                "table": spec.table,
                "source": spec.source,
                "status": "empty",
                "rows": 0,
                "elapsed_s": round(time.monotonic() - t0, 2),
            }
        target = market_data_dir / spec.storage_relpath
        if target.exists():
            existing = pd.read_parquet(target)
            df = pd.concat([existing, df], ignore_index=True)
            if "date" in df.columns:
                df["date"] = df["date"].astype(str).str.slice(0, 10)
            dedup_cols = [c for c in ("etf_code", "date") if c in df.columns]
            if dedup_cols:
                df = df.drop_duplicates(subset=dedup_cols, keep="last")
            if "date" in df.columns:
                df = df.sort_values("date").reset_index(drop=True)
        atomic_write_parquet(df, target)
        return {
            "table": spec.table,
            "source": spec.source,
            "status": "ok",
            "rows": len(df),
            "file": str(target.relative_to(market_data_dir)),
            "elapsed_s": round(time.monotonic() - t0, 2),
        }

    os.environ["QDATA_TUSHARE_TOKEN"] = token
    root = market_data_dir.parent

    from qdata.ingestion import IngestionService, IngestionStatus
    from qdata.migration import export_legacy_view
    from qdata.providers import ProviderRegistry, default_bindings, register_tushare_provider

    registry = ProviderRegistry()
    register_tushare_provider(registry, token=token)
    service = IngestionService(root, providers=registry)
    service.register_contracts()
    service.register_bindings(default_bindings())
    plan = service.plan(
        [spec.table],
        start=start_date,
        end=end_date,
        mode="incremental",
        partition_granularity="year",
    )
    receipt = service.run(plan, publish=True)
    ok = receipt.status in (IngestionStatus.SUCCEEDED, IngestionStatus.PLANNED)
    if ok and receipt.snapshot_id:
        export_legacy_view(root, market_data_dir, datasets=[spec.table], snapshot_id=receipt.snapshot_id)
    return {
        "table": spec.table,
        "source": spec.source,
        "status": "ok" if ok else "failed",
        "elapsed_s": round(time.monotonic() - t0, 2),
    }


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Backfill upstream-referenced missing qdata lake tables"
    )
    parser.add_argument("--tier", default="p0", choices=["p0", "p1", "p2", "all"])
    parser.add_argument("--source", default="all", choices=["akshare", "tushare", "all"])
    parser.add_argument("--tables", nargs="+", default=None)
    parser.add_argument("--root", type=Path, default=Path("./Shared_Quant_Market_Data_FullA"))
    parser.add_argument("--start", default="2015-01-01")
    parser.add_argument("--end", default=datetime.now(SH_TZ).strftime("%Y-%m-%d"))
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--list-tables", action="store_true")
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.list_tables:
        for s in BACKFILL_SPECS:
            print(
                f"{s.table:26s} tier={s.tier} source={s.source:7s} "
                f"consumers={','.join(s.consumers)} | {s.description}"
            )
        return 0

    selected = select_specs(tier=args.tier, source=args.source, tables=args.tables)
    if args.dry_run:
        print(
            f"[DRY-RUN] tier={args.tier} source={args.source} "
            f"range={args.start}..{args.end} tables={[s.table for s in selected]}"
        )
        return 0

    market_data_dir = args.root / "market_data"
    market_data_dir.mkdir(parents=True, exist_ok=True)

    results: list[dict[str, Any]] = []
    macro_provider = MacroFreeProvider()
    option_provider = AkShareOptionStatsProvider()
    for spec in selected:
        if spec.source == "akshare":
            res = backfill_akshare_table(
                spec,
                market_data_dir,
                start_date=args.start,
                end_date=args.end,
                macro_provider=macro_provider,
                option_provider=option_provider,
            )
        else:
            res = backfill_tushare_table(
                spec,
                market_data_dir,
                start_date=args.start,
                end_date=args.end,
            )
        results.append(res)
        print(
            f"[{res['status'].upper():16s}] {spec.table:26s} "
            f"source={spec.source:7s} rows={res.get('rows', 0):6d} "
            f"elapsed={res.get('elapsed_s', 0):4.1f}s"
        )

    from qdata.storage._io import write_text_atomic

    report_path = args.root / "staging" / "_logs" / f"backfill_{args.end}.json"
    report_path.parent.mkdir(parents=True, exist_ok=True)
    write_text_atomic(report_path, json.dumps(results, ensure_ascii=False, indent=2, allow_nan=False) + "\n")

    failed = [r for r in results if r["status"] == "failed"]
    return 1 if results and len(failed) == len(results) else 0


if __name__ == "__main__":
    raise SystemExit(main())
