"""数据覆盖率检查 — 可重复跑，对比各表字段覆盖率与阈值。

用法:
    python -m qdata.data_quality.coverage
    python -m qdata.data_quality.coverage --table financial_balance
    python -m qdata.data_quality.coverage --min-coverage 95 --table financial_cashflow
"""

from __future__ import annotations

import argparse
from pathlib import Path

import pandas as pd

from qdata.data_quality._layout import get_market_data_dir, list_table_parquet_files

TABLES: dict[str, tuple[str, list[str], float]] = {
    "financial_balance": (
        "quarterly/financial_balance",
        [
            "total_assets",
            "total_liabilities",
            "total_equity",
            "current_assets",
            "current_liabilities",
            "equity_parent",
            "cash_equivalents",
            "inventory",
            "accounts_receivable",
            "fixed_assets",
        ],
        95.0,
    ),
    "financial_income": (
        "quarterly/financial_income",
        [
            "total_revenue",
            "operating_revenue",
            "net_profit",
            "net_profit_parent",
            "total_profit",
            "operating_profit",
            "eps",
        ],
        95.0,
    ),
    "financial_cashflow": (
        "quarterly/financial_cashflow",
        [
            "operating_cf",
            "investing_cf",
            "financing_cf",
            "goods_service_cash",
            "net_increase_cash",
            "employee_cash",
            "tax_cash",
        ],
        90.0,
    ),
}

TABLES_EXTRA: dict[str, tuple[str, list[str], float]] = {
    "stock_daily": (
        "daily/stock_daily",
        ["open", "high", "low", "close", "volume", "amount"],
        98.0,
    ),
    "stock_valuation": (
        "daily/stock_valuation",
        ["pe_ttm", "pb_ratio", "market_cap", "circulating_market_cap"],
        95.0,
    ),
}

ALL_TABLES = {**TABLES, **TABLES_EXTRA}


def _resolve_table_files(path: str, base_dir: Path | None = None) -> list[Path]:
    root = get_market_data_dir(base_dir)
    candidate = root / path
    if candidate.exists():
        return list_table_parquet_files(candidate)
    legacy = root / "quarterly" / path
    if legacy.exists():
        return list_table_parquet_files(legacy)
    legacy_dir = (root / "quarterly" / Path(path).parent) if path.endswith(".parquet") else None
    if legacy_dir is not None and legacy_dir.exists():
        return list_table_parquet_files(legacy_dir)
    return []


def check_table(
    table_name: str,
    path: str,
    key_cols: list[str],
    min_coverage: float,
    *,
    base_dir: Path | None = None,
) -> dict:
    files = _resolve_table_files(path, base_dir=base_dir)
    if not files:
        return {
            "table": table_name,
            "status": "NOT_FOUND",
            "rows": 0,
            "symbols": 0,
            "cols": {},
            "min_coverage": min_coverage,
        }

    total = 0
    symbols: set[str] = set()
    nonnull_counts: dict[str, int] = {col: 0 for col in key_cols}
    seen_cols: set[str] = set()
    try:
        for fp in files:
            df = pd.read_parquet(fp)
            total += len(df)
            seen_cols.update(df.columns)
            for id_col in ("symbol", "etf_code", "index_code", "industry_code", "concept_code", "bond_code", "fund_code"):
                if id_col in df.columns:
                    symbols.update(df[id_col].dropna().astype(str).unique())
                    break
            for col in key_cols:
                if col in df.columns:
                    nonnull_counts[col] += int(df[col].notna().sum())
    except Exception as e:
        return {
            "table": table_name,
            "status": f"ERROR: {e}",
            "rows": 0,
            "symbols": 0,
            "cols": {},
            "min_coverage": min_coverage,
        }

    results = {}
    all_pass = total > 0

    for col in key_cols:
        if col not in seen_cols:
            results[col] = {
                "coverage": 0.0,
                "nonnull": 0,
                "total": total,
                "status": "MISSING",
            }
            all_pass = False
            continue
        nn = nonnull_counts[col]
        cov = 100.0 * nn / total if total > 0 else 0.0
        status = (
            "PASS"
            if cov >= min_coverage and total > 0
            else ("WARN" if cov >= min_coverage * 0.5 and total > 0 else "FAIL")
        )
        results[col] = {
            "coverage": round(cov, 1),
            "nonnull": nn,
            "total": total,
            "status": status,
        }
        if status != "PASS":
            all_pass = False

    overall = "PASS" if all_pass else "FAIL"
    return {
        "table": table_name,
        "status": overall,
        "rows": total,
        "symbols": len(symbols),
        "cols": results,
        "min_coverage": min_coverage,
    }


def report(result: dict, verbose: bool = True):
    print(f"\n{'=' * 60}")
    print(f"  {result['table']}  ({result['status']})")
    print(
        f"  Rows: {result['rows']}, Symbols: {result['symbols']}, Min coverage: {result['min_coverage']}%"
    )
    print(f"{'=' * 60}")
    for col, info in result["cols"].items():
        bar = "#" * int(info["coverage"] / 5) + "." * (20 - int(info["coverage"] / 5))
        print(
            f"  {col:30s} [{bar}] {info['coverage']:5.1f}%  ({info['nonnull']:>6d}/{info['total']:>6d})  {info['status']}"
        )
    print()


def main():
    parser = argparse.ArgumentParser(description="数据覆盖率检查")
    parser.add_argument(
        "--table", choices=list(ALL_TABLES.keys()) + ["all"], default="all"
    )
    parser.add_argument(
        "--min-coverage", type=float, default=None, help="覆盖阈值覆盖默认值"
    )
    parser.add_argument("--quiet", action="store_true", help="只输出汇总")
    args = parser.parse_args()

    tables = list(ALL_TABLES.keys()) if args.table == "all" else [args.table]
    all_pass = True

    for name in tables:
        path, key_cols, min_cov = ALL_TABLES[name]
        if args.min_coverage is not None:
            min_cov = args.min_coverage
        result = check_table(name, path, key_cols, min_cov)
        report(result, verbose=not args.quiet)
        if result["status"] != "PASS":
            all_pass = False

    print(f"\n{'=' * 60}")
    print(f"  OVERALL: {'ALL PASS' if all_pass else 'SOME FAILURES'}")
    print(f"{'=' * 60}")

    return 0 if all_pass else 1


if __name__ == "__main__":
    exit(main())
