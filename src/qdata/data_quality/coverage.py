"""数据覆盖率检查 — 可重复跑，对比各表字段覆盖率与阈值。

用法:
    python -m qdata.data_quality.coverage
    python -m qdata.data_quality.coverage --table financial_balance
    python -m qdata.data_quality.coverage --min-coverage 95 --table financial_cashflow
"""

import argparse

import pandas as pd

from qdata.core.config import MARKET_DATA_DIR

DATA_DIR = MARKET_DATA_DIR / "quarterly"

# 表 → (parquet 路径, 关键列, 最低覆盖率阈值)
TABLES: dict[str, tuple[str, list, float]] = {
    "financial_balance": (
        "financial_balance/data.parquet",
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
        "financial_income/data.parquet",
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
        "financial_cashflow/data.parquet",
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

# Also check partition-based tables (non-financial)
TABLES_EXTRA: dict[str, tuple[str, list, float]] = {
    "stock_daily": (
        "stock_daily/data.parquet",
        ["open", "high", "low", "close", "volume", "amount"],
        98.0,
    ),
    "stock_valuation": (
        "stock_valuation/data.parquet",
        ["pe", "pb", "market_cap", "circulating_market_cap"],
        95.0,
    ),
}

ALL_TABLES = {**TABLES, **TABLES_EXTRA}


def check_table(
    table_name: str, path: str, key_cols: list, min_coverage: float
) -> dict:
    fp = DATA_DIR / path
    if not fp.exists():
        return {
            "table": table_name,
            "status": "NOT_FOUND",
            "rows": 0,
            "symbols": 0,
            "cols": {},
            "min_coverage": min_coverage,
        }

    try:
        df = pd.read_parquet(fp)
    except Exception as e:
        return {
            "table": table_name,
            "status": f"ERROR: {e}",
            "rows": 0,
            "symbols": 0,
            "cols": {},
            "min_coverage": min_coverage,
        }

    total = len(df)
    n_syms = df["symbol"].nunique() if "symbol" in df.columns else 0
    results = {}
    all_pass = True

    for col in key_cols:
        if col not in df.columns:
            results[col] = {
                "coverage": 0.0,
                "nonnull": 0,
                "total": total,
                "status": "MISSING",
            }
            all_pass = False
            continue
        nn = df[col].notna().sum()
        cov = 100.0 * nn / total if total > 0 else 0.0
        status = (
            "PASS"
            if cov >= min_coverage
            else ("WARN" if cov >= min_coverage * 0.5 else "FAIL")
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
        "symbols": n_syms,
        "cols": results,
        "min_coverage": min_coverage,
    }


def report(result: dict, verbose: bool = True):
    def _clr(s):
        return s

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
