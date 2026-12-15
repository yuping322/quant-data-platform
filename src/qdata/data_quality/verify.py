"""数据质量验证 — 缓存覆盖率分析 + API 交叉验证"""

from __future__ import annotations

import logging
import random
import time
from datetime import datetime
from typing import Any

import pandas as pd

from qdata.core.config import MARKET_DATA_DIR

logger = logging.getLogger(__name__)

TABLE_DIRS = {
    "income": "financial_income",
    "balance": "financial_balance",
    "cashflow": "financial_cashflow",
}

TABLE_LABELS = {"income": "利润表", "balance": "资产负债表", "cashflow": "现金流量表"}

ALL_FIELDS = {
    "income": [
        "total_revenue",
        "operating_revenue",
        "total_operating_cost",
        "operating_cost",
        "sale_expense",
        "admin_expense",
        "financial_expense",
        "research_expense",
        "operating_profit",
        "total_profit",
        "income_tax_expense",
        "net_profit",
        "net_profit_parent",
        "adjusted_net_profit",
        "minority_interest",
        "eps",
        "diluted_eps",
        "asset_impairment_loss",
        "invest_income",
        "non_operating_income",
        "non_operating_expense",
        "interest_expense",
        "interest_income",
        "fair_value_change_income",
    ],
    "balance": [
        "total_assets",
        "total_current_assets",
        "total_non_current_assets",
        "total_liabilities",
        "total_current_liabilities",
        "total_non_current_liabilities",
        "total_equity",
        "equity_parent",
        "current_assets",
        "current_liabilities",
        "cash_equivalents",
        "notes_receivable",
        "accounts_receivable",
        "inventory",
        "prepayments",
        "fixed_assets",
        "construction_in_progress",
        "intangible_assets",
        "long_term_debt",
        "short_term_loan",
        "bonds_payable",
        "total_shares",
        "capital_reserve",
        "surplus_reserve",
        "undistributed_profit",
    ],
    "cashflow": [
        "operating_cf",
        "investing_cf",
        "financing_cf",
        "goods_service_cash",
        "net_increase_cash",
        "employee_cash",
        "tax_cash",
    ],
}


class CacheSource:
    CACHE_DIR = MARKET_DATA_DIR / "quarterly"

    def __init__(self):
        self._cache: dict[str, pd.DataFrame | None] = {}
        self._load_all()

    def _load_all(self):
        for table, dirname in TABLE_DIRS.items():
            path = self.CACHE_DIR / dirname
            if not path.exists():
                logger.warning("缓存目录不存在: %s", path)
                self._cache[table] = None
                continue
            try:
                from qdata.core.store.parquet import is_valid_parquet_file

                coarse = sorted(f for f in path.glob("*.parquet") if is_valid_parquet_file(f))
                if coarse:
                    dfs = [pd.read_parquet(p) for p in coarse]
                    df = pd.concat(dfs, ignore_index=True) if dfs else pd.DataFrame()
                else:
                    dfs = []
                    for p in path.glob("report_date=*/data.parquet"):
                        dfs.append(pd.read_parquet(p))
                    df = pd.concat(dfs, ignore_index=True) if dfs else pd.DataFrame()
                self._cache[table] = df
            except Exception as e:
                logger.warning("读取缓存 %s 失败: %s", dirname, e)
                self._cache[table] = None

    def get_symbol_list(self, table: str) -> list[str]:
        df = self._cache.get(table)
        if df is None or df.empty:
            return []
        return sorted(df["symbol"].unique())

    def get_coverage_report(self, tables: list[str]) -> dict[str, dict]:
        result = {}
        for table in tables:
            df = self._cache.get(table)
            if df is None or df.empty:
                result[table] = {"symbols": 0, "rows": 0, "fields": {}}
                continue
            fields = ALL_FIELDS.get(table, [])
            cov = {}
            for f in fields:
                if f in df.columns:
                    pct = 100.0 * df[f].notna().sum() / len(df)
                else:
                    pct = 0.0
                cov[f] = round(pct, 1)
            result[table] = {
                "symbols": df["symbol"].nunique(),
                "rows": len(df),
                "fields": cov,
            }
        return result


def cross_validate_api(
    symbols: list[str], tables: list[str], tolerance: float = 0.05
) -> dict[str, Any]:
    from qdata.data.akshare_adapter import AKShareDataSource
    from qdata.data.eastmoney_adapter import EastMoneyDataSource

    sources = {}
    for name, cls in [
        ("AKShare", AKShareDataSource),
        ("EastMoney", EastMoneyDataSource),
    ]:
        try:
            sources[name] = cls()
        except Exception as e:
            logger.warning("初始化 %s 失败: %s", name, e)

    if len(sources) < 2:
        logger.warning("可用 API 数据源不足, 跳过交叉验证")
        return {}

    field_agreement: dict[str, list[float]] = {}
    source_pairs: dict[str, list[float]] = {}

    for symbol in symbols:
        for table in tables:
            valid = {}
            for src_name, ds in sources.items():
                try:
                    df = ds.get_financial(symbol, table, "quarterly")
                    if df is not None and not df.empty:
                        std_fields = [
                            c for c in ALL_FIELDS.get(table, []) if c in df.columns
                        ]
                        valid[src_name] = (df, std_fields)
                except Exception:
                    pass
            if len(valid) < 2:
                continue
            common = set.intersection(*[set(f) for _, f in valid.values()])
            key_fields = [f for f in common if f in ALL_FIELDS.get(table, [])]
            for field in key_fields:
                values = {}
                for src_name, (df, _) in valid.items():
                    s = df[field].dropna()
                    if not s.empty:
                        v = float(s.iloc[-1])
                        if v != 0:
                            values[src_name] = v
                if len(values) < 2:
                    continue
                src_list = list(values.keys())
                agree = 0
                total = 0
                for i in range(len(src_list)):
                    for j in range(i + 1, len(src_list)):
                        total += 1
                        v1, v2 = values[src_list[i]], values[src_list[j]]
                        if max(abs(v1), abs(v2)) == 0:
                            continue
                        if abs(v1 - v2) / max(abs(v1), abs(v2)) <= tolerance:
                            agree += 1
                if field not in field_agreement:
                    field_agreement[field] = []
                field_agreement[field].append(agree / total if total > 0 else 0)
                for i, s1 in enumerate(src_list):
                    for s2 in src_list[i + 1 :]:
                        pk = f"{s1}|{s2}"
                        if pk not in source_pairs:
                            source_pairs[pk] = []
                        v1, v2 = values[s1], values[s2]
                        if max(abs(v1), abs(v2)) != 0:
                            source_pairs[pk].append(
                                1.0
                                if abs(v1 - v2) / max(abs(v1), abs(v2)) <= tolerance
                                else 0.0
                            )

    return {
        "field_agreement": {
            f: round(sum(r) / len(r) * 100, 1) for f, r in field_agreement.items()
        },
        "source_pairs": {
            p: round(sum(r) / len(r) * 100, 1) for p, r in source_pairs.items()
        },
    }


def run_verify_data_quality(
    sample_symbols: int = 90,
    tolerance: float = 0.05,
    tables: list[str] | None = None,
    output: str | None = None,
):
    if tables is None:
        tables = ["income", "balance", "cashflow"]

    t0 = time.time()
    logger.info("数据质量验证 (采样 %d 只)", sample_symbols)

    cache = CacheSource()
    coverage_report = cache.get_coverage_report(tables)

    master_symbols = set()
    for table in tables:
        sl = cache.get_symbol_list(table)
        master_symbols.update(sl)
    master_symbols = sorted(master_symbols)
    logger.info("缓存中共 %d 个唯一符号", len(master_symbols))

    random.seed(42)
    sampled = master_symbols[: min(sample_symbols, len(master_symbols))]
    random.shuffle(sampled)
    logger.info("采样 %d 只", len(sampled))

    field_coverage_detail = {}
    coverage_summary = {}
    for table in tables:
        detail = coverage_report.get(table, {})
        field_coverage_detail[table] = detail.get("fields", {})
        avg = sum(detail.get("fields", {}).values()) / max(
            len(detail.get("fields", {})), 1
        )
        coverage_summary[table] = round(avg, 1)

    low_cov_count = 0
    for table in tables:
        for field, rate in field_coverage_detail.get(table, {}).items():
            if rate < 50:
                low_cov_count += 1

    cross_symbols = sampled[:5]
    logger.info("选取 %d 只进行 API 交叉验证: %s", len(cross_symbols), cross_symbols)
    cross_results = cross_validate_api(cross_symbols, tables, tolerance)

    field_agreement = {}
    cross_source_agreement = {}
    for table in tables:
        field_agreement[table] = cross_results.get("field_agreement", {})
        cross_source_agreement[table] = cross_results.get("source_pairs", {})

    elapsed = time.time() - t0
    summary = {
        "elapsed_seconds": round(elapsed, 1),
        "total_symbols": len(master_symbols),
        "sampled_symbols": len(sampled),
        "total_records": sum(coverage_report.get(t, {}).get("rows", 0) for t in tables),
        "low_coverage_count": low_cov_count,
    }

    result = {
        "timestamp": datetime.now().isoformat(),
        "tables": tables,
        "tolerance": tolerance,
        "coverage": coverage_summary,
        "field_coverage_detail": field_coverage_detail,
        "field_agreement": field_agreement,
        "cross_source_agreement": cross_source_agreement,
        "summary": summary,
    }

    if output:
        import json

        with open(output, "w", encoding="utf-8") as f:
            json.dump(result, f, ensure_ascii=False, indent=2)
        logger.info("报告已保存至: %s", output)

    return result
