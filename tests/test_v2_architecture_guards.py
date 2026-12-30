"""v2 architecture guards and canonical quality rule regressions."""

from __future__ import annotations

import ast
from importlib.util import resolve_name
from pathlib import Path

import numpy as np
import pandas as pd
import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]
SRC_QDATA = REPO_ROOT / "src" / "qdata"
LEGACY_PACKAGES = (
    "qdata.core",
    "qdata.data",
    "qdata.data_download",
    "qdata.data_quality",
    "qdata.schemas",
    "qdata.store",
    "qdata.cache",
    "qdata.types",
    "qdata.providers.legacy",
)


def _imported_modules(path: Path) -> set[str]:
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    mods: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                mods.add(alias.name)
        elif isinstance(node, ast.ImportFrom):
            package = ".".join(path.parent.relative_to(SRC_QDATA.parent).parts)
            module = resolve_name("." * node.level + (node.module or ""), package)
            mods.add(module)
            mods.update(f"{module}.{alias.name}" for alias in node.names)
    return mods


def test_zero_legacy_packages_exist():
    for rel in ("core", "data", "data_download", "data_quality", "schemas", "store", "cache", "types.py"):
        assert not (SRC_QDATA / rel).exists(), f"Legacy path still exists: src/qdata/{rel}"
    assert not (SRC_QDATA / "providers" / "legacy.py").exists()


def test_zero_legacy_imports_anywhere_in_src():
    violations: list[str] = []
    for py in sorted(SRC_QDATA.rglob("*.py")):
        for mod in _imported_modules(py):
            if any(mod == lp or mod.startswith(f"{lp}.") for lp in LEGACY_PACKAGES):
                violations.append(f"{py.relative_to(REPO_ROOT)} imports {mod}")
    assert not violations, f"Legacy imports found: {violations}"


def test_quality_package_unidirectional_dag():
    quality_dir = SRC_QDATA / "quality"
    for py in sorted(quality_dir.glob("*.py")):
        mods = _imported_modules(py)
        bad_prefixes = (
            "qdata.api",
            "qdata.ingestion",
            "qdata.providers",
            "qdata.migration",
            "qdata.cli",
        )
        forbidden = [m for m in mods if m.startswith(bad_prefixes)]
        assert not forbidden, f"{py.name} violates unidirectional DAG by importing {forbidden}"


def test_market_rules_board_limit_ssot():
    from qdata.contracts.market_rules import board_limit_threshold, market_prefix

    assert board_limit_threshold("830799.BJ") == pytest.approx(0.305)
    assert board_limit_threshold("300750.SZ") == pytest.approx(0.205)
    assert board_limit_threshold("688981.SH") == pytest.approx(0.205)
    assert board_limit_threshold("600519.SH") == pytest.approx(0.20)
    assert market_prefix("920071") == "bj"
    assert market_prefix("510300") == "sh"
    assert market_prefix("000001.SZ") == "sz"


def test_contract_gate_and_ohlcv_unit_mismatch():
    from qdata.quality.gates import contract_gate
    from qdata.quality.rules import (
        SHARE_PRICED_OHLCV_TABLES,
        check_frame_value_sanity,
        compute_etf_hfq_adj_factor,
    )

    assert "stock_daily" in SHARE_PRICED_OHLCV_TABLES
    assert "etf_hist" in SHARE_PRICED_OHLCV_TABLES
    assert "index_daily" not in SHARE_PRICED_OHLCV_TABLES

    bad_daily = pd.DataFrame(
        {
            "symbol": ["000001.SZ", "000002.SZ", "000003.SZ"],
            "date": pd.to_datetime(["2026-12-18", "2026-12-18", "2026-12-18"]),
            "open": [10.0, 10.0, 10.0],
            "high": [9.0, np.inf, 11.0],
            "low": [12.0, 9.0, 9.0],
            "close": [-1.0, 10.0, 10.0],
            "volume": [1000.0, 1000.0, -50.0],
        }
    )
    cg = contract_gate(
        bad_daily,
        required=("symbol", "date", "close"),
        primary_key=("symbol", "date"),
        table="stock_daily",
    )
    assert not cg.passed
    joined = " ".join(cg.reasons)
    assert "ohlcv_high_lt_low" in joined
    assert "infinite_high" in joined
    assert "negative_volume" in joined
    assert "ohlcv_non_positive_close" in joined

    df_krmb = pd.DataFrame(
        {
            "symbol": ["000001.SZ", "000002.SZ", "600519.SH"],
            "date": pd.to_datetime(["2026-12-18", "2026-12-18", "2026-12-18"]),
            "open": [11.4, 8.0, 1500.0],
            "high": [11.6, 8.2, 1520.0],
            "low": [11.3, 7.9, 1490.0],
            "close": [11.5, 8.1, 1510.0],
            "volume": [870_000.0, 500_000.0, 30_000.0],
            "amount": [1_000_500.0, 405_000.0, 4_530_000.0],
            "adjust": ["none", "none", "none"],
        }
    )
    assert any(i.code == "ohlcv_unit_mismatch" for i in check_frame_value_sanity("stock_daily", df_krmb))

    df_etf = pd.DataFrame(
        {
            "etf_code": ["512890.SH"] * 4,
            "date": pd.to_datetime(["2026-10-08", "2026-10-09", "2026-10-12", "2026-10-13"]),
            "pre_close": [1.98, 1.00, 1.02, 1.05],
            "open": [1.99, 1.01, 1.03, 1.06],
            "high": [2.02, 1.04, 1.11, 1.08],
            "low": [1.97, 0.99, 1.01, 1.04],
            "close": [2.00, 1.02, 1.10, 1.071],
            "volume": [10_000_000.0] * 4,
            "amount": [20_000_000.0, 10_200_000.0, 11_000_000.0, 10_710_000.0],
        }
    )
    af = compute_etf_hfq_adj_factor(df_etf)
    assert check_frame_value_sanity("etf_hist", df_etf.assign(adj_factor=af)) == []


@pytest.mark.parametrize("layer", ["api", "storage", "contracts"])
def test_read_layers_have_no_ingestion_or_sdk_dependencies(layer):
    forbidden = (
        "qdata.providers",
        "qdata.ingestion",
        "qdata.cli",
        "qdata.migration",
        "tushare",
        "akshare",
        "baostock",
        "jqdatasdk",
        "efinance",
    )
    if layer != "api":
        forbidden += ("qdata.api",)
    if layer == "contracts":
        forbidden += ("qdata.storage", "qdata.catalog")
    for path in sorted((SRC_QDATA / layer).rglob("*.py")):
        leaking = [
            mod
            for mod in _imported_modules(path)
            if any(mod == dep or mod.startswith(dep + ".") for dep in forbidden)
        ]
        assert not leaking, f"{path.name}: {leaking}"
