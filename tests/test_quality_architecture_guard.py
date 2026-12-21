"""Architecture guard & 3-layer parity regression tests for unified `qdata.quality` kernel.

Locks in the Phase 1-4 refactoring invariants so duplicated rules and inverted
dependencies can never creep back into `qdata`:
  1. Unidirectional DAG: `qdata.quality` never imports `qdata.data_quality` or `qdata.core.store`.
  2. Zero duplicated rule math/thresholds in `core/store/quality_gate.py` & `normalize.py`.
  3. `data_quality/value_rules.py` is a pure re-export of `qdata.quality.rules` & `physical`.
  4. 3-layer parity: ingestion (`contract_gate`), write-time (`check_quality`), and
     read-side (`audit_partition`) all flag the exact same dirty frames consistently.
  5. `source_check.check_availability` delegates cleanly through `availability.check_sources`.
"""

from __future__ import annotations

import ast
from datetime import datetime
from pathlib import Path
from unittest.mock import patch

import numpy as np
import pandas as pd
import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]
QUALITY_DIR = REPO_ROOT / "src" / "qdata" / "quality"
STORE_DIR = REPO_ROOT / "src" / "qdata" / "core" / "store"


def _imported_modules(path: Path) -> set[str]:
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    mods: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                mods.add(alias.name)
        elif isinstance(node, ast.ImportFrom) and node.module:
            mods.add(node.module)
    return mods


def test_quality_package_unidirectional_dag():
    """Layer 1 `qdata.quality` must never import `qdata.data_quality` or `qdata.core.store`."""
    for py in sorted(QUALITY_DIR.glob("*.py")):
        mods = _imported_modules(py)
        forbidden = [
            m
            for m in mods
            if m.startswith("qdata.data_quality") or m.startswith("qdata.core.store")
        ]
        assert not forbidden, f"{py.name} violates unidirectional DAG by importing {forbidden}"


def test_write_layer_has_no_duplicated_rule_thresholds():
    """`quality_gate.py` and `normalize.py` must delegate rule math to `qdata.quality.rules`."""
    qg_path = STORE_DIR / "quality_gate.py"
    norm_path = STORE_DIR / "normalize.py"

    qg_txt = qg_path.read_text(encoding="utf-8")
    norm_txt = norm_path.read_text(encoding="utf-8")

    assert "qdata.quality.rules" in qg_txt
    assert "qdata.quality.rules" in norm_txt
    assert "1e8" not in qg_txt, "market_cap floor must live only in core.market_rules / quality.rules"
    assert "1e8" not in norm_txt, "market_cap floor must live only in core.market_rules / quality.rules"
    assert "1e4" not in qg_txt
    assert "1e4" not in norm_txt
    assert "def _check_ohlc(" not in qg_txt
    assert "def _check_unit_sanity(" not in qg_txt
    assert "bad_high_low" not in norm_txt


def test_value_rules_is_pure_reexport_of_quality_kernel():
    """`data_quality.value_rules` must re-export identical function objects from `qdata.quality`."""
    from qdata.data_quality import value_rules as dq_vr
    from qdata.quality import physical as q_phys
    from qdata.quality import rules as q_rules

    assert dq_vr.check_frame_value_sanity is q_rules.check_frame_value_sanity
    assert dq_vr.check_primary_key_duplicates is q_rules.check_primary_key_duplicates
    assert dq_vr.check_parquet_physical_health is q_phys.check_parquet_physical_health
    assert dq_vr.ValueRuleIssue is q_rules.ValueRuleIssue


def test_three_layer_parity_on_dirty_ohlcv_and_valuation(tmp_path):
    """Ingestion `contract_gate`, write-time `check_quality`, and read-side `audit_partition`
    must all catch the same critical defects."""
    from qdata.core.store.quality_gate import check_quality
    from qdata.data_quality.audit import audit_partition
    from qdata.schemas import get_table_schema
    from qdata.quality.gates import contract_gate

    # 1. Dirty OHLCV: high < low, +/-inf, negative volume, close <= 0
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
    cg_joined = " ".join(cg.reasons)
    assert "ohlcv_high_lt_low" in cg_joined
    assert "infinite_high" in cg_joined
    assert "negative_volume" in cg_joined
    assert "ohlcv_non_positive_close" in cg_joined

    qr = check_quality(bad_daily, "stock_daily", primary_key=["symbol", "date"])
    assert qr.has_critical
    qr_checks = {i.check for i in qr.issues}
    assert {"ohlc_inconsistent", "infinite_price", "negative_value", "nonpositive_price"}.issubset(qr_checks)

    ppath = tmp_path / "2026.parquet"
    bad_daily.to_parquet(ppath, index=False, compression="zstd")
    audit_issues = audit_partition("stock_daily", get_table_schema("stock_daily"), "2026", ppath, datetime(2026, 12, 20), True, True)
    audit_joined = " ".join(i.detail for i in audit_issues)
    assert "high < low" in audit_joined
    assert "non-finite" in audit_joined
    assert "Negative volume" in audit_joined
    assert "close <= 0" in audit_joined

    # 2. Dirty valuation: market_cap in 万元 (~5e5 instead of ~5e9) + missing PK column
    bad_val = pd.DataFrame(
        {
            "date": pd.to_datetime(["2026-12-18", "2026-12-19"]),
            "market_cap": [500_000.0, 600_000.0],
        }
    )
    cg_val = contract_gate(
        bad_val,
        required=("date",),
        primary_key=("symbol", "date"),
        table="stock_valuation",
    )
    assert not cg_val.passed
    assert any("missing primary key column" in r for r in cg_val.reasons)

    qr_val = check_quality(bad_val, "stock_valuation", primary_key=["symbol", "date"])
    assert qr_val.has_critical
    qr_val_checks = {i.check for i in qr_val.issues}
    assert "pk_missing_column" in qr_val_checks
    assert "unit_suspect" in qr_val_checks


def test_source_check_delegates_to_availability():
    """`source_check.check_availability` must delegate through `availability.check_sources`."""
    from qdata.data_quality import source_check
    from qdata.data_quality.availability import SourceStatus

    fake_statuses = {
        "tushare": SourceStatus(available=True, error=None, elapsed=0.12),
        "akshare": SourceStatus(available=False, error="timeout", elapsed=1.5),
    }
    with patch.object(source_check, "check_sources", return_value=fake_statuses) as mock_fn:
        res = source_check.check_availability(["tushare", "akshare"], per_source_timeout=5.0)
        mock_fn.assert_called_once_with(
            ["tushare", "akshare"],
            per_source_timeout=5.0,
            max_workers=4,
            fetch_test=False,
        )
    assert res["tushare"] == {"available": True, "error": None, "elapsed": 0.12}
    assert res["akshare"] == {"available": False, "error": "timeout", "elapsed": 1.5}


def test_market_rules_board_limit_ssot():
    """`scoring_rules._board_limit_threshold` must share `core.market_rules.board_limit_threshold`."""
    from qdata.core.market_rules import board_limit_threshold
    from qdata.data_quality.scoring_rules import _board_limit_threshold

    assert _board_limit_threshold is board_limit_threshold
    assert board_limit_threshold("830799.BJ") == pytest.approx(0.305)
    assert board_limit_threshold("300750.SZ") == pytest.approx(0.205)
    assert board_limit_threshold("688981.SH") == pytest.approx(0.205)
    assert board_limit_threshold("600519.SH") == pytest.approx(0.20)


def test_ohlcv_tushare_krmb_lot_unit_mismatch_caught_across_all_layers(tmp_path):
    """Tushare 千元/手 (amount/(close*volume) ≈ 0.10) must be flagged by rules, quality_gate, and audit."""
    from qdata.core.store.quality_gate import check_quality
    from qdata.data_quality.audit import audit_partition
    from qdata.quality.rules import check_frame_value_sanity
    from qdata.schemas import get_table_schema

    # Ping An Bank example: close=11.50, vol=870,000 lots (手), amount=1,000,500 kRMB (千元) -> ratio ≈ 0.10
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
    issues = check_frame_value_sanity("stock_daily", df_krmb)
    assert any(i.code == "ohlcv_unit_mismatch" and "千元/手" in i.detail for i in issues)

    qr = check_quality(df_krmb, "stock_daily", primary_key=["symbol", "date", "adjust"])
    assert any(i.check == "unit_suspect" and "千元/手" in i.detail for i in qr.issues)

    ppath = tmp_path / "2026.parquet"
    df_krmb.to_parquet(ppath, index=False, compression="zstd")
    audit_issues = audit_partition(
        "stock_daily", get_table_schema("stock_daily"), "2026", ppath, datetime(2026, 12, 20), True, True
    )
    assert any("千元/手" in i.detail for i in audit_issues)

    # After canonical conversion (amount * 1000, volume * 100 -> ratio ≈ 1.0), no unit anomaly
    df_cny = df_krmb.copy()
    df_cny["amount"] = df_cny["amount"] * 1000.0
    df_cny["volume"] = df_cny["volume"] * 100.0
    clean_issues = check_frame_value_sanity("stock_daily", df_cny)
    assert not any(i.code == "ohlcv_unit_mismatch" for i in clean_issues)


def test_generate_quality_report_offline_no_cache_skips_online_datasource(tmp_path):
    """offline=True + no_cache=True must NOT initialize online DataSourceContext."""
    import qdata.core.config as qcfg
    from qdata.data_quality import scoring_core

    old_dir = qcfg.MARKET_DATA_DIR
    try:
        qcfg.MARKET_DATA_DIR = tmp_path / "empty_market_data"
        qcfg.MARKET_DATA_DIR.mkdir(parents=True, exist_ok=True)
        with patch("qdata.data.DataSourceContext.get_data_source", side_effect=AssertionError("must not call online DS in offline mode")):
            out = scoring_core.generate_quality_report(
                samples=2, output_dir=str(tmp_path / "out"), no_cache=True, offline=True
            )
        assert Path(out).exists()
    finally:
        qcfg.MARKET_DATA_DIR = old_dir


def test_index_and_industry_daily_exempt_from_share_unit_mismatch():
    """index_daily / industry_daily close is in index points, not RMB/share, so must not trigger ohlcv_unit_mismatch."""
    from qdata.quality.rules import SHARE_PRICED_OHLCV_TABLES, check_frame_value_sanity

    assert "stock_daily" in SHARE_PRICED_OHLCV_TABLES
    assert "etf_hist" in SHARE_PRICED_OHLCV_TABLES
    assert "index_daily" not in SHARE_PRICED_OHLCV_TABLES
    assert "industry_daily" not in SHARE_PRICED_OHLCV_TABLES

    df_idx = pd.DataFrame(
        {
            "symbol": ["000300.SH", "000905.SH", "000852.SH"],
            "date": pd.to_datetime(["2026-12-18", "2026-12-18", "2026-12-18"]),
            "open": [3900.0, 5800.0, 6200.0],
            "high": [3950.0, 5850.0, 6250.0],
            "low": [3880.0, 5760.0, 6150.0],
            "close": [3920.0, 5820.0, 6210.0],
            "volume": [2.0e8, 1.5e8, 1.2e8],
            "amount": [2.5e11, 1.8e11, 1.4e11],  # ratio ~0.0003 (index points)
        }
    )
    for tname in ("index_daily", "industry_daily"):
        issues = check_frame_value_sanity(tname, df_idx)
        assert not any(i.code == "ohlcv_unit_mismatch" for i in issues), f"{tname} false positive: {issues}"

    # etf_hist still catches Tushare 千元/手 (~0.10)
    df_etf_bad = pd.DataFrame(
        {
            "etf_code": ["510300.SH", "510500.SH", "512890.SH"],
            "date": pd.to_datetime(["2026-12-18", "2026-12-18", "2026-12-18"]),
            "open": [4.0, 6.0, 1.1],
            "high": [4.1, 6.1, 1.12],
            "low": [3.95, 5.95, 1.09],
            "close": [4.05, 6.05, 1.11],
            "volume": [1_000_000.0, 800_000.0, 500_000.0],
            "amount": [405_000.0, 484_000.0, 55_500.0],  # ratio = 0.10
        }
    )
    etf_issues = check_frame_value_sanity("etf_hist", df_etf_bad)
    assert any(i.code == "ohlcv_unit_mismatch" for i in etf_issues)


def test_etf_hfq_adj_factor_exact_total_return_and_gap_audit():
    """compute_etf_hfq_adj_factor must reproduce close/pre_close total returns exactly and clear split-gap audit."""
    from qdata.quality.rules import check_frame_value_sanity, compute_etf_hfq_adj_factor

    # Simulate 512890.SH with a 2:1 split on day 2 and a 0.05 dividend on day 4
    df = pd.DataFrame(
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

    # Without adj_factor, audit flags the unadjusted split/dividend jumps
    raw_issues = check_frame_value_sanity("etf_hist", df)
    assert any(i.code == "etf_missing_adj_factor_on_split" for i in raw_issues)

    # Compute exact cumulative HFQ adj_factor
    af = compute_etf_hfq_adj_factor(df)
    assert af.iloc[0] == pytest.approx(1.0)
    assert af.iloc[1] == pytest.approx(2.0)
    assert af.iloc[2] == pytest.approx(2.0)
    assert af.iloc[3] == pytest.approx(2.0 * (1.10 / 1.05))

    hfq_close = df["close"] * af
    hfq_ret = hfq_close.pct_change().iloc[1:].to_numpy()
    expected_ret = (df["close"] / df["pre_close"] - 1.0).iloc[1:].to_numpy()
    np.testing.assert_allclose(hfq_ret, expected_ret, rtol=0, atol=1e-12)

    # Once adj_factor is attached, audit is completely clean
    df_with_af = df.assign(adj_factor=af)
    assert check_frame_value_sanity("etf_hist", df_with_af) == []
