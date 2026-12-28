"""Round 6 audit closure guards and offline boundary tests (on top of c2ef507)."""

from __future__ import annotations

import ast
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from qdata.ingestion.raw import RawArtifactStore
from qdata.providers.daily_refresh import TushareDailySource
from qdata.quality.gates import contract_gate
from qdata.quality.rules import (
    FINANCIAL_PIT_TABLES,
    OHLCV_TABLES,
    check_frame_value_sanity,
)
from qdata.storage._parquet import write_atomic_parquet
from qdata.time_utils import (
    json_dumps_strict,
    parse_datetime_series,
    parse_iso_date_series,
    shanghai_today,
    utc_now,
)

REPO_ROOT = Path(__file__).resolve().parent.parent


def test_ast_no_naive_today_or_now() -> None:
    violations: list[str] = []
    for base in ("src/qdata", "scripts"):
        for path in sorted((REPO_ROOT / base).rglob("*.py")):
            if path.name == "time_utils.py":
                continue
            tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
            for node in ast.walk(tree):
                if not isinstance(node, ast.Call):
                    continue
                fn = node.func
                if isinstance(fn, ast.Attribute) and isinstance(fn.value, ast.Name):
                    if fn.value.id == "date" and fn.attr == "today":
                        violations.append(f"{path.relative_to(REPO_ROOT)}:{node.lineno} date.today()")
                    elif (
                        fn.value.id == "datetime"
                        and fn.attr == "now"
                        and not node.args
                        and not node.keywords
                    ):
                        violations.append(f"{path.relative_to(REPO_ROOT)}:{node.lineno} datetime.now()")
                elif (
                    isinstance(fn, ast.Attribute)
                    and isinstance(fn.value, ast.Attribute)
                    and isinstance(fn.value.value, ast.Name)
                    and fn.value.value.id == "pd"
                    and fn.value.attr == "Timestamp"
                    and fn.attr == "now"
                    and not node.args
                    and not node.keywords
                ):
                    violations.append(f"{path.relative_to(REPO_ROOT)}:{node.lineno} pd.Timestamp.now()")
    assert violations == [], f"Naive today/now calls found: {violations}"


def test_ast_json_dumps_strict_allow_nan_false() -> None:
    violations: list[str] = []
    for base in ("src/qdata", "scripts"):
        for path in sorted((REPO_ROOT / base).rglob("*.py")):
            if path.name == "time_utils.py":
                continue
            tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
            for node in ast.walk(tree):
                if not isinstance(node, ast.Call):
                    continue
                fn = node.func
                if (
                    isinstance(fn, ast.Attribute)
                    and fn.attr == "dumps"
                    and isinstance(fn.value, ast.Name)
                    and fn.value.id == "json"
                ):
                    allow_nan = [kw for kw in node.keywords if kw.arg == "allow_nan"]
                    if not allow_nan:
                        violations.append(f"{path.relative_to(REPO_ROOT)}:{node.lineno} missing allow_nan")
                    elif not (
                        isinstance(allow_nan[0].value, ast.Constant)
                        and allow_nan[0].value.value is False
                    ):
                        violations.append(f"{path.relative_to(REPO_ROOT)}:{node.lineno} allow_nan!=False")
    assert violations == [], f"Non-strict json.dumps calls found: {violations}"


@pytest.mark.parametrize("table", sorted(FINANCIAL_PIT_TABLES))
def test_financial_pit_tables_block_null_and_retroactive_pub_date(table: str) -> None:
    bad_df = pd.DataFrame(
        {
            "symbol": ["000001.SZ", "000002.SZ"],
            "report_date": ["2025-03-31", "2025-03-31"],
            "pub_date": [None, "2025-03-01"],  # null & before report_date
            "total_revenue": [100.0, 200.0],
            "net_profit": [10.0, 20.0],
            "total_assets": [500.0, 600.0],
            "operating_cf": [15.0, 25.0],
            "roe": [0.1, 0.2],
        }
    )
    issues = check_frame_value_sanity(table, bad_df)
    codes = {i.code for i in issues if i.severity == "critical"}
    assert "financial_null_pub_date" in codes
    assert "financial_pub_before_report_date" in codes

    good_df = bad_df.copy()
    good_df["pub_date"] = ["2025-04-20", "2025-04-25"]
    good_issues = [i for i in check_frame_value_sanity(table, good_df) if i.severity == "critical"]
    assert good_issues == []


@pytest.mark.parametrize(
    "table",
    [
        "commodity_futures_daily",
        "convert_bond_hist",
        "index_minute",
        "index_monthly",
        "index_spot",
        "index_weekly",
        "option_daily",
        "stock_minute",
        "stock_monthly",
        "stock_weekly",
    ],
)
def test_previously_missing_ohlcv_tables_enforced(table: str) -> None:
    assert table in OHLCV_TABLES
    bad_df = pd.DataFrame(
        {
            "symbol": ["000001.SZ"],
            "date": ["2025-01-02"],
            "open": [10.0],
            "high": [9.0],
            "low": [11.0],
            "close": [-1.0],
            "volume": [-5.0],
        }
    )
    codes = {i.code for i in check_frame_value_sanity(table, bad_df) if i.severity == "critical"}
    assert "ohlcv_high_lt_low" in codes
    assert "ohlcv_non_positive_close" in codes
    assert "negative_volume" in codes


def test_global_infinite_check_blocks_non_ohlcv_tables() -> None:
    df_inf = pd.DataFrame({"symbol": ["000001.SZ"], "date": ["2025-01-02"], "pe_ttm": [np.inf]})
    codes = {i.code for i in check_frame_value_sanity("valuation_daily", df_inf) if i.severity == "critical"}
    assert "infinite_pe_ttm" in codes


def test_adj_factor_table_blocks_non_positive_and_inf() -> None:
    df_adj = pd.DataFrame(
        {
            "symbol": ["000001.SZ", "000002.SZ"],
            "date": ["2025-01-02", "2025-01-02"],
            "adj_factor": [0.0, np.inf],
        }
    )
    codes = {i.code for i in check_frame_value_sanity("adj_factor", df_adj) if i.severity == "critical"}
    assert "non_positive_adj_factor" in codes
    assert "infinite_adj_factor" in codes


def test_contract_gate_rejects_null_primary_key() -> None:
    df = pd.DataFrame({"date": ["2025-01-02", None], "symbol": ["000001.SZ", "000002.SZ"], "val": [1.0, 2.0]})
    res = contract_gate(df, required=(), primary_key=("date", "symbol"))
    assert res.passed is False
    assert "null primary key values in column: date" in res.reasons


def test_raw_artifact_store_redacts_secrets_and_rejects_nan(tmp_path: Path) -> None:
    store = RawArtifactStore(tmp_path)
    secret = "SUPER_SECRET_TOKEN_XYZ123"
    manifest = store.capture(
        source_id="tushare",
        dataset="daily",
        request_id="req1",
        request_params={
            "client_secret": secret,
            "tushare_token": secret,
            "url": f"https://api.example.com?token={secret}",
            "auth": f"Bearer {secret}",
        },
        response={"ok": True},
        error=f"Upstream failed with api_key={secret} and Bearer {secret}",
    )
    text = str(manifest)
    assert secret not in text

    with pytest.raises(ValueError, match="Non-finite"):
        store.capture(
            source_id="tushare",
            dataset="daily",
            request_id="req_nan",
            response={"bad": float("nan")},
        )


def test_write_atomic_parquet_fail_closed_on_invalid_dates(tmp_path: Path) -> None:
    schema = {"trade_date": "date", "val": "float64"}

    with pytest.raises(ValueError, match="Invalid date values"):
        write_atomic_parquet(
            pd.DataFrame({"trade_date": ["2025-01-02", "NOT_A_DATE"], "val": [1.0, 2.0]}),
            tmp_path / "bad_str.parquet",
            schema=schema,
        )

    with pytest.raises(ValueError, match="Invalid date values"):
        write_atomic_parquet(
            pd.DataFrame({"trade_date": [3.14, 2.71], "val": [1.0, 2.0]}),
            tmp_path / "bad_float.parquet",
            schema=schema,
        )

    ok_path = tmp_path / "ok_float_ymd.parquet"
    write_atomic_parquet(
        pd.DataFrame({"trade_date": [20250102.0, 20250103.0], "val": [1.0, 2.0]}),
        ok_path,
        schema=schema,
    )
    tbl = pq.read_table(ok_path)
    assert pa.types.is_date32(tbl.field("trade_date").type)
    assert tbl.column("trade_date").to_pylist()[0].isoformat() == "2025-01-02"


def test_time_utils_date_parsing_and_strict_json() -> None:
    assert shanghai_today().year >= 2026
    assert utc_now().tzinfo is not None

    parsed_float = parse_datetime_series(pd.Series([20250102.0, np.nan, 20250103.0]))
    assert str(parsed_float.iloc[0].date()) == "2025-01-02"
    assert pd.isna(parsed_float.iloc[1])
    assert str(parsed_float.iloc[2].date()) == "2025-01-03"

    parsed_mixed = parse_iso_date_series(pd.Series([20250102, "2025-01-03", "2025/01/04", None]))
    assert parsed_mixed.tolist() == ["2025-01-02", "2025-01-03", "2025-01-04", None]

    with pytest.raises(ValueError, match="Non-finite"):
        json_dumps_strict({"a": np.float32("inf")}, default=str)
    with pytest.raises(ValueError, match="Non-finite"):
        json_dumps_strict({"a": Decimal("NaN")}, default=str)
    assert json_dumps_strict({"a": 1.5, "b": "ok"}) == '{"a": 1.5, "b": "ok"}'


def test_daily_refresh_option_pcr_filters_non_finite_and_negative_vol() -> None:
    basic = pd.DataFrame(
        {
            "ts_code": ["10001.SH", "10002.SH", "10003.SH"],
            "call_put": ["C", "P", "P"],
            "name": ["C1", "P1", "P2"],
            "opt_code": ["OP510050.SH", "OP510050.SH", "OP510050.SH"],
        }
    )
    daily = pd.DataFrame(
        {
            "ts_code": ["10001.SH", "10002.SH", "10003.SH"],
            "trade_date": ["20250102", "20250102", "20250102"],
            "vol": [100.0, 50.0, np.inf],
        }
    )
    pro = SimpleNamespace(
        opt_basic=lambda **_: basic,
        opt_daily=lambda **_: daily,
    )
    src = TushareDailySource(pro=pro)
    out = src.fetch("option_pcr", "2025-01-02")
    assert len(out) == 1
    assert np.isfinite(out.iloc[0]["pcr_volume"])
    assert out.iloc[0]["put_volume"] == 50.0
    assert out.iloc[0]["call_volume"] == 100.0
