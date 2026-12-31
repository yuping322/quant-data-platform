"""Tests for FullA OHLCV sanitization, PIT inversion guard, and historical repair script."""

from __future__ import annotations

from datetime import date
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from qdata.quality.rules import check_frame_value_sanity
from scripts import fulla_coverage, fulla_sessions, repair_fulla_hygiene


def test_convert_bond_hist_only_sanitizes_untraded_zero_ohl() -> None:
    raw = pd.DataFrame(
        [
            {
                "ts_code": "110001.SH",
                "trade_date": "20261228",
                "open": 0.0,
                "high": 0.0,
                "low": 0.0,
                "close": 101.5,
                "vol": 0.0,
                "amount": 0.0,
            },
            {
                "ts_code": "110002.SH",
                "trade_date": "20261228",
                "open": 0.0,
                "high": 102.0,
                "low": 0.0,
                "close": 101.5,
                "vol": 10.0,
                "amount": 1000.0,
            },
        ]
    )
    out = fulla_sessions.transform("convert_bond_hist", raw, "2026-12-28", lambda *a, **k: pd.DataFrame())
    assert pd.isna(out.loc[0, "open"])
    assert pd.isna(out.loc[0, "high"])
    assert pd.isna(out.loc[0, "low"])
    assert out.loc[0, "close"] == 101.5
    # Traded bond with zero quotes must stay intact for fail-closed validation
    assert out.loc[1, "open"] == 0.0
    assert out.loc[1, "low"] == 0.0


def test_fulla_supplement_commodity_futures_sanitizes_non_positive_ohl() -> None:
    from scripts.fulla_supplement import Refresh

    raw = pd.DataFrame(
        [
            {
                "ts_code": "AU2706.SHF",
                "trade_date": "20261228",
                "open": 0.0,
                "high": 0.0,
                "low": 0.0,
                "close": 780.0,
                "vol": 5.0,
                "oi": 100.0,
            },
            {
                "ts_code": "SC2706.INE",
                "trade_date": "20261228",
                "open": 520.0,
                "high": 530.0,
                "low": 515.0,
                "close": 525.0,
                "vol": 200.0,
                "oi": 5000.0,
            },
        ]
    )

    class _DummyRefresh:
        def __init__(self) -> None:
            self.days = ["20261228"]

        def batches(self, api: str, **kwargs: object) -> pd.DataFrame:
            assert api == "fut_daily"
            return raw.copy()

    out, api = Refresh.cross_section(_DummyRefresh(), "commodity_futures_daily")  # type: ignore[arg-type]
    assert api == "fut_daily"
    assert pd.isna(out.loc[0, "open"])
    assert pd.isna(out.loc[0, "high"])
    assert pd.isna(out.loc[0, "low"])
    assert out.loc[0, "close"] == 780.0
    assert out.loc[1, "open"] == 520.0


def test_fulla_coverage_append_rejects_pit_inversions(tmp_path: Path) -> None:
    frame = pd.DataFrame(
        [
            {
                "symbol": "000001.SZ",
                "report_date": "2026-06-30",
                "pub_date": "2026-05-01",  # inverted!
                "num_shareholders": 10000.0,
            },
            {
                "symbol": "000002.SZ",
                "report_date": "2026-06-30",
                "pub_date": "2026-08-20",  # valid
                "num_shareholders": 20000.0,
            },
        ]
    )
    res = fulla_coverage.append(tmp_path, "shareholder", frame, "tushare")
    assert res["added"] == 1
    assert res["held"] == 1
    assert res["held_disclosure_dates"]["before_report"] == 1
    saved = fulla_coverage.read(tmp_path, "shareholder")
    assert saved["symbol"].tolist() == ["000002.SZ"]


def test_repair_fulla_hygiene_dry_run_and_apply(tmp_path: Path) -> None:
    def write_canon(dataset: str, partition: str, df: pd.DataFrame) -> Path:
        p = tmp_path / "canonical" / f"dataset={dataset}" / f"partition={partition}" / "version=v_test"
        p.mkdir(parents=True, exist_ok=True)
        fp = p / "data.parquet"
        pq.write_table(pa.Table.from_pandas(df, preserve_index=False), fp, compression="zstd")
        return fp

    sv_fp = write_canon(
        "stock_valuation",
        "2024",
        pd.DataFrame(
            {
                "symbol": ["000001.SZ", "000002.SZ"],
                "date": [date(2024, 1, 2), date(2024, 1, 2)],
                "pub_date": [None, date(2024, 1, 2)],
                "market_cap": [1e10, 2e10],
            }
        ),
    )
    sh_fp = write_canon(
        "shareholder",
        "2024",
        pd.DataFrame(
            {
                "symbol": ["000001.SZ", "000001.SZ", "000002.SZ"],
                "report_date": [date(2024, 3, 31), date(2024, 3, 31), date(2024, 3, 31)],
                "pub_date": [date(2024, 4, 20), date(2024, 4, 25), date(2024, 3, 1)],  # dup + inverted
                "num_shareholders": [100.0, 105.0, 200.0],
            }
        ),
    )
    cb_fp = write_canon(
        "convert_bond_hist",
        "2026",
        pd.DataFrame(
            {
                "symbol": ["110001.SH"],
                "date": [date(2026, 12, 28)],
                "open": [0.0],
                "high": [0.0],
                "low": [0.0],
                "close": [102.0],
                "volume": [0.0],
                "amount": [0.0],
            }
        ),
    )
    fut_fp = write_canon(
        "commodity_futures_daily",
        "2026",
        pd.DataFrame(
            {
                "symbol": ["AU2706.SHF"],
                "date": [date(2026, 12, 28)],
                "open": [-1.0],
                "high": [0.0],
                "low": [0.0],
                "close": [780.0],
                "volume": [10.0],
            }
        ),
    )
    div_fp = write_canon(
        "dividend",
        "all",
        pd.DataFrame(
            {
                "symbol": ["000001.SZ"],
                "report_date": [date(2024, 6, 30)],
                "announce_date": [date(2024, 6, 1)],
                "ex_date": [date(2024, 7, 15)],
            }
        ),
    )

    # Dry run must report changes without modifying files
    dry = repair_fulla_hygiene.repair_lake(tmp_path, apply=False)
    assert dry["datasets"]["stock_valuation"]["totals"]["pub_date_backfilled"] == 1
    assert dry["datasets"]["shareholder"]["totals"]["pit_nullified"] == 1
    assert dry["datasets"]["shareholder"]["totals"]["duplicates_removed"] == 1
    assert dry["datasets"]["dividend"]["totals"]["pit_nullified"] == 1
    assert dry["datasets"]["convert_bond_hist"]["totals"]["ohl_nullified"] == 3
    assert dry["datasets"]["commodity_futures_daily"]["totals"]["ohl_nullified"] == 3
    assert pq.read_table(sv_fp).to_pandas()["pub_date"].isna().sum() == 1

    # Apply repairs
    applied = repair_fulla_hygiene.repair_lake(tmp_path, apply=True)
    assert applied["apply"] is True

    sv_after = pq.read_table(sv_fp).to_pandas()
    assert sv_after["pub_date"].isna().sum() == 0
    sh_after = pq.read_table(sh_fp).to_pandas()
    assert len(sh_after) == 2
    assert sh_after.loc[sh_after["symbol"] == "000001.SZ", "num_shareholders"].iloc[0] == 105.0
    assert pd.isna(sh_after.loc[sh_after["symbol"] == "000002.SZ", "pub_date"].iloc[0])
    div_after = pq.read_table(div_fp).to_pandas()
    assert pd.isna(div_after.loc[0, "announce_date"])
    for fp, table_name in ((cb_fp, "convert_bond_hist"), (fut_fp, "commodity_futures_daily")):
        df_after = pq.read_table(fp).to_pandas()
        assert np.isnan(df_after.loc[0, "open"])
        issues = check_frame_value_sanity(table_name, df_after)
        assert not any(i.severity == "critical" for i in issues), issues
