"""Unit tests for v2.6 P0 + P2 hardening fixes."""
from __future__ import annotations

import datetime as dt
from pathlib import Path
from unittest.mock import MagicMock, patch

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq


def test_parquet_list_coarse_files_supports_flat_macro_file(tmp_path):
    from qdata.core.store.parquet import PartitionManager

    macro_dir = tmp_path / "macro"
    macro_dir.mkdir(parents=True)
    p = macro_dir / "cpi_data.parquet"
    pd.DataFrame({"date": [dt.date(2026, 1, 31)], "cpi_yoy": [0.8], "_source": ["tushare"]}).to_parquet(
        p, index=False, compression="zstd"
    )
    pm = PartitionManager(tmp_path)
    files = pm.list_coarse_files("cpi_data", "macro")
    assert files == [p]


def test_doctor_parse_error_does_not_report_healthy():
    from qdata.data_quality import doctor

    with patch.object(doctor, "_run_subcmd", return_value=(1, "", "cli failed")):
        rep = doctor.collect_report(max_lag_hours=48)
    assert rep.verdict == "DEGRADED"
    assert rep.exit_code == 1
    assert rep.schema_check.warning == 1
    assert rep.schema_check.extra.get("parse_error") is True
    assert "cli failed" in rep.schema_check.extra.get("stderr_tail", "")


def test_session_cache_preload_index_daily_prefers_index_code():
    from qdata.data.session_cache import SessionDataSource as SessionCache

    sc = SessionCache.__new__(SessionCache)
    sc._engine = MagicMock()
    sc._ds = MagicMock()
    sc._index_daily = {}
    sc._engine.batch_load.return_value = pd.DataFrame(
        {"index_code": ["000300.SH"], "date": [dt.date(2026, 12, 18)], "close": [4000.0]}
    )
    sc._preload_index_daily("2026-12-01", "2026-12-18")
    call_kwargs = sc._engine.batch_load.call_args.kwargs
    assert call_kwargs["symbol_col"] == "index_code"
    assert call_kwargs["columns"] == ["index_code", "date", "close"]


def test_audit_tables_scans_single_file_macro_table(tmp_path, monkeypatch):
    from qdata.core.store.manager import StoreManager
    from qdata.data_quality import audit as dq_audit
    from qdata.schemas import TABLES

    macro_dir = tmp_path / "macro"
    macro_dir.mkdir(parents=True)
    p = macro_dir / "cpi_data.parquet"
    table = pa.table({
        "date": pa.array([dt.date(2026, 1, 31)], type=pa.date32()),
        "cpi_yoy": pa.array([0.8], type=pa.float64()),
        "cpi_mom": pa.array([0.3], type=pa.float64()),
        "cpi_level": pa.array([100.8], type=pa.float64()),
        "_source": pa.array(["tushare"], type=pa.string()),
    })
    pq.write_table(table, p, compression="zstd")

    monkeypatch.setattr(dq_audit, "_store", StoreManager(tmp_path, table_registry=TABLES))
    audits, _ = dq_audit.audit_tables(["cpi_data"], do_fix=False)
    assert len(audits) == 1
    assert audits[0].skipped is False
    assert audits[0].partitions_scanned == 1
    assert audits[0].issues == []


def test_scoring_core_generate_quality_report_offline(tmp_path, monkeypatch):
    from qdata.data_quality import scoring_core as sc

    monkeypatch.setattr(sc, "score_completeness", lambda: {"score": 0.8, "coverage": 0.8, "date_score": 0.8})
    monkeypatch.setattr(sc, "score_freshness", lambda: {"score": 0.9, "latest_dates": {}, "days_ago": {}})
    # Ensure online scorers are never invoked in offline=True mode
    def _fail_online(*_a, **_kw):
        raise AssertionError("called online")

    monkeypatch.setattr(sc, "score_accuracy", _fail_online)
    monkeypatch.setattr(sc, "score_consistency", _fail_online)
    monkeypatch.setattr(sc, "score_availability", _fail_online)

    report_md = sc.generate_quality_report(samples=5, output_dir=str(tmp_path), offline=True)
    assert "数据质量评分卡报告" in Path(report_md).read_text(encoding="utf-8")
    assert len(list(tmp_path.glob("data_quality_score_*.md"))) == 1
