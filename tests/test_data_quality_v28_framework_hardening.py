"""Comprehensive framework-level & adversarial regression tests for qdata data_quality v2.8."""

from __future__ import annotations

from datetime import date, datetime

import pandas as pd
import pyarrow.parquet as pq
import pytest

from qdata.data_quality.audit import Issue, TableAudit, audit_partition, fix_partition
from qdata.data_quality.contract_guard import ContractViolationError, assert_table_contract
from qdata.data_quality.freshness import get_freshness
from qdata.quality.gates import contract_gate, publish_gate
from qdata.schemas import TABLES


def test_gates_block_empty_frame_and_complete_wipeout():
    """contract_gate must block 0-row frames by default; publish_gate must block 100% wipeout."""
    empty_df = pd.DataFrame(columns=["symbol", "date", "close"])
    prev_df = pd.DataFrame({"symbol": ["000001.SZ"], "date": ["2026-12-18"], "close": [10.0]})

    cg = contract_gate(empty_df, required=("symbol", "date"), primary_key=("symbol", "date"))
    assert cg.passed is False
    assert any("empty" in r for r in cg.reasons)

    cg_allow = contract_gate(
        empty_df, required=("symbol", "date"), primary_key=("symbol", "date"), allow_empty=True
    )
    assert cg_allow.passed is True

    pg = publish_gate(empty_df, prev_df, max_row_change=1.0)
    assert pg.passed is False
    assert any("wipeout" in r for r in pg.reasons)


def test_table_audit_status_never_marks_non_fixable_as_fixed():
    """TableAudit.status must return ISSUES when all issues are non-fixable (never vacuous FIXED)."""
    a = TableAudit(
        table="stock_daily",
        issues=[Issue("stock_daily", "2026", "unreadable", "high", "corrupt", fixable=False)],
    )
    assert a.status == "ISSUES"

    b = TableAudit(
        table="stock_daily",
        issues=[
            Issue("stock_daily", "2026", "date_type", "medium", "drift", fixable=True, fix_applied=True),
            Issue("stock_daily", "2026", "stale_data", "medium", "stale", fixable=False),
        ],
    )
    assert b.status == "ISSUES"

    c = TableAudit(
        table="stock_daily",
        issues=[Issue("stock_daily", "2026", "date_type", "medium", "drift", fixable=True, fix_applied=True)],
    )
    assert c.status == "FIXED"


def test_ohlcv_and_all_nan_and_dividend_dup_caught_by_contract_guard():
    """contract_guard must reject OHLCV high<low, close<=0, all-NaN close, and dividend implemented PK dups."""
    spec = TABLES.get("stock_daily")
    base_row = {col: 10.0 for col in spec.schema}
    base_row.update({"symbol": "000001.SZ", "date": date(2026, 12, 18), "open": 10.0, "high": 9.0, "low": 11.0, "close": 10.0, "volume": 100.0, "amount": 1000.0})
    with pytest.raises(ContractViolationError, match="high < low"):
        assert_table_contract("stock_daily", pd.DataFrame([base_row]))

    nan_row = dict(base_row, high=11.0, low=9.0, close=float("nan"))
    with pytest.raises(ContractViolationError, match="100% NaN"):
        assert_table_contract("stock_daily", pd.DataFrame([nan_row]))

    div_spec = TABLES.get("dividend")
    drow = {col: None for col in div_spec.schema}
    drow.update({"symbol": "000001.SZ", "ex_date": date(2026, 6, 1), "div_proc": "实施"})
    with pytest.raises(ContractViolationError, match="duplicate primary keys"):
        assert_table_contract("dividend", pd.DataFrame([drow, drow]))


def test_audit_catches_string_date_snappy_pk_dup_and_coarse_staleness(tmp_path):
    """audit_partition must catch string date, non-ZSTD compression, PK duplicate, OHLCV anomaly, and coarse staleness."""
    meta = TABLES.get("stock_daily")
    ppath = tmp_path / "daily" / "stock_daily" / "2020.parquet"
    ppath.parent.mkdir(parents=True)
    row = {col: 10.0 for col in meta.schema}
    row.update({"symbol": "000001.SZ", "date": "2020-01-02", "open": 10.0, "high": 8.0, "low": 9.0, "close": -1.0, "volume": 100.0, "amount": 1000.0})
    df = pd.DataFrame([row, row])
    df.to_parquet(ppath, index=False, compression="snappy")

    issues = audit_partition("stock_daily", meta, "2020", ppath, datetime(2026, 12, 20), is_first=False, is_latest=True)
    checks = {i.check for i in issues}
    assert "date_type" in checks
    assert "non_zstd_compression" in checks
    assert "duplicate_primary_key" in checks
    assert "ohlcv_high_lt_low" in checks
    assert "ohlcv_non_positive_close" in checks
    assert "stale_data" in checks


def test_fix_partition_fixes_string_dates_and_safe_symbol_and_recompresses_zstd(tmp_path):
    """fix_partition must convert string dates to date32, handle unparseable symbols safely, and rewrite ZSTD."""
    meta = TABLES.get("stock_daily")
    ppath = tmp_path / "daily" / "stock_daily" / "2026.parquet"
    ppath.parent.mkdir(parents=True)
    row = {col: 10.0 for col in meta.schema}
    row.update({"symbol": "99SAQ2.SH", "date": "2026-12-18", "open": 10.0, "high": 11.0, "low": 9.0, "close": 10.5, "volume": 100.0, "amount": 1000.0})
    df = pd.DataFrame([row])
    df.to_parquet(ppath, index=False, compression="snappy")

    issues = audit_partition("stock_daily", meta, "2026", ppath, datetime(2026, 12, 20), is_first=True, is_latest=True)
    audit_log: list[dict] = []
    n_fixed = fix_partition(issues, "stock_daily", "2026", ppath, audit_log)
    assert n_fixed >= 1

    pf = pq.ParquetFile(ppath)
    assert str(pf.schema_arrow.field("date").type).startswith("date32")
    assert pf.metadata.row_group(0).column(0).compression.upper() == "ZSTD"


def test_freshness_timestamp_and_single_file_and_natural_sort(tmp_path):
    """get_freshness must not crash on Timestamp dates, support single-file macro/meta, and naturally sort 2026_2 < 2026_12."""
    tdir = tmp_path / "daily" / "stock_daily"
    tdir.mkdir(parents=True)
    pd.DataFrame({"date": [pd.Timestamp("2026-02-15")]}).to_parquet(tdir / "2026_2.parquet")
    pd.DataFrame({"date": [pd.Timestamp("2026-12-18")]}).to_parquet(tdir / "2026_12.parquet")
    info = get_freshness(tdir, "daily")
    assert info.latest_date == "2026-12-18"
    assert info.status != "empty"

    mfile = tmp_path / "macro" / "cpi_data.parquet"
    mfile.parent.mkdir(parents=True)
    pd.DataFrame({"date": [pd.Timestamp("2026-11-01")], "cpi": [100.2]}).to_parquet(mfile)
    minfo = get_freshness(mfile, "macro")
    assert minfo.latest_date == "2026-11-01"


def test_five_layer_discovery_and_score_freshness(tmp_path, monkeypatch):
    """discover_lake_tables and score_freshness must cover all 5 layers (daily/quarterly/event/macro/meta)."""
    import qdata.core.config as qcfg
    from qdata.data_quality._layout import discover_lake_tables
    from qdata.data_quality.scoring_rules import score_freshness

    monkeypatch.setattr(qcfg, "MARKET_DATA_DIR", tmp_path)
    for layer, tbl, fname in [
        ("daily", "stock_daily", "2026.parquet"),
        ("quarterly", "financial_income", "2026.parquet"),
        ("event", "dividend", "2026.parquet"),
    ]:
        d = tmp_path / layer / tbl
        d.mkdir(parents=True)
        col = "report_date" if layer == "quarterly" else "date"
        pd.DataFrame({col: [date(2026, 12, 18)]}).to_parquet(d / fname)
    for layer, fname in [("macro", "cpi_data.parquet"), ("meta", "stock_list.parquet")]:
        d = tmp_path / layer
        d.mkdir(parents=True)
        pd.DataFrame({"date": [date(2026, 12, 18)]}).to_parquet(d / fname)

    found = discover_lake_tables(tmp_path)
    assert len(found) == 5
    sf = score_freshness()
    assert len(sf["latest_dates"]) == 5


def test_layout_natural_sort_hive_and_internal_exclusion(tmp_path):
    """_layout must sort Hive partitions chronologically and ignore _locks/_rollback/_tmp/cloud conflict copies."""
    from qdata.data_quality._layout import discover_lake_tables, list_table_parquet_files

    daily = tmp_path / "daily"
    (daily / "_locks").mkdir(parents=True)
    (daily / "_rollback_backup").mkdir(parents=True)
    tdir = daily / "stock_daily"
    for d in ("2026-12-18", "2026-01-02", "2026-06-15"):
        p = tdir / f"date={d}"
        p.mkdir(parents=True)
        pd.DataFrame({"symbol": ["000001.SZ"], "date": [d]}).to_parquet(p / "data.parquet")

    tables = discover_lake_tables(tmp_path)
    assert [t[1] for t in tables] == ["stock_daily"]

    files = list_table_parquet_files(tdir)
    assert [f.parent.name for f in files] == [
        "date=2026-01-02",
        "date=2026-06-15",
        "date=2026-12-18",
    ]


def test_inventory_covers_all_5_layers_and_coarse_dates_and_corrupt(tmp_path):
    """inventory.build_inventory must scan all 5 layers, extract coarse dates, and flag corrupt files."""
    from qdata.data_quality.inventory import build_inventory, to_dataframe, to_markdown

    (tmp_path / "daily" / "stock_daily").mkdir(parents=True)
    pd.DataFrame({"symbol": ["000001.SZ"], "date": [date(2020, 1, 2)]}).to_parquet(
        tmp_path / "daily" / "stock_daily" / "2020.parquet"
    )
    (tmp_path / "daily" / "bad_table").mkdir(parents=True)
    (tmp_path / "daily" / "bad_table" / "2026.parquet").write_bytes(b"corrupt")
    (tmp_path / "macro").mkdir(parents=True)
    pd.DataFrame({"date": [date(2026, 11, 1)], "cpi": [100.2]}).to_parquet(
        tmp_path / "macro" / "cpi_data.parquet"
    )
    (tmp_path / "meta").mkdir(parents=True)
    pd.DataFrame({"symbol": ["000001.SZ"], "name": ["平安银行"]}).to_parquet(
        tmp_path / "meta" / "stock_list.parquet"
    )

    inv = build_inventory(root=tmp_path)
    assert "stock_daily" in inv["daily"]
    assert inv["daily"]["stock_daily"]["first_date"] == "2020-01-02"
    assert inv["daily"]["stock_daily"]["last_date"] == "2020-01-02"
    assert "cpi_data" in inv["macro"]
    assert "stock_list" in inv["meta"]
    assert any(a["table"] == "bad_table" and "corrupt" in a["issue"] for a in inv["anomalies"])
    assert any(a["table"] == "stock_daily" and "stale" in a["issue"] for a in inv["anomalies"])
    md = to_markdown(inv)
    assert "Macro" in md and "Meta" in md
    df = to_dataframe(inv)
    assert set(df["layer"]) >= {"daily", "macro", "meta"}


def test_coverage_and_recent_range_support_coarse_shards(tmp_path):
    """coverage.check_table and recent_range.verify_recent_range must work on coarse year-sharded tables."""
    from qdata.data_quality.coverage import ALL_TABLES, check_table
    from qdata.data_quality.recent_range import verify_recent_range

    sd_dir = tmp_path / "daily" / "stock_daily"
    sv_dir = tmp_path / "daily" / "stock_valuation"
    sd_dir.mkdir(parents=True)
    sv_dir.mkdir(parents=True)

    pd.DataFrame(
        {
            "symbol": ["000001.SZ", "000002.SZ"],
            "date": [date(2026, 12, 18), date(2026, 12, 18)],
            "open": [10.0, 20.0],
            "high": [11.0, 21.0],
            "low": [9.5, 19.5],
            "close": [10.5, 20.5],
            "volume": [1000.0, 2000.0],
            "amount": [10500.0, 41000.0],
        }
    ).to_parquet(sd_dir / "2026.parquet")
    pd.DataFrame(
        {
            "symbol": ["000001.SZ", "000002.SZ"],
            "date": [date(2026, 12, 18), date(2026, 12, 18)],
            "pe_ttm": [8.5, 12.0],
            "pb_ratio": [0.9, 1.2],
            "market_cap": [2e10, 1.5e10],
            "circulating_market_cap": [1.8e10, 1.4e10],
        }
    ).to_parquet(sv_dir / "2026.parquet")

    path, cols, min_cov = ALL_TABLES["stock_valuation"]
    res_cov = check_table("stock_valuation", path, cols, min_cov, base_dir=tmp_path)
    assert res_cov["status"] == "PASS"
    assert res_cov["rows"] == 2

    rr = verify_recent_range(
        "2026-12-18",
        "2026-12-18",
        source_root=tmp_path / "no_cal",
        market_root=tmp_path,
    )
    assert rr["daily_join"]["all_dates_exact"] is True
    assert rr["structurally_usable"] is True


def test_score_completeness_handles_empty_parquet_and_all_5_layers(tmp_path, monkeypatch):
    """score_completeness must not crash with ZeroDivisionError on 0-row parquet and must cover event/macro."""
    import qdata.core.config as qcfg
    from qdata.data_quality.scoring_rules import score_completeness

    monkeypatch.setattr(qcfg, "MARKET_DATA_DIR", tmp_path)
    (tmp_path / "daily" / "empty_tbl").mkdir(parents=True)
    pd.DataFrame({"symbol": pd.Series(dtype="object"), "date": pd.Series(dtype="object")}).to_parquet(
        tmp_path / "daily" / "empty_tbl" / "2026.parquet"
    )
    (tmp_path / "event" / "dividend").mkdir(parents=True)
    pd.DataFrame({"symbol": ["000001.SZ"], "ex_date": [date(2026, 6, 1)]}).to_parquet(
        tmp_path / "event" / "dividend" / "2026.parquet"
    )
    (tmp_path / "macro").mkdir(parents=True)
    pd.DataFrame({"date": [date(2026, 11, 1)], "cpi": [100.1]}).to_parquet(
        tmp_path / "macro" / "cpi_data.parquet"
    )

    res = score_completeness()
    assert "empty_tbl" in res["tables"]
    assert "dividend" in res["tables"]
    assert res["tables"]["dividend"]["type"] == "event"
    assert "cpi_data" in res["tables"]
    assert res["tables"]["cpi_data"]["type"] == "macro"


def test_consistency_method_alias_and_spot_check_coarse(tmp_path, monkeypatch):
    """consistency must accept both stock_daily and get_stock_daily; spot_check must read coarse shards."""
    import qdata.core.config as qcfg
    from qdata.data_quality import consistency, spot_check

    monkeypatch.setattr(consistency, "fetch_from_sources", lambda *a, **kw: {})
    out = consistency.check_historical_consistency(
        ["000001.SZ"], ["tushare"], method="get_stock_daily", anchor_dates=["2024-01-02"]
    )
    assert "error" not in out

    monkeypatch.setattr(qcfg, "MARKET_DATA_DIR", tmp_path)
    sd = tmp_path / "daily" / "stock_daily"
    sd.mkdir(parents=True)
    pd.DataFrame({"symbol": ["000001.SZ", "000002.SZ"], "date": [date(2026, 12, 18)] * 2}).to_parquet(
        sd / "2026.parquet"
    )
    monkeypatch.setattr(spot_check, "get_index_constituents", lambda idx, dt: ["000001.SZ", "000002.SZ"])
    sc = spot_check.spot_check_index_coverage("000300.SH", "2026-12-18")
    assert any("全部 2 只成分股" in a for a in sc["anomalies"])


# ---------------------------------------------------------------------------
# Pass 3 Adversarial Regression Tests (Cross-Source, Ledger, Scan, Trust, Scoring)
# ---------------------------------------------------------------------------


def test_comparator_discrepancy_field_is_str_and_cross_dtype_merge():
    from qdata.data_quality.comparator import ComparisonConfig, compare_sources
    from qdata.data_quality.sources import FetchResult

    df_a = pd.DataFrame({
        "date": ["2026-12-18"],
        "open": [10.0], "high": [11.0], "low": [9.5], "close": [10.5],
        "volume": [1000.0], "amount": [10500.0],
    })
    df_b = pd.DataFrame({
        "trade_date": [pd.Timestamp("2026-12-18")],
        "open": [10.0], "high": [11.0], "low": [9.5], "close": [12.5],  # discrepancy!
        "volume": [1000.0], "amount": [10500.0],
    })
    summary = compare_sources(
        {"src_a": FetchResult("src_a", df_a), "src_b": FetchResult("src_b", df_b)},
        ComparisonConfig.for_stock_daily(),
        symbol="000001.SZ",
    )
    assert summary.comparable is True
    assert summary.failed_checks == 1
    assert len(summary.discrepancies) > 0
    for d in summary.discrepancies:
        assert isinstance(d.field, str), f"Expected str field, got {type(d.field)}"
        assert isinstance(d.field_label, str)
    bad = [d for d in summary.discrepancies if not d.within_tolerance]
    assert bad[0].field == "close"


def test_sources_fetch_handles_empty_df_and_empty_source_list(monkeypatch):
    from qdata.data_quality import sources as src_mod

    assert src_mod.fetch_from_sources([], "get_stock_daily", "000001.SZ") == {}

    class _EmptyDS:
        def is_available(self):
            return True

        def get_stock_daily(self, *args, **kwargs):
            return pd.DataFrame()

    monkeypatch.setattr(src_mod, "create_source", lambda name: _EmptyDS())
    res = src_mod.fetch_from_sources(["dummy"], "get_stock_daily", "000001.SZ")
    assert "dummy" in res
    assert res["dummy"].error == "Empty result"
    assert isinstance(res["dummy"].data, pd.DataFrame) and res["dummy"].data.empty


def test_quality_ledger_gate_catches_absent_cols_and_empty_frame():
    from qdata.quality.ledger import QualityLedger

    ledger = QualityLedger(catalog=None)  # type: ignore[arg-type]
    ok_empty, m_empty = ledger.gate(
        dataset="stock_daily",
        frame=pd.DataFrame(columns=["symbol", "date", "close"]),
        required=("close",),
        primary_key=("symbol", "date"),
    )
    assert ok_empty is False
    assert m_empty["rows"] == 0

    ok_absent, m_absent = ledger.gate(
        dataset="stock_daily",
        frame=pd.DataFrame({"symbol": ["000001.SZ"]}),
        required=("close",),
        primary_key=("symbol", "date"),
    )
    assert ok_absent is False
    assert m_absent["absent_required"] == ["close"]
    assert m_absent["absent_primary_key"] == ["date"]


def test_trust_matrix_penalizes_disagreeing_source(monkeypatch):
    from qdata.data_quality import trust as trust_mod
    from qdata.data_quality.sources import FetchResult

    good_df = pd.DataFrame({
        "date": ["2026-12-18"], "open": [10.0], "high": [11.0],
        "low": [9.5], "close": [10.5], "volume": [1000.0], "amount": [10500.0],
    })
    bad_df = pd.DataFrame({
        "date": ["2026-12-18"], "open": [99.0], "high": [100.0],
        "low": [90.0], "close": [95.0], "volume": [99999.0], "amount": [999999.0],
    })

    monkeypatch.setattr(trust_mod, "available_sources", lambda: ["good1", "good2", "bad"])
    monkeypatch.setattr(trust_mod, "TRUST_DATA_TYPES", ["stock_daily"])
    monkeypatch.setattr(
        trust_mod,
        "fetch_from_sources",
        lambda sources, method, sym, **kw: {
            "good1": FetchResult("good1", good_df, elapsed=0.1),
            "good2": FetchResult("good2", good_df, elapsed=0.1),
            "bad": FetchResult("bad", bad_df, elapsed=0.2),
        },
    )
    matrix = trust_mod.generate_trust_matrix(test_symbols={"stock_daily": ["000001.SZ"]})
    scores = matrix["stock_daily"]["scores"]
    assert scores["bad"]["score"] == 0.0
    assert scores["bad"]["failed"] > 0
    assert scores["good1"]["score"] > scores["bad"]["score"]
    assert scores["bad"]["avg_response_ms"] > 0


def test_scan_table_supports_all_five_layers_and_coarse_latest_only(tmp_path, monkeypatch):
    import duckdb
    import qdata.core.config as qcfg
    from qdata.data_quality.scan import scan_table

    monkeypatch.setattr(qcfg, "MARKET_DATA_DIR", tmp_path)
    (tmp_path / "macro").mkdir(parents=True)
    pd.DataFrame({"date": ["2026-12-18"], "rate": [2.5]}).to_parquet(
        tmp_path / "macro" / "macro_shibor.parquet", index=False
    )
    (tmp_path / "daily" / "stock_daily").mkdir(parents=True)
    pd.DataFrame({"date": ["2025-12-31"], "close": [10.0]}).to_parquet(
        tmp_path / "daily" / "stock_daily" / "2025.parquet", index=False
    )
    pd.DataFrame({"date": ["2026-12-18"], "close": [12.0]}).to_parquet(
        tmp_path / "daily" / "stock_daily" / "2026.parquet", index=False
    )

    con = duckdb.connect(":memory:")
    try:
        r_macro = scan_table(con, "macro_shibor", "macro")
        assert "error" not in r_macro
        assert r_macro["rows"] == 1

        r_latest = scan_table(con, "stock_daily", "daily", latest_only=True)
        assert "error" not in r_latest
        assert r_latest["rows"] == 1
        assert r_latest["partition"] == "2026"
    finally:
        con.close()


def test_future_date_flagged_in_freshness_and_scoring(tmp_path, monkeypatch):
    import qdata.core.config as qcfg
    from qdata.data_quality.freshness import get_freshness
    from qdata.data_quality.scoring_rules import score_freshness

    monkeypatch.setattr(qcfg, "MARKET_DATA_DIR", tmp_path)
    tdir = tmp_path / "daily" / "stock_daily"
    tdir.mkdir(parents=True)
    pd.DataFrame({"date": ["2099-01-01"], "close": [10.0]}).to_parquet(
        tdir / "2099.parquet", index=False
    )

    info = get_freshness(tdir, layer="daily")
    assert info.status == "future_date"
    assert info.score == 0.0

    sf = score_freshness()
    assert "stock_daily" in sf["future_dated_tables"]
    assert sf["score"] == 0.0


def test_score_completeness_excludes_empty_tables_and_tracks_corrupt(tmp_path, monkeypatch):
    import qdata.core.config as qcfg
    from qdata.data_quality.scoring_rules import _board_limit_threshold, score_completeness

    monkeypatch.setattr(qcfg, "MARKET_DATA_DIR", tmp_path)
    (tmp_path / "meta").mkdir(parents=True)
    pd.DataFrame(columns=["symbol", "name"]).to_parquet(
        tmp_path / "meta" / "stock_basic.parquet", index=False
    )
    (tmp_path / "daily" / "stock_daily").mkdir(parents=True)
    (tmp_path / "daily" / "stock_daily" / "bad.parquet").write_bytes(b"corrupt")

    res = score_completeness()
    assert res["coverage"] == 0.0  # empty stock_basic must NOT count as covered
    assert len(res["tables"]["stock_daily"]["corrupt_files"]) == 1
    assert _board_limit_threshold("830001.BJ") == 0.305
    assert _board_limit_threshold("300750.SZ") == 0.205
    assert _board_limit_threshold("600519.SH") == 0.20


def test_report_md_and_score_bar_handle_zero_valid_and_nan(tmp_path):
    from qdata.data_quality.comparator import ComparisonConfig, ComparisonSummary
    from qdata.data_quality.report import write_report_to_md
    from qdata.data_quality.scoring_utils import _score_bar

    empty_summary = ComparisonSummary(
        config=ComparisonConfig.for_stock_daily(),
        symbol="000001.SZ",
        source_results={},
        not_comparable_reason="no sources",
    )
    out = tmp_path / "report.md"
    write_report_to_md([empty_summary], str(out))
    content = out.read_text(encoding="utf-8")
    assert "100.00%" not in content
    assert "N/A" in content

    assert isinstance(_score_bar(float("nan")), str)
    assert isinstance(_score_bar(-0.5), str)
    assert isinstance(_score_bar(1.5), str)


def test_value_rules_catches_ohlcv_envelope_and_inf():
    from qdata.data_quality.value_rules import check_frame_value_sanity

    bad_df = pd.DataFrame({
        "open": [0.0, 10.0],
        "high": [10.0, 11.0],
        "low": [9.0, 9.5],
        "close": [12.0, float("inf")],  # close > high AND inf
        "volume": [100.0, 100.0],
    })
    codes = {i.code for i in check_frame_value_sanity("stock_daily", bad_df)}
    assert "ohlcv_non_positive_open" in codes
    assert "ohlcv_close_outside_range" in codes
    assert "infinite_close" in codes


def test_recent_range_merges_overlapping_shards_and_catches_cross_shard_dup(tmp_path, monkeypatch):
    from qdata.data_quality import recent_range as rr

    monkeypatch.setattr(rr, "MARKET_DATA_DIR", tmp_path)
    tdir = tmp_path / "daily" / "stock_daily"
    tdir.mkdir(parents=True)
    df1 = pd.DataFrame({
        "symbol": ["000001.SZ"], "date": ["2026-12-18"], "adjust": ["raw"],
        "open": [10.0], "high": [11.0], "low": [9.5], "close": [10.5], "volume": [100.0], "amount": [1050.0],
    })
    df1.to_parquet(tdir / "2026_part1.parquet", index=False)
    df1.to_parquet(tdir / "2026_part2.parquet", index=False)

    res = rr._scan_table("stock_daily", "2026-12-18", "2026-12-18", ["2026-12-18"])
    assert res["rows"] == 2
    assert res["duplicate_primary_key"] == 1 and res["structurally_usable"] is False


# ---------------------------------------------------------------------------
# Pass 4 Adversarial Regression Tests (Write-Time quality_gate & verify hints)
# ---------------------------------------------------------------------------


def test_quality_gate_row_count_guard_does_not_poison_baseline(tmp_path):
    from qdata.core.store.quality_gate import check_row_count_guard

    bpath = tmp_path / "baselines.json"
    # Seed 5 normal writes of ~5000 rows
    for _ in range(5):
        assert check_row_count_guard(5000, "stock_daily", "2026-12-18", baseline_path=bpath) is None

    # Repeat 6 truncated writes of 14 rows — every single one MUST still be flagged (baseline NOT poisoned!)
    for _ in range(6):
        issue = check_row_count_guard(14, "stock_daily", "2026-12-18", baseline_path=bpath)
        assert issue is not None
        assert issue.check == "row_count_drop"


def test_quality_gate_catches_missing_pk_col_inf_ohlc_and_wanyuan_market_cap():
    from qdata.core.store.quality_gate import check_quality

    df = pd.DataFrame({
        "date": ["2026-12-18", "2026-12-19"],
        "open": [10.0, 10.0],
        "high": [11.0, float("inf")],
        "low": [9.5, 9.5],
        "close": [10.5, 10.5],
        "market_cap": [2.36e7, 1.80e7],  # 万元 instead of 元!
    })
    rep = check_quality(df, "stock_valuation", primary_key=["symbol", "date"])
    checks = {i.check for i in rep.issues}
    assert "pk_missing_column" in checks
    assert "infinite_price" in checks
    assert "unit_suspect" in checks
    assert rep.has_critical is True


def test_verify_cache_source_type_hints_resolve_cleanly():
    import typing
    from qdata.data_quality.verify import CacheSource

    hints = typing.get_type_hints(CacheSource.__init__)
    assert "cache_dir" in hints


# ---------------------------------------------------------------------------
# Pass 5 Adversarial Regression Tests (gates PK/partition/value_rules, normalize)
# ---------------------------------------------------------------------------


def test_gates_catch_missing_pk_missing_partition_and_value_rules():
    from qdata.quality.gates import contract_gate, dataset_gate

    df_no_pk = pd.DataFrame({"close": [10.0]})
    cg = contract_gate(df_no_pk, required=("close",), primary_key=("symbol", "date"))
    assert cg.passed is False
    assert any("missing primary key column" in r for r in cg.reasons)

    dg = dataset_gate(df_no_pk, partition_field="date")
    assert dg.passed is False
    assert any("missing partition column" in r for r in dg.reasons)

    bad_ohlcv = pd.DataFrame({
        "symbol": ["000001.SZ"], "date": ["2026-12-18"],
        "open": [10.0], "high": [9.0], "low": [11.0], "close": [10.0],
        "volume": [100.0],
    })
    cg_val = contract_gate(
        bad_ohlcv, required=("symbol", "date"), primary_key=("symbol", "date"), table="stock_daily"
    )
    assert cg_val.passed is False
    assert any("ohlcv_high_lt_low" in r for r in cg_val.reasons)


def test_normalize_validate_data_quality_handles_string_numeric_safely():
    from qdata.core.store.normalize import _validate_data_quality

    df = pd.DataFrame({
        "open": ["10.0", "--"], "high": ["11.0", "bad"], "low": ["9.5", "9.0"],
        "close": ["10.5", "10.0"], "volume": ["1000", "N/A"],
        "amount": ["10500", "bad"], "market_cap": ["2.36e7", "bad"],
    })
    out = _validate_data_quality(df, schema={"pe_ttm": "float64"})
    assert len(out) == 2
