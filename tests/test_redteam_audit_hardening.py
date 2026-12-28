"""Red-team audit regression tests covering all 7 high-risk hardening areas (B1-B7)."""

from __future__ import annotations

import json
import logging
import os
import stat
from datetime import date
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
import pytest
from kernel_fixtures import TRADING_DAYS, publish_daily

from qdata.api import DataClient, DataQuery, ResultStatus, open_client
from qdata.catalog import Catalog
from qdata.cli import EXIT_OK, EXIT_USAGE
from qdata.cli import main as cli_main
from qdata.contracts import DEFAULT_CONTRACTS
from qdata.ingestion import IngestionService, IngestionStatus, RawArtifactStore
from qdata.ingestion.service import normalize_response
from qdata.providers import (
    FrameProvider,
    ProviderBinding,
    ProviderRegistry,
    ProviderRequest,
    SinaF10Provider,
    TencentQuoteProvider,
    TushareProvider,
    merge_sources,
)
from qdata.providers.akshare_option_stats import AkShareOptionStatsProvider
from qdata.providers.eastmoney import EastMoneyMarketProvider
from qdata.providers.tushare import (
    _normalize_block_trade,
    _normalize_dragon_tiger,
    _normalize_fina_indicator,
    _normalize_stk_limit,
    _normalize_stock_info,
    _pub_date_series,
)
from qdata.storage import (
    COMMIT_MARKER,
    CanonicalStore,
    normalize_root_path,
    write_text_atomic,
)
from qdata.storage._lock import FileLock
from qdata.transforms import apply_adjustment

# ----------------------------------------------------------------------- B1: Adjustment


def test_b1_adjustment_never_leaks_factor_across_instruments() -> None:
    """Missing factor on instrument A must never backfill from instrument B."""
    prices = pd.DataFrame(
        [
            {"symbol": "000001.SZ", "date": "2026-01-05", "close": 10.0},
            {"symbol": "000002.SZ", "date": "2026-01-05", "close": 20.0},
        ]
    )
    # 000001.SZ has an anchor factor on an earlier date (2.0) but no factor on 2026-01-05;
    # 000002.SZ has factor 5.0 on 2026-01-05. Chained .ffill().bfill() previously leaked 5.0 to 000001.SZ.
    factors = pd.DataFrame(
        [
            {"symbol": "000001.SZ", "date": "2026-01-02", "adj_factor": 2.0},
            {"symbol": "000002.SZ", "date": "2026-01-05", "adj_factor": 5.0},
        ]
    )
    adj, anchor = apply_adjustment(prices, factors, "qfq", anchor_date="2026-01-05")
    assert anchor == "2026-01-05"
    # 000001.SZ had no factor on 2026-01-05 -> ratio falls back to 1.0 (not 5.0 / 2.0 = 2.5!)
    row_a = adj.loc[adj["symbol"] == "000001.SZ", "close"].iloc[0]
    row_b = adj.loc[adj["symbol"] == "000002.SZ", "close"].iloc[0]
    assert row_a == pytest.approx(10.0)
    assert row_b == pytest.approx(20.0)


# ----------------------------------------------------------------------- B2: Schema & Merge


def test_b2_merge_sources_aligns_str_and_date_primary_keys() -> None:
    """Tushare (str date) + Tencent (datetime.date) must merge into 1 row without duplicating."""
    b_ts = ProviderBinding(
        source_id="tushare.daily",
        provider_family="tushare",
        upstream="tushare",
        endpoint="daily",
        dataset="stock_daily",
        role="authoritative",
        priority=10,
    )
    b_tc = ProviderBinding(
        source_id="tencent.daily",
        provider_family="tencent",
        upstream="tencent",
        endpoint="kline",
        dataset="stock_daily",
        role="supplement",
        priority=25,
    )
    df_ts = pd.DataFrame(
        [{"symbol": "000001.SZ", "date": "2026-01-02", "adjust": "none", "close": 10.0, "volume": np.nan}]
    )
    df_tc = pd.DataFrame(
        [{"symbol": "000001.SZ", "date": date(2026, 1, 2), "adjust": "none", "close": 10.0, "volume": 1000.0}]
    )
    merged = merge_sources([(b_ts, df_ts), (b_tc, df_tc)], ("symbol", "date", "adjust"))
    assert len(merged.data) == 1
    assert merged.data["date"].iloc[0] == "2026-01-02"
    assert merged.data["volume"].iloc[0] == pytest.approx(1000.0)
    assert not merged.conflicts


def test_b2_normalize_response_avoids_duplicate_columns_and_normalizes_types() -> None:
    contract = DEFAULT_CONTRACTS.get("stock_daily")
    binding = ProviderBinding(
        source_id="test.daily",
        provider_family="test",
        upstream="test",
        endpoint="daily",
        dataset="stock_daily",
        role="authoritative",
        priority=10,
        field_map={"trade_date": "date"},
    )
    raw = pd.DataFrame(
        [
            {
                "symbol": "000001.SZ",
                "date": date(2026, 1, 2),
                "trade_date": "2026-01-02",
                "open": "10.0",
                "high": "10.5",
                "low": "9.8",
                "close": "10.2",
                "pre_close": None,
                "adjust": "none",
            }
        ]
    )
    norm = normalize_response(raw, binding, contract)
    assert norm is not None
    assert not norm.columns.duplicated().any()
    assert norm["date"].iloc[0] == "2026-01-02"
    assert norm["pre_close"].dtype == np.float64


# ----------------------------------------------------------------------- B3: QDATA_ROOT & Read-only


def test_b3_qdata_root_rejects_empty_whitespace_and_regular_file(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.delenv("QDATA_ROOT", raising=False)
    monkeypatch.delenv("QDATA_MARKET_DATA_DIR", raising=False)

    for bad in ("", "   ", "\t\n"):
        with pytest.raises(ValueError, match="empty or whitespace"):
            normalize_root_path(bad)
        with pytest.raises(ValueError, match="empty or whitespace"):
            open_client(bad)
        with pytest.raises(ValueError, match="empty or whitespace"):
            DataClient(bad)
        with pytest.raises(ValueError, match="empty or whitespace"):
            Catalog(bad)
        with pytest.raises(ValueError, match="empty or whitespace"):
            IngestionService(bad)
        assert cli_main(["--root", bad, "datasets"]) == EXIT_USAGE

    regular_file = tmp_path / "not_a_dir.txt"
    regular_file.write_text("hello", encoding="utf-8")
    with pytest.raises(NotADirectoryError):
        open_client(regular_file)
    assert cli_main(["--root", str(regular_file), "status"]) == EXIT_USAGE


def test_b3_relative_nonexistent_and_readonly_root(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    # Relative path resolves deterministically without writing to CWD
    monkeypatch.chdir(tmp_path)
    missing_rel = Path("does_not_exist_lake")
    client = open_client(missing_rel)
    assert client.root == (tmp_path / "does_not_exist_lake").resolve()
    res = client.query(DataQuery(dataset="stock_daily"))
    assert res.status is ResultStatus.MISSING
    assert not missing_rel.exists()

    # Read-only directory: read succeeds, write fails fast with PermissionError (not 30s lock timeout)
    lake = tmp_path / "ro_lake"
    publish_daily(lake, days=TRADING_DAYS[:2])
    ro_root = lake
    locks_dir = ro_root / "locks"
    locks_dir.mkdir(exist_ok=True)
    if os.geteuid() != 0:
        lock_file = locks_dir / "catalog.lock"
        if lock_file.exists():
            os.chmod(lock_file, stat.S_IRUSR)
        os.chmod(locks_dir, stat.S_IRUSR | stat.S_IXUSR)
        try:
            ro_client = open_client(ro_root)
            ro_res = ro_client.query(DataQuery(dataset="stock_daily"))
            assert not ro_res.data.empty

            lock = FileLock(lock_file, timeout=5.0, allowed_base=ro_root)
            with pytest.raises(PermissionError):
                lock.acquire()
        finally:
            os.chmod(locks_dir, stat.S_IRWXU)
            if lock_file.exists():
                os.chmod(lock_file, stat.S_IRUSR | stat.S_IWUSR)


# ----------------------------------------------------------------------- B4: Atomic Disk Writes


def test_b4_atomic_writes_leave_no_tmp_and_preserve_target_on_crash(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    target = tmp_path / "state.json"
    write_text_atomic(target, '{"ok": true}\n')
    assert target.read_text(encoding="utf-8") == '{"ok": true}\n'
    assert not list(tmp_path.glob("*.tmp"))

    def boom(src: Any, dst: Any) -> None:
        raise OSError("simulated power loss")

    monkeypatch.setattr(os, "replace", boom)
    with pytest.raises(OSError, match="simulated power loss"):
        write_text_atomic(target, '{"corrupt": true}\n')
    assert target.read_text(encoding="utf-8") == '{"ok": true}\n'
    assert not list(tmp_path.glob("*.tmp"))

    # RawArtifactStore uses atomic gzip + manifest writes
    monkeypatch.undo()
    raw_store = RawArtifactStore(tmp_path)
    manifest = raw_store.capture(
        source_id="test.src",
        dataset="stock_daily",
        request_id="req1",
        response={"hello": "world"},
    )
    assert manifest["byte_size"] > 0
    assert not list((tmp_path / "raw").rglob("*.tmp"))


def test_b4_canonical_cross_device_fallback_writes_commit_marker_last(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    store = CanonicalStore(tmp_path)
    df = pd.DataFrame([{"symbol": "000001.SZ", "date": "2026-01-02", "close": 10.0}])

    orig_replace = os.replace

    def fail_dir_replace(src: Any, dst: Any) -> None:
        if Path(src).is_dir():
            raise OSError("EXDEV cross-device link")
        orig_replace(src, dst)

    monkeypatch.setattr(os, "replace", fail_dir_replace)
    rec = store.write_version("stock_daily", "2026-01-02", df, contract_version="1.0.0")
    final_dir = Path(rec["path"])
    assert store.is_complete(final_dir)
    assert (final_dir / COMMIT_MARKER).is_file()


# ----------------------------------------------------------------------- B5: Incremental Idempotency


def test_b5_non_trading_day_incremental_plan_is_empty_and_idempotent(tmp_path: Path) -> None:
    # TRADING_DAYS is 2025-01-02, 2025-01-03, 2025-01-06, 2025-01-07
    publish_daily(tmp_path, days=TRADING_DAYS)
    svc = IngestionService(tmp_path)
    # 2025-01-04..2025-01-05 is Saturday-Sunday inside the published trading_calendar span
    plan = svc.plan(["stock_daily"], start="2025-01-04", end="2025-01-05", mode="incremental")
    assert len(plan.tasks) == 0
    receipt = svc.run(plan)
    assert receipt.status is IngestionStatus.SUCCEEDED
    assert not receipt.failed


def test_b5_upstream_empty_does_not_overwrite_valid_history(tmp_path: Path) -> None:
    publish_daily(tmp_path, days=TRADING_DAYS[:2])
    before = open_client(tmp_path).query(DataQuery(dataset="stock_daily")).data
    assert len(before) > 0

    binding = ProviderBinding(
        source_id="empty.daily",
        provider_family="empty",
        upstream="empty",
        endpoint="daily",
        dataset="stock_daily",
        role="authoritative",
        priority=1,
    )
    reg = ProviderRegistry()
    reg.register(binding.source_id, FrameProvider(binding, pd.DataFrame()))
    svc = IngestionService(tmp_path, providers=reg)
    svc.register_bindings([binding])
    plan = svc.plan(["stock_daily"], start=TRADING_DAYS[0], end=TRADING_DAYS[0], mode="full")
    receipt = svc.run(plan)
    assert receipt.status is IngestionStatus.FAILED

    after = open_client(tmp_path).query(DataQuery(dataset="stock_daily")).data
    assert len(after) == len(before)


# ----------------------------------------------------------------------- B6: PIT & Provider Schema


def test_b6_tushare_pit_pub_date_and_nullable_schema() -> None:
    df = pd.DataFrame(
        {
            "f_ann_date": ["20260420", None, "", "   ", "None", "nan"],
            "ann_date": ["20260418", "20260419", "20260421", "20260422", "20260423", "20260424"],
        }
    )
    pub = _pub_date_series(df)
    assert pub.tolist() == [
        "2026-04-20",
        "2026-04-19",
        "2026-04-21",
        "2026-04-22",
        "2026-04-23",
        "2026-04-24",
    ]

    stk = _normalize_stk_limit(pd.DataFrame({"ts_code": ["000001.SZ"], "trade_date": ["20260102"]}))
    assert stk["limit_up_price"].dtype == np.float64
    assert stk["limit_down_price"].dtype == np.float64

    fi = _normalize_fina_indicator(
        pd.DataFrame(
            {
                "ts_code": ["000001.SZ"],
                "end_date": ["20251231"],
                "ann_date": ["20260320"],
                "dt_netprofit_yoy": [12.5],
            }
        )
    )
    assert fi["netprofit_cut_yoy"].iloc[0] == pytest.approx(12.5)

    dt = _normalize_dragon_tiger(
        pd.DataFrame({"ts_code": ["000001.SZ"], "trade_date": ["20260102"], "reason": [None]})
    )
    assert dt["reason"].iloc[0] is None

    bt = _normalize_block_trade(
        pd.DataFrame(
            {"ts_code": ["000001.SZ"], "trade_date": ["20260102"], "buyer": [None], "seller": [np.nan]}
        )
    )
    assert bt["buyer_broker"].iloc[0] is None
    assert bt["seller_broker"].iloc[0] is None

    si = _normalize_stock_info(
        pd.DataFrame({"ts_code": ["000001.SZ"], "name": ["平安银行"], "industry": [None]}),
        "2026-01-02",
    )
    assert si["industry"].iloc[0] is None

    opt = AkShareOptionStatsProvider._normalize_day(
        pd.DataFrame({"合约标的代码": [None, "510050"], "合约数量": ["10", "20"]}),
        "20260102",
    )
    assert pd.isna(opt["underlying_code"].iloc[0])
    assert opt["underlying_code"].iloc[1] == "510050"


def test_b6_tencent_sina_stock_daily_schema_parity_and_eastmoney_isolation() -> None:
    tc_payload = {"data": {"sz000001": {"day": [["2026-01-02", "10.0", "10.5", "10.8", "9.9", "100"]]}}}
    tc = TencentQuoteProvider(http_get=lambda url, params: (200, json.dumps(tc_payload).encode("utf-8")))
    tc_res = tc.fetch(
        ProviderRequest(
            dataset="stock_daily", instruments=("000001.SZ",), start="2026-01-02", end="2026-01-02"
        )
    )

    sn_payload = [
        {
            "day": "2026-01-02",
            "open": "10.0",
            "high": "10.8",
            "low": "9.9",
            "close": "10.5",
            "volume": "10000",
        }
    ]
    sn = SinaF10Provider(http_get=lambda url, params: (200, json.dumps(sn_payload).encode("utf-8")))
    sn_res = sn.fetch(
        ProviderRequest(
            dataset="stock_daily", instruments=("000001.SZ",), start="2026-01-02", end="2026-01-02"
        )
    )

    assert tc_res.data is not None and sn_res.data is not None
    assert set(tc_res.data.columns) == set(sn_res.data.columns)
    for col in ("open", "high", "low", "close", "pre_close", "change", "change_pct", "amplitude", "volume"):
        assert tc_res.data[col].dtype == np.float64
        assert sn_res.data[col].dtype == np.float64

    # EastMoneyMarketProvider isolates bad symbol and still populates adj_factor for valid ETF
    def fake_em_get(url: str, params: dict[str, Any] | None) -> tuple[int, bytes]:
        if params and params.get("fqt") == "2":
            return 200, json.dumps({"data": {"klines": []}}).encode("utf-8")
        return 200, json.dumps(
            {"data": {"klines": ["2026-01-02,4.0,4.1,4.2,3.9,1000,410000"]}}
        ).encode("utf-8")

    em = EastMoneyMarketProvider(http_get=fake_em_get)
    em_res = em.fetch(
        ProviderRequest(
            dataset="etf_hist", instruments=("BADSYM", "510300.SH"), start="2026-01-02", end="2026-01-02"
        )
    )
    assert em_res.error is None
    assert em_res.data is not None and len(em_res.data) == 1
    assert em_res.data["adj_factor"].iloc[0] == pytest.approx(1.0)
    assert "BADSYM" in em_res.metadata["failed_instruments"]


def test_b6_tushare_retry_recovers_from_transient_rate_limit() -> None:
    calls = {"n": 0}

    class FakePro:
        def daily(self, **kwargs: Any) -> pd.DataFrame:
            calls["n"] += 1
            if calls["n"] < 2:
                raise RuntimeError("rate limit exceeded")
            return pd.DataFrame(
                [
                    {
                        "ts_code": "000001.SZ",
                        "trade_date": "20260102",
                        "open": 10.0,
                        "high": 10.5,
                        "low": 9.9,
                        "close": 10.2,
                        "vol": 100.0,
                    }
                ]
            )

    provider = TushareProvider(
        pro_api=FakePro(), max_retries=3, retry_backoff_sec=0.0, sleep_fn=lambda _: None
    )
    resp = provider.fetch(ProviderRequest(dataset="stock_daily", start="2026-01-02", end="2026-01-02"))
    assert resp.error is None
    assert resp.data is not None and len(resp.data) == 1
    assert calls["n"] == 2


# ----------------------------------------------------------------------- B7: Exception Visibility


def test_b7_silent_exceptions_now_emit_warnings(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.WARNING)
    raw_dir = tmp_path / "raw" / "source=s" / "dataset=d" / "request_id=r"
    raw_dir.mkdir(parents=True)
    (raw_dir / "attempt=bad.manifest.json").write_text("{not valid json", encoding="utf-8")

    RawArtifactStore(tmp_path).gc()
    assert any("Skipping raw artifact manifest" in rec.message for rec in caplog.records)

    # Corrupt canonical parquet is logged on read_paths
    caplog.clear()
    store = CanonicalStore(tmp_path)
    bad_ver = store.version_dir("stock_daily", "2026-01-02", "v_corrupt")
    bad_ver.mkdir(parents=True)
    import hashlib

    bad_bytes = b"not a parquet"
    (bad_ver / "data.parquet").write_bytes(bad_bytes)
    (bad_ver / "provenance.json").write_text("{}", encoding="utf-8")
    (bad_ver / COMMIT_MARKER).write_text(hashlib.sha256(bad_bytes).hexdigest(), encoding="utf-8")
    res = store.read_paths([str(bad_ver)])
    assert res.missing
    assert any("Skipping unreadable canonical partition" in rec.message for rec in caplog.records)


def test_cli_smoke_read_write_roundtrip(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    publish_daily(tmp_path, days=TRADING_DAYS[:2])
    assert cli_main(["--root", str(tmp_path), "--json", "snapshots"]) == EXIT_OK
    snaps = json.loads(capsys.readouterr().out)
    assert snaps and snaps[0]["current"] is True

    assert (
        cli_main(
            [
                "--root",
                str(tmp_path),
                "--json",
                "query",
                "stock_daily",
                "--start",
                TRADING_DAYS[0],
                "--end",
                TRADING_DAYS[1],
            ]
        )
        == EXIT_OK
    )
    payload = json.loads(capsys.readouterr().out)
    assert payload["status"] == "COMPLETE"
    assert payload["rows"] > 0

    out_legacy = tmp_path / "legacy_view"
    assert (
        cli_main(
            [
                "--root",
                str(tmp_path),
                "--json",
                "export-legacy",
                "--out",
                str(out_legacy),
            ]
        )
        == EXIT_OK
    )
    exp = json.loads(capsys.readouterr().out)
    assert exp["exported_shards"] > 0

    assert cli_main(["--root", str(tmp_path), "--json", "catalog-rebuild"]) == EXIT_OK
    rebuilt = json.loads(capsys.readouterr().out)
    assert rebuilt["snapshots"] >= 1


def test_normalize_response_integer_dates_and_multi_alias_coalesce() -> None:
    from qdata.providers.merge import _normalize_pk_column
    from qdata.providers.spi import ProviderBinding

    # Integer YYYYMMDD dates must not be misparsed as epoch nanoseconds (1970-01-01).
    int_dates = pd.Series([20260102, 20260105], dtype="int64")
    assert _normalize_pk_column(int_dates).tolist() == ["2026-01-02", "2026-01-05"]

    contract = DEFAULT_CONTRACTS.get("stock_daily")
    binding = ProviderBinding(
        source_id="test_src",
        provider_family="test",
        upstream="test_up",
        endpoint="daily",
        dataset="stock_daily",
        role="authoritative",
        priority=1,
        field_map={"trade_dt": "date", "biz_dt": "date", "ts_code": "symbol"},
    )
    raw = pd.DataFrame(
        {
            "trade_dt": [20260102, None],
            "biz_dt": [20260102, 20260105],
            "ts_code": ["000001.SZ", "000002.SZ"],
            "close": [10.0, 20.0],
        }
    )
    norm = normalize_response(raw, binding, contract)
    assert norm is not None
    assert list(norm.columns).count("date") == 1
    assert norm["date"].tolist() == ["2026-01-02", "2026-01-05"]

