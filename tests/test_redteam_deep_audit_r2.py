"""Minimal reproduction regression tests for Round-2 deep red-team audit (N1-N9)."""

from __future__ import annotations

import json
import logging
from datetime import date, datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import numpy as np
import pandas as pd
import pytest

from qdata.api.coverage import CoverageResolver
from qdata.api.models import DataQuery, _as_datetime
from qdata.api.publication import publication
from qdata.catalog import Catalog
from qdata.export.etf_bundle import (
    _copy_file_atomic,
    _parse_date,
    sync_macro_datasets_to_bundle,
    sync_orthogonal_datasets_to_bundle,
    update_etf_pit_bundle,
)
from qdata.migration.compare import _mismatch, _normalize, read_legacy
from qdata.providers.daily_refresh import AksharePCRSource, TushareDailySource
from qdata.providers.spi import ProviderRequest, ProviderResponse
from qdata.providers.tushare_etf import TushareETFProvider, TushareHTTPClient
from qdata.storage import CanonicalStore


# ---------------------------------------------------------------------------
# N1: CoverageResolver.trading_days must not let null fetch_date outrank dates
# ---------------------------------------------------------------------------
def test_n1_coverage_trading_days_ignores_null_fetch_date(tmp_path: Path) -> None:
    store = CanonicalStore(tmp_path)
    catalog = Catalog(tmp_path)
    cal_df = pd.DataFrame(
        {
            "date": ["2026-01-05", "2026-01-06", "2026-01-07"],
            "is_trading_day": [True, True, True],
            # Previously, None stringified to "None" > "2026-01-06", dropping all valid rows.
            "fetch_date": ["2026-01-06", "2026-01-06", None],
        }
    )
    ver = store.write_version("trading_calendar", "all", cal_df)
    sid = catalog.create_snapshot(
        [
            {
                "dataset": "trading_calendar",
                "partition_value": "all",
                "version_id": ver["version_id"],
                "path": ver["path"],
            }
        ]
    )
    resolver = CoverageResolver(catalog, store)
    days = resolver.trading_days(sid)
    assert days == ("2026-01-05", "2026-01-06")


# ---------------------------------------------------------------------------
# N2: TushareDailySource industry_pit deterministic sort & AksharePCRSource dtypes
# ---------------------------------------------------------------------------
def test_n2_daily_refresh_industry_pit_picks_latest_in_date_deterministically() -> None:
    class FakePro:
        def index_classify(self, *, src: str) -> pd.DataFrame:
            return pd.DataFrame(
                [
                    {"index_code": "801010.SI", "level": "L1"},
                    {"index_code": "801020.SI", "level": "L1"},
                ]
            )

        def index_member_all(self, *, l1_code: str, is_new: str) -> pd.DataFrame:
            # Deliberately put the NEWER industry BEFORE the OLDER industry in concat order.
            if l1_code == "801010.SI" and is_new == "Y":
                return pd.DataFrame(
                    [
                        {
                            "ts_code": "000001.SZ",
                            "l1_code": "801010.SI",
                            "in_date": "20250601",
                            "out_date": None,
                        }
                    ]
                )
            if l1_code == "801020.SI" and is_new == "N":
                return pd.DataFrame(
                    [
                        {
                            "ts_code": "000001.SZ",
                            "l1_code": "801020.SI",
                            "in_date": "20200101",
                            "out_date": "20250601",
                        }
                    ]
                )
            return pd.DataFrame()

    src = TushareDailySource(pro=FakePro())
    out = src.fetch("industry_pit", "2025-06-01")
    assert len(out) == 1
    assert out.iloc[0]["l1_code"] == "801010.SI"


def test_n2_daily_refresh_akshare_pcr_null_and_missing_cols(monkeypatch: pytest.MonkeyPatch) -> None:
    fake_raw = pd.DataFrame({"合约标的代码": ["510050", None], "合约标的名称": ["50ETF", None]})
    fake_ak = SimpleNamespace(option_daily_stats_sse=lambda date: fake_raw)
    monkeypatch.setitem(__import__("sys").modules, "akshare", fake_ak)

    out = AksharePCRSource().fetch("option_pcr", "2026-01-05")
    assert out["option_symbol"].tolist() == ["510050", ""]
    assert out["option_name"].tolist() == ["50ETF", ""]
    assert out["pcr_volume"].dtype == np.float64
    assert out["total_volume"].dtype == np.float64


# ---------------------------------------------------------------------------
# N3: DataQuery tz-aware comparison & _as_datetime Z/YYYYMMDD support
# ---------------------------------------------------------------------------
def test_n3_data_query_tz_aware_and_compact_dates() -> None:
    # 2026-01-05T00:00:00+08:00 == 2026-01-04T16:00:00Z, which is BEFORE 2026-01-04T20:00:00Z.
    q = DataQuery(
        dataset="daily_bars",
        start="2026-01-05T00:00:00+08:00",
        end="2026-01-04T20:00:00Z",
    )
    assert q.dataset == "daily_bars"
    assert _as_datetime("20260105") == datetime(2026, 1, 5, 0, 0)
    assert _as_datetime("2026-01-05T00:00:00Z") == datetime(2026, 1, 5, 0, 0, tzinfo=timezone.utc)

    with pytest.raises(ValueError, match="start must not be after end"):
        DataQuery(
            dataset="daily_bars",
            start="2026-01-05T06:00:00+08:00",  # 2026-01-04T22:00:00Z
            end="2026-01-04T20:00:00Z",
        )


# ---------------------------------------------------------------------------
# N4: publication() resolves relative paths, rejects blank root, strips snapshot
# ---------------------------------------------------------------------------
def test_n4_publication_root_and_snapshot_boundaries(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    with pytest.raises(ValueError, match="non-empty"):
        publication("   ")

    snap_dir = tmp_path / "snapshots"
    snap_dir.mkdir(parents=True)
    (tmp_path / "market_data").mkdir()
    sid = "snap_20260105"
    (snap_dir / "CURRENT").write_text(f"{sid}\n", encoding="utf-8")
    (snap_dir / f"{sid}.json").write_text(
        json.dumps({"snapshot_id": sid, "status": "COMMITTED", "partitions": [{"dataset": "a"}]}),
        encoding="utf-8",
    )

    monkeypatch.chdir(tmp_path)
    # Relative Path("market_data") must resolve to tmp_path/snapshots/snap_20260105.json, not fail.
    resolved = publication(Path("market_data"), snapshot="  latest  ")
    assert resolved == (snap_dir / f"{sid}.json").resolve()

    with pytest.raises(ValueError, match="Invalid qdata snapshot id"):
        publication(tmp_path, snapshot="   ")


# ---------------------------------------------------------------------------
# N5: etf_bundle atomic copy, _parse_date(datetime), and idempotent sync merge
# ---------------------------------------------------------------------------
def test_n5_etf_bundle_parse_date_and_atomic_copy(tmp_path: Path) -> None:
    assert _parse_date(datetime(2026, 1, 5, 15, 0, 0)) == date(2026, 1, 5)
    assert type(_parse_date(datetime(2026, 1, 5, 15, 0, 0))) is date

    src = tmp_path / "src.bin"
    dst = tmp_path / "sub" / "dst.bin"
    src.write_bytes(b"parquet-payload")
    _copy_file_atomic(src, dst)
    assert dst.read_bytes() == b"parquet-payload"
    assert not list(dst.parent.glob(".*.tmp"))


def test_n5_etf_bundle_sync_macro_and_orthogonal_preserve_history(tmp_path: Path) -> None:
    # Seed existing history for 2025-01-02 with an earlier known_at
    prior_ts = pd.Timestamp("2025-01-03 08:00:00+08:00")
    pd.DataFrame(
        {"trade_date": ["2025-01-02"], "usdcny": [7.20], "known_at": [prior_ts]}
    ).to_parquet(tmp_path / "macro_fx_usdcny.parquet", index=False)
    pd.DataFrame(
        {
            "trade_date": ["2025-01-02"],
            "security_code": ["510300.SH"],
            "fd_share": [1000.0],
            "known_at": [prior_ts],
        }
    ).to_parquet(tmp_path / "etf_share_flow.parquet", index=False)

    class StubMacro:
        def fetch(self, req: ProviderRequest) -> ProviderResponse:
            if req.dataset == "currency_exchange_rate":
                return ProviderResponse(
                    data=pd.DataFrame({"date": [date(2025, 1, 3)], "usd_cny": [7.25]})
                )
            return ProviderResponse(data=pd.DataFrame())

    class StubTushare:
        def fetch(self, req: ProviderRequest) -> ProviderResponse:
            if req.dataset == "etf_share_flow":
                return ProviderResponse(
                    data=pd.DataFrame(
                        {
                            "date": [date(2025, 1, 3)],
                            "etf_code": ["510300.SH"],
                            "fd_share": [1050.0],
                        }
                    )
                )
            return ProviderResponse(data=pd.DataFrame())

    sync_macro_datasets_to_bundle(
        tmp_path,
        fx_only=True,
        refresh_manifest=False,
        macro_provider=StubMacro(),  # type: ignore[arg-type]
    )
    fx_after = pd.read_parquet(tmp_path / "macro_fx_usdcny.parquet")
    assert fx_after["trade_date"].tolist() == ["2025-01-02", "2025-01-03"]

    sync_orthogonal_datasets_to_bundle(
        tmp_path,
        codes=["510300.SH"],
        skip_options=True,
        refresh_manifest=False,
        tushare_provider=StubTushare(),  # type: ignore[arg-type]
    )
    sf_after = pd.read_parquet(tmp_path / "etf_share_flow.parquet")
    assert sf_after["trade_date"].tolist() == ["2025-01-02", "2025-01-03"]


def test_n5_update_etf_pit_bundle_carries_optional_atomically(tmp_path: Path) -> None:
    prev = tmp_path / "bundle_2026-01-05"
    prev.mkdir()
    pd.DataFrame(
        [
            {
                "security_code": "510300.SH",
                "listing_date": "2012-05-28",
                "asset_type": "etf",
                "sleeve": "equity",
                "tracking_index_id": "000300.SH",
                "clone_group_id": "510300.SH",
            }
        ]
    ).to_parquet(prev / "instrument_master.parquet", index=False)
    pd.DataFrame(
        [
            {
                "trade_date": "2026-01-05",
                "security_code": "510300.SH",
                "open": 4.0,
                "high": 4.1,
                "low": 3.9,
                "close": 4.05,
                "volume": 100.0,
                "amount": 405.0,
                "adj_factor": 1.0,
                "known_at": pd.Timestamp("2026-01-05 15:00:00+08:00"),
            }
        ]
    ).to_parquet(prev / "etf_market_daily.parquet", index=False)
    pd.DataFrame({"trade_date": ["2026-01-05"], "usdcny": [7.2]}).to_parquet(
        prev / "macro_fx_usdcny.parquet", index=False
    )

    class EmptyProvider:
        def fetch(self, req: ProviderRequest) -> ProviderResponse:
            return ProviderResponse(data=pd.DataFrame())

    dest = update_etf_pit_bundle(
        prev,
        tmp_path,
        "2026-01-06",
        tencent_provider=EmptyProvider(),  # type: ignore[arg-type]
        eastmoney_provider=EmptyProvider(),  # type: ignore[arg-type]
    )
    assert (dest / "macro_fx_usdcny.parquet").is_file()
    assert not list(dest.glob(".*.tmp"))


# ---------------------------------------------------------------------------
# N6: TushareETFProvider PK dedup, safe missing name col, and HTTP retry
# ---------------------------------------------------------------------------
def test_n6_tushare_etf_dedup_and_http_retry(monkeypatch: pytest.MonkeyPatch) -> None:
    def fake_post(url: str, payload: dict[str, Any]) -> tuple[int, bytes]:
        api = payload["api_name"]
        if api == "fund_daily":
            body = {
                "code": 0,
                "data": {
                    "fields": ["trade_date", "open", "high", "low", "close", "vol", "amount"],
                    "items": [
                        ["20260105", 4.0, 4.1, 3.9, 4.0, 10.0, 40.0],
                        ["20260105", 4.0, 4.1, 3.9, 4.05, 11.0, 44.0],
                    ],
                },
            }
            return 200, json.dumps(body).encode("utf-8")
        if api == "index_dailybasic":
            body = {
                "code": 0,
                "data": {
                    "fields": ["trade_date", "pe", "pe_ttm", "pb"],
                    "items": [
                        ["20260105", 12.0, 12.1, 1.4],
                        ["20260105", 12.2, 12.3, 1.45],
                    ],
                },
            }
            return 200, json.dumps(body).encode("utf-8")
        return 200, json.dumps({"code": 0, "data": {"fields": [], "items": []}}).encode("utf-8")

    client = TushareHTTPClient(token="dummy", pause=0.0, http_post=fake_post)
    prov = TushareETFProvider(client=client)

    etf_res = prov.fetch(
        ProviderRequest(dataset="etf_hist", instruments=("510300.SH", "510300.SH"), start=date(2026, 1, 5))
    )
    assert etf_res.data is not None and len(etf_res.data) == 1
    assert float(etf_res.data.iloc[0]["close"]) == pytest.approx(4.05)

    iv_res = prov.fetch(
        ProviderRequest(
            dataset="index_valuation", instruments=("000300.SH", "000300.SH"), start=date(2026, 1, 5)
        )
    )
    assert iv_res.data is not None and len(iv_res.data) == 1
    assert float(iv_res.data.iloc[0]["pe_ttm"]) == pytest.approx(12.3)

    # Retry test on transient 429
    calls = {"n": 0}

    class FakeResp:
        def __init__(self, status_code: int, payload: dict[str, Any]) -> None:
            self.status_code = status_code
            self._payload = payload

        def raise_for_status(self) -> None:
            if self.status_code >= 400:
                raise RuntimeError(f"HTTP {self.status_code}")

        def json(self) -> dict[str, Any]:
            return self._payload

    def fake_requests_post(*args: Any, **kwargs: Any) -> FakeResp:
        calls["n"] += 1
        if calls["n"] == 1:
            return FakeResp(429, {})
        return FakeResp(0 if False else 200, {"code": 0, "data": {"fields": ["a"], "items": [[1]]}})

    monkeypatch.setattr("qdata.providers.tushare_etf.requests.post", fake_requests_post)
    monkeypatch.setattr("qdata.providers.tushare_etf.time.sleep", lambda _s: None)
    retry_client = TushareHTTPClient(token="dummy", pause=0.0, max_retries=3)
    df = retry_client.query("fund_daily")
    assert calls["n"] == 2
    assert len(df) == 1


# ---------------------------------------------------------------------------
# N7: migration/compare.py logs corrupt parquet, handles inf without RuntimeWarning, preserves nulls
# ---------------------------------------------------------------------------
def test_n7_compare_logs_corrupt_and_handles_inf_and_null_keys(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    bad_pq = tmp_path / "daily_bars_bad.parquet"
    bad_pq.write_bytes(b"not a parquet")
    with caplog.at_level(logging.WARNING, logger="qdata.migration.compare"):
        df = read_legacy(tmp_path, "daily_bars")
    assert df.empty
    assert any("Skipping unreadable legacy parquet" in rec.message for rec in caplog.records)

    # _mismatch must not emit RuntimeWarning on +/-inf
    lhs = pd.Series([np.inf, np.inf, -np.inf, 1.0])
    rhs = pd.Series([np.inf, -np.inf, 1.0, 1.0])
    bad = _mismatch(lhs, rhs, tolerance=1e-9)
    assert bad.tolist() == [False, True, True, False]

    # _normalize must not turn NaN keys into literal "nan"
    norm = _normalize(pd.DataFrame({"symbol": ["000001.SZ", None, np.nan], "v": [1, 2, 3]}), ["symbol"])
    assert "nan" not in set(norm["symbol"].dropna().tolist())
    assert "None" not in set(norm["symbol"].dropna().tolist())


# ---------------------------------------------------------------------------
# N8 & N9: CanonicalStore atomic metadata write & Catalog.resolve_snapshot whitespace
# ---------------------------------------------------------------------------
def test_n8_n9_canonical_store_and_catalog_resolve_snapshot(tmp_path: Path) -> None:
    store = CanonicalStore(tmp_path)
    catalog = Catalog(tmp_path)
    ver = store.write_version(
        "daily_bars", "2026-01-05", pd.DataFrame({"symbol": ["000001.SZ"], "close": [10.0]})
    )
    assert (Path(ver["path"]) / "provenance.json").is_file()
    assert (Path(ver["path"]) / "_COMMITTED").is_file()
    assert not list(Path(ver["path"]).glob(".*.tmp"))

    sid = catalog.create_snapshot(
        [
            {
                "dataset": "daily_bars",
                "partition_value": "2026-01-05",
                "version_id": ver["version_id"],
                "path": ver["path"],
            }
        ]
    )
    assert catalog.resolve_snapshot("  latest  ") == sid
    assert catalog.resolve_snapshot(f"  {sid}  ") == sid
    assert catalog.resolve_snapshot("   ") is None
