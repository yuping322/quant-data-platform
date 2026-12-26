"""Unit tests for scripts/backfill_upstream_gaps.py and 5 newly registered schemas."""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

import pandas as pd
import pytest

from qdata.contracts.registry import DEFAULT_CONTRACTS
from qdata.providers.spi import ProviderResponse
from qdata.schemas import TABLES

_REPO_ROOT = Path(__file__).resolve().parents[1]
_SCRIPT_PATH = _REPO_ROOT / "scripts" / "backfill_upstream_gaps.py"


def _load_module(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


backfill = _load_module("backfill_upstream_gaps", _SCRIPT_PATH)


def test_all_five_new_schemas_and_all_backfill_specs_registered() -> None:
    new_five = {
        "option_list",
        "option_daily",
        "option_stats",
        "chip_distribution",
        "broker_recommend",
    }
    all_tables = set(TABLES.list_all().keys())
    assert new_five.issubset(all_tables)
    for name in new_five:
        assert DEFAULT_CONTRACTS.get_or_none(name) is not None

    missing = [s.table for s in backfill.BACKFILL_SPECS if s.table not in all_tables]
    assert not missing, f"Backfill specs missing from TABLES: {missing}"


def test_backfill_akshare_table_append_and_dedup(tmp_path: Path) -> None:
    class FakeProvider:
        def __init__(self, rows: list[dict]) -> None:
            self._rows = rows

        def fetch(self, _req):
            return ProviderResponse(data=pd.DataFrame(self._rows))

    spec = next(s for s in backfill.BACKFILL_SPECS if s.table == "bond_yield")
    md = tmp_path / "market_data"

    r1 = backfill.backfill_akshare_table(
        spec,
        md,
        start_date="2026-12-24",
        end_date="2026-12-25",
        macro_provider=FakeProvider([{"date": "2026-12-24", "cn_10y": 1.71}]),
    )
    assert r1["status"] == "ok"
    assert r1["rows"] == 1

    r2 = backfill.backfill_akshare_table(
        spec,
        md,
        start_date="2026-12-24",
        end_date="2026-12-25",
        macro_provider=FakeProvider(
            [
                {"date": "2026-12-24", "cn_10y": 1.72},
                {"date": "2026-12-25", "cn_10y": 1.70},
            ]
        ),
    )
    assert r2["status"] == "ok"
    assert r2["rows"] == 2
    saved = pd.read_parquet(md / spec.storage_relpath)
    assert list(saved["date"]) == ["2026-12-24", "2026-12-25"]
    assert pytest.approx(saved["cn_10y"].iloc[0]) == 1.72


def test_backfill_tushare_skips_cleanly_without_token(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    for var in ("QDATA_TUSHARE_TOKEN", "TUSHARE_TOKEN", "ANALYSIS_TUSHARE_TOKEN"):
        monkeypatch.delenv(var, raising=False)
    spec = next(s for s in backfill.BACKFILL_SPECS if s.table == "industry")
    res = backfill.backfill_tushare_table(
        spec, tmp_path / "market_data", start_date="2026-12-01", end_date="2026-12-25"
    )
    assert res["status"] == "skipped_no_token"


def test_cli_list_and_dry_run(capsys: pytest.CaptureFixture[str]) -> None:
    assert backfill.main(["--list-tables"]) == 0
    out1 = capsys.readouterr().out
    assert "bond_yield" in out1
    assert "option_daily" in out1

    assert backfill.main(["--tier", "p0", "--source", "akshare", "--dry-run"]) == 0
    out2 = capsys.readouterr().out
    assert "bond_yield" in out2
    assert "option_stats" in out2
    assert "industry" not in out2


def test_all_tushare_backfill_specs_have_executable_handlers(tmp_path: Path) -> None:
    from qdata.data_download.fetcher import DataFetcher
    from qdata.providers.registry import legacy_bindings

    fetcher = DataFetcher(base_dir=str(tmp_path / "market_data"))
    missing = [
        s.table
        for s in backfill.BACKFILL_SPECS
        if s.source == "tushare"
        and s.table != "etf_nav_premium"
        and fetcher._get_handler(s.table) is None
    ]
    assert not missing, f"Tushare backfill tables missing DataFetcher handlers: {missing}"

    opt_daily_ids = [b.source_id for b in legacy_bindings() if b.dataset == "option_daily"]
    assert "legacy.router.get_option_hist" in opt_daily_ids


def test_data_fetcher_returns_false_for_unknown_table(tmp_path: Path) -> None:
    from qdata.data_download.fetcher import DataFetcher

    fetcher = DataFetcher(base_dir=str(tmp_path / "market_data"))
    ok = fetcher.fetch(
        symbols=["000001.SZ"],
        start_date="2026-12-24",
        end_date="2026-12-25",
        tables=["nonexistent_table_xyz"],
    )
    assert ok is False
    assert fetcher._fetch_failures.get("nonexistent_table_xyz") == "no_handler"


def test_backfill_etf_nav_premium_routes_via_provider(tmp_path: Path) -> None:
    class FakeETFProv:
        def fetch(self, _req):
            return ProviderResponse(
                data=pd.DataFrame(
                    [
                        {
                            "etf_code": "510300.SH",
                            "date": "2026-12-25",
                            "unit_nav": 4.12,
                            "accum_nav": 4.55,
                            "close": 4.13,
                            "premium_rate": 0.0024,
                        }
                    ]
                )
            )

    spec = next(s for s in backfill.BACKFILL_SPECS if s.table == "etf_nav_premium")
    md = tmp_path / "market_data"
    res = backfill.backfill_tushare_table(
        spec,
        md,
        start_date="2026-12-24",
        end_date="2026-12-25",
        etf_provider=FakeETFProv(),
    )
    assert res["status"] == "ok"
    assert res["rows"] == 1
    assert (md / spec.storage_relpath).exists()
