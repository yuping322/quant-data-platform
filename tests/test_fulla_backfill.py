"""Tests for historical FullA backfill, PIT industry, allow_replace snapshots, and workflow safety."""

from __future__ import annotations

import json
import subprocess
from datetime import date
from pathlib import Path
from typing import Any

import pandas as pd
import pytest
import yaml

from qdata.api import DataQuery, ResultStatus, open_client
from qdata.contracts import DEFAULT_CONTRACTS
from scripts import fulla_backfill as bf
from scripts import fulla_coverage as cov
from scripts import fulla_news_views as news_views
from scripts import fulla_snapshot as snap

WORKFLOW_PATH = Path(__file__).parents[1] / ".github" / "workflows" / "fulla-backfill.yml"


class FakeBackfillClient:
    """Offline TushareBackfillClient substitute recording calls per API."""

    def __init__(self, responses: dict[str, Any]) -> None:
        self._responses = responses
        self.calls: list[tuple[str, dict[str, Any]]] = []

    def call(self, api: str, **kwargs: Any) -> pd.DataFrame:
        self.calls.append((api, dict(kwargs)))
        val = self._responses.get(api)
        if callable(val):
            return val(**kwargs)
        return val.copy() if isinstance(val, pd.DataFrame) else pd.DataFrame()

    def pages(self, api: str, **kwargs: Any) -> pd.DataFrame:
        return self.call(api, **kwargs)


def test_industry_contract_backfill_and_news_views_pit(tmp_path: Path) -> None:
    contract = DEFAULT_CONTRACTS.get("industry")
    for field_name in ("in_date", "out_date", "is_new"):
        assert field_name in contract.field_names
        assert contract.field(field_name).description

    source = tmp_path / "market_data"
    (source / "meta").mkdir(parents=True)
    # Existing static snapshot without in_date/out_date.
    pd.DataFrame(
        {
            "symbol": ["000001.SZ"],
            "industry_l1": ["银行"],
            "industry_l2": ["股份制银行"],
            "industry_l3": ["股份制银行Ⅲ"],
            "source": ["SW"],
            "fetch_date": [date(2026, 12, 28)],
        }
    ).to_parquet(source / "meta/industry.parquet")

    def member_resp(*, l1_code: str, is_new: str, **_: Any) -> pd.DataFrame:
        if l1_code == "801780.SI" and is_new == "Y":
            return pd.DataFrame(
                {
                    "ts_code": ["000001.SZ"],
                    "l1_name": ["银行"],
                    "l2_name": ["股份制银行"],
                    "l3_name": ["股份制银行Ⅲ"],
                    "in_date": ["20200101"],
                    "out_date": [None],
                }
            )
        if l1_code == "801790.SI" and is_new == "N":
            return pd.DataFrame(
                {
                    "ts_code": ["000001.SZ"],
                    "l1_name": ["非银金融"],
                    "l2_name": ["多元金融"],
                    "l3_name": ["多元金融Ⅲ"],
                    "in_date": ["20150101"],
                    "out_date": ["20200101"],
                }
            )
        return pd.DataFrame()

    client = FakeBackfillClient(
        {
            "index_classify": pd.DataFrame({"index_code": ["801780.SI", "801790.SI"]}),
            "index_member_all": member_resp,
        }
    )
    res = bf.backfill_industry(source, client, observed=date(2026, 12, 28))
    assert res["status"] == "ok"
    assert res["rows_before"] == 1
    assert res["rows_after"] == 2
    assert res["non_null_pct"]["in_date"] == 100.0
    assert "meta/industry.parquet" in res["replaced_files"]

    # fulla_news_views._industries must resolve PIT membership 1:1 without duplicate-key errors.
    daily_news = pd.DataFrame(
        {
            "symbol": ["000001.SZ", "000001.SZ"],
            "date": ["2018-06-01", "2025-06-01"],
            "sentiment_mean": [0.2, 0.5],
            "news_volume": [3, 5],
        }
    )
    ind_view = news_views._industries(source, daily_news).set_index("date")
    assert ind_view.loc["2018-06-01", "industry"] == "非银金融"
    assert ind_view.loc["2025-06-01", "industry"] == "银行"


def test_backfill_fina_indicator_and_financial_balance_enrich_without_dropping(tmp_path: Path) -> None:
    source = tmp_path / "market_data"
    (source / "quarterly/fina_indicator").mkdir(parents=True)
    (source / "quarterly/financial_balance").mkdir(parents=True)

    pd.DataFrame(
        {
            "symbol": ["000001.SZ", "000001.SZ"],
            "report_date": [date(2024, 12, 31), date(2024, 12, 31)],
            "pub_date": [date(2025, 3, 20), date(2025, 4, 10)],
            "roe": [10.5, 11.0],
        }
    ).to_parquet(source / "quarterly/fina_indicator/2024.parquet")

    pd.DataFrame(
        {
            "symbol": ["000001.SZ"],
            "report_date": [date(2024, 12, 31)],
            "pub_date": [date(2025, 3, 20)],
            "report_type": ["1"],
            "total_assets": [1000.0],
            "bonds_payable": [None],
        }
    ).to_parquet(source / "quarterly/financial_balance/2024.parquet")

    client = FakeBackfillClient(
        {
            "fina_indicator_vip": pd.DataFrame(
                {
                    "ts_code": ["000001.SZ", "000002.SZ"],
                    "end_date": ["20241231", "20241231"],
                    "ann_date": ["20250410", "20250325"],
                    "roe": [99.0, 8.0],  # Must NOT overwrite existing non-null roe on 000001.SZ.
                    "roe_waa": [12.3, 8.1],
                    "dt_eps": [1.45, 0.9],
                    "profit_dedt": [500.0, 200.0],
                    "ocf_to_profit": [110.0, 95.0],
                    "assets_turn": [0.7, 0.5],
                    "ar_turn": [5.0, 4.0],
                    "inv_turn": [3.0, 2.0],
                }
            ),
            "balancesheet_vip": pd.DataFrame(
                {
                    "ts_code": ["000001.SZ"],
                    "end_date": ["20241231"],
                    "ann_date": ["20250320"],
                    "report_type": ["1"],
                    "total_assets": [9999.0],  # Must NOT overwrite existing non-null total_assets.
                    "bond_payable": [250.0],
                }
            ),
        }
    )

    fi_res = bf.backfill_fina_indicator(
        source, client, start_year=2024, end_year=2024, observed=date(2026, 12, 28)
    )
    assert fi_res["rows_before"] == 2
    assert fi_res["rows_after"] == 3  # Keeps both revisions of 000001.SZ + adds 000002.SZ.
    fi = cov.read(source, "fina_indicator")
    s1 = fi.loc[fi["symbol"] == "000001.SZ"].sort_values("pub_date")
    assert s1["roe"].tolist() == pytest.approx([10.5, 11.0])
    assert s1["roe_waa"].tolist() == pytest.approx([12.3, 12.3])
    assert s1["dt_eps"].tolist() == pytest.approx([1.45, 1.45])
    assert s1["profit_dedt"].tolist() == pytest.approx([500.0, 500.0])
    assert s1["ocf_to_profit"].tolist() == pytest.approx([110.0, 110.0])

    fb_res = bf.backfill_financial_balance(
        source, client, start_year=2024, end_year=2024, observed=date(2026, 12, 28)
    )
    assert fb_res["rows_before"] == 1
    assert fb_res["rows_after"] == 1
    assert fb_res["non_null_pct"]["bonds_payable"] == 100.0
    fb = cov.read(source, "financial_balance")
    assert fb["total_assets"].iloc[0] == pytest.approx(1000.0)
    assert fb["bonds_payable"].iloc[0] == pytest.approx(250.0)


def test_backfill_shareholder_changes_and_pledge_single_pass(tmp_path: Path) -> None:
    source = tmp_path / "market_data"
    (source / "event/shareholder_changes").mkdir(parents=True)
    (source / "event/equity_pledge").mkdir(parents=True)
    (source / "event/stock_pledge_detail").mkdir(parents=True)

    # Seed old broken unsigned shareholder_changes shard.
    pd.DataFrame(
        {
            "symbol": ["000001.SZ"],
            "announce_date": [date(2026, 12, 20)],
            "shareholder": ["高管甲"],
            "change_shares": [1000.0],
        }
    ).to_parquet(source / "event/shareholder_changes/old.parquet")

    client = FakeBackfillClient(
        {
            "stk_holdertrade": pd.DataFrame(
                {
                    "ts_code": ["000001.SZ", "000002.SZ"],
                    "ann_date": ["20261220", "20261221"],
                    "holder_name": ["高管甲", "股东乙"],
                    "in_de": ["DE", "IN"],
                    "change_vol": [1000.0, 2000.0],
                    "avg_price": [12.5, 9.8],
                }
            ),
            "pledge_detail": pd.DataFrame(
                {
                    "ts_code": ["000001.SZ"],
                    "ann_date": ["20261220"],
                    "holder_name": ["股东A"],
                    "pledgor": ["券商B"],
                    "pledge_amount": [50.0],
                    "pledged_amount": [100.0],
                    "p_total_ratio": [25.0],
                    "h_total_ratio": [40.0],
                    "is_release": ["N"],
                    "end_date": ["20271220"],
                }
            ),
        }
    )

    sc_res = bf.backfill_shareholder_changes(
        source, client, start_year=2026, end_year=2026, observed=date(2026, 12, 28)
    )
    assert sc_res["negative_rows"] == 1
    assert sc_res["positive_rows"] == 1
    sc = cov.read(source, "shareholder_changes").set_index("shareholder")
    assert sc.loc["高管甲", "change_shares"] == pytest.approx(-1000.0)
    assert sc.loc["高管甲", "direction"] == "DE"
    assert sc.loc["高管甲", "avg_price"] == pytest.approx(12.5)
    assert sc.loc["股东乙", "change_shares"] == pytest.approx(2000.0)

    pl_res = bf.backfill_pledge(
        source,
        client,
        targets=("equity_pledge", "stock_pledge_detail"),
        start_year=2026,
        end_year=2026,
        observed=date(2026, 12, 28),
    )
    assert len(pl_res) == 2
    pledge_calls = [c for c in client.calls if c[0] == "pledge_detail"]
    expected_chunks = len(bf.date_chunks(date(2026, 1, 1), date(2026, 12, 28), 60))
    assert len(pledge_calls) == expected_chunks  # Single pass feeds both tables!
    ep = cov.read(source, "equity_pledge").iloc[0]
    sd = cov.read(source, "stock_pledge_detail").iloc[0]
    assert ep["pledge_ratio"] == pytest.approx(0.25)
    assert ep["total_pledge_ratio"] == pytest.approx(0.40)
    assert ep["is_release"] == "N"
    assert sd["total_shares_pledged"] == pytest.approx(1_000_000.0)
    assert sd["release_date"] == date(2027, 12, 20)


@pytest.mark.parametrize("bulk_supported", [True, False])
def test_backfill_audit_opinion_bulk_and_fallback(tmp_path: Path, bulk_supported: bool) -> None:
    source = tmp_path / "market_data"
    (source / "meta").mkdir(parents=True)
    pd.DataFrame({"symbol": ["000001.SZ", "000002.SZ"]}).to_parquet(source / "meta/stock_info.parquet")

    def audit_resp(**kwargs: Any) -> pd.DataFrame:
        if "period" in kwargs and not bulk_supported:
            raise ValueError("ts_code is required")
        return pd.DataFrame(
            {
                "ts_code": ["000001.SZ", "000001.SZ"],
                "end_date": ["20241231", "20251231"],
                "ann_date": ["20250420", "20270420"],  # 2nd row is future -> must be filtered.
                "audit_result": ["标准无保留意见", "保留意见"],
                "audit_agency": ["毕马威", "立信"],
            }
        )

    client = FakeBackfillClient({"fina_audit": audit_resp})
    res = bf.backfill_audit_opinion(
        source,
        client,
        start_year=2024,
        end_year=2025,
        observed=date(2026, 12, 28),
        max_audit_symbols=1,
    )
    assert res["mode"] == ("bulk_period" if bulk_supported else "per_symbol")
    assert res["rows_after"] == 1
    assert res["non_null_pct"]["announce_date"] == 100.0
    row = cov.read(source, "audit_opinion").iloc[0]
    assert row["announce_date"] == date(2025, 4, 20)
    assert row["ann_date"] == date(2025, 4, 20)


def test_run_backfill_allow_replace_and_immutability_guard(tmp_path: Path) -> None:
    source = tmp_path / "market_data"
    (source / "meta").mkdir(parents=True)
    (source / "event/shareholder_changes").mkdir(parents=True)

    pd.DataFrame({"date": [date(2026, 12, 28)], "is_trading_day": [True]}).to_parquet(
        source / "meta/trading_calendar.parquet"
    )
    old_sc = source / "event/shareholder_changes/old.parquet"
    pd.DataFrame(
        {
            "symbol": ["000001.SZ"],
            "announce_date": [date(2026, 12, 20)],
            "shareholder": ["高管甲"],
            "change_shares": [1000.0],
        }
    ).to_parquet(old_sc)

    base_sid = snap.build(tmp_path, source, minimum=2)
    (tmp_path / "manifest.json").write_text(
        json.dumps(
            {
                "v2_snapshot_id": base_sid,
                "routine": {
                    "snapshot": base_sid,
                    "weekly": "2026-12-26",
                    "monthly": "2026-12-05",
                    "coverage": {
                        c.name: {
                            "state": "ok",
                            "rows": 1 if c.name in ("trading_calendar", "shareholder_changes") else 0,
                        }
                        for c in DEFAULT_CONTRACTS.list()
                    },
                },
            }
        ),
        encoding="utf-8",
    )

    # Without allow_replace, mutating an existing table MUST still fail.
    old_sc.write_bytes(old_sc.read_bytes())  # unchanged baseline
    cal_file = source / "meta/trading_calendar.parquet"
    cal_bytes = cal_file.read_bytes()
    pd.DataFrame({"date": [date(2026, 12, 29)], "is_trading_day": [True]}).to_parquet(cal_file)
    with pytest.raises(ValueError, match="Missing or modified existing FullA files"):
        snap.build(tmp_path, source, minimum=2, allow_replace={"shareholder_changes"})
    cal_file.write_bytes(cal_bytes)

    client = FakeBackfillClient(
        {
            "stk_holdertrade": pd.DataFrame(
                {
                    "ts_code": ["000001.SZ", "000002.SZ"],
                    "ann_date": ["20261220", "20261221"],
                    "holder_name": ["高管甲", "股东乙"],
                    "in_de": ["DE", "IN"],
                    "change_vol": [1000.0, 500.0],
                    "avg_price": [10.0, 12.0],
                }
            )
        }
    )
    report = bf.run_backfill(
        tmp_path,
        client,
        tables=["shareholder_changes"],
        start_year=2026,
        end_year=2026,
        observed=date(2026, 12, 28),
        minimum_tables=2,
    )
    new_sid = report["new_snapshot"]
    assert new_sid != base_sid
    assert report["replaced_tables"] == ["shareholder_changes"]
    assert report["verification"]["rows"] == 3

    ro = open_client(tmp_path, snapshot=new_sid)
    q = ro.query(DataQuery("shareholder_changes", columns=(), all_revisions=True))
    assert q.status == ResultStatus.COMPLETE and len(q.data) == 2

    # Manifest stays reconciled with the new snapshot and preserves routine schedule dates.
    manifest = json.loads((tmp_path / "manifest.json").read_text(encoding="utf-8"))
    new_doc = snap.read_manifest(tmp_path, new_sid)
    assert manifest["v2_snapshot_id"] == new_sid
    assert manifest["routine"]["snapshot"] == new_sid
    assert manifest["routine"]["weekly"] == "2026-12-26"
    assert manifest["routine"]["monthly"] == "2026-12-05"
    cov_rows = {k: v["rows"] for k, v in manifest["routine"]["coverage"].items() if v["rows"]}
    assert cov_rows == new_doc["metadata"]["rows"]
    assert cov_rows["shareholder_changes"] == 2


def test_fulla_backfill_workflow_safety_and_shell_syntax() -> None:
    raw = WORKFLOW_PATH.read_text(encoding="utf-8")
    doc = yaml.safe_load(raw)
    triggers = doc.get("on") or doc.get(True)
    assert "workflow_dispatch" in triggers
    assert "schedule" not in triggers
    assert triggers["workflow_dispatch"]["inputs"]["dry_run"]["default"] is True
    assert doc["concurrency"]["group"] == "routine-data-lake-update"
    assert doc["concurrency"]["cancel-in-progress"] is False
    for job in doc["jobs"].values():
        for step in job["steps"]:
            if "run" in step:
                subprocess.run(["bash", "-n"], input=step["run"], check=True, text=True)
