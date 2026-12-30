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
    pd.DataFrame(
        {
            "symbol": [f"{i:06}.SZ" for i in range(1, 501)],
            "industry_l1": "原分类",
            "fetch_date": date(2026, 12, 27),
        }
    ).to_parquet(source / "meta/industry.parquet")

    current = pd.DataFrame(
        {
            "ts_code": [f"{i:06}.SZ" for i in range(1, 4001)],
            "l1_name": "银行",
            "in_date": "20200101",
            "out_date": "20261229",
        }
    )
    client = FakeBackfillClient(
        {
            "index_classify": pd.DataFrame({"index_code": ["801780.SI"]}),
            "index_member_all": current,
        }
    )
    observed = date(2026, 12, 28)
    res = bf.backfill_industry(source, client, observed=observed)
    assert client.calls[-1][1]["is_new"] == "Y"
    assert res["rows_before"] == 500 and res["rows_after"] == 4500
    assert res["current_non_null_pct"]["in_date"] == 100.0
    assert res["non_null_pct"]["in_date"] == 88.89
    assert "meta/industry.parquet" in res["replaced_files"]
    assert bf.backfill_industry(source, client, observed=observed)["added_rows"] == 0
    assert set(cov.read(source, "industry").fetch_date) == {date(2026, 12, 27), observed}
    daily_news = pd.DataFrame(
        {
            "symbol": "000001.SZ",
            "date": ["2025-06-01", "2026-12-27", "2026-12-28", "2026-12-29", "2026-12-30"],
            "sentiment_mean": 0.5,
            "news_volume": 3,
        }
    )
    ind_view = news_views._industries(source, daily_news).set_index("date")
    assert ind_view.industry.to_dict() == {"2026-12-27": "原分类", "2026-12-28": "银行", "2026-12-29": "银行"}
    current.loc[0, "l1_name"] = "冲突"
    with pytest.raises(ValueError, match="conflicting industry"):
        bf.backfill_industry(source, client, observed=observed)
    current.loc[0, "ts_code"] = current.loc[1, "ts_code"]
    with pytest.raises(ValueError, match="ambiguous"):
        bf.backfill_industry(source, client, observed=observed)


def test_industry_guards_apply_to_new_cross_section_only():
    from scripts.fulla_supplement import normalize_current_industry

    day = date(2026, 12, 28)
    raw = pd.DataFrame(
        {"ts_code": [f"{i:06}.SZ" for i in range(4000)], "l1_name": "银行", "in_date": "20200101"}
    )
    with pytest.raises(ValueError, match="incomplete"):
        normalize_current_industry(raw.iloc[:-1], day)
    with pytest.raises(ValueError, match="retired"):
        normalize_current_industry(raw.assign(is_new="N"), day)
    with pytest.raises(ValueError, match="inactive"):
        normalize_current_industry(raw.assign(out_date="20261227"), day)
    raw.loc[:199, "in_date"] = None
    with pytest.raises(ValueError, match="in_date coverage"):
        normalize_current_industry(raw, day)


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
    assert {"update_flag", "inv_turn", "dt_eps"} <= set(client.calls[0][1]["fields"].split(","))
    assert fi_res["rows_before"] == 2
    assert fi_res["rows_after"] == 3  # Keeps both revisions of 000001.SZ + adds 000002.SZ.
    fi = cov.read(source, "fina_indicator")
    s1 = fi.loc[fi["symbol"] == "000001.SZ"].sort_values("pub_date")
    assert s1["roe"].tolist() == pytest.approx([10.5, 11.0])
    for field, value in {
        "roe_waa": 12.3,
        "dt_eps": 1.45,
        "profit_dedt": 500.0,
        "ocf_to_profit": 110.0,
    }.items():
        assert pd.isna(s1[field].iloc[0])  # March cannot see the April revision.
        assert s1[field].iloc[1] == pytest.approx(value)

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
    assert all(kwargs["limit"] == 1000 for _, kwargs in pledge_calls)
    assert ep["holding_ratio"] == pytest.approx(0.40)
    assert pd.isna(ep.get("total_pledge_ratio"))
    assert ep["is_release"] == "N"
    assert sd["total_shares_pledged"] == pytest.approx(1_000_000.0)
    assert sd["end_date"] == date(2027, 12, 20)
    assert pd.isna(sd.get("release_date"))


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
    assert "ann_date" not in row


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
    assert "routine-data-lake-update" in doc["concurrency"]["group"]
    assert "inputs.dry_run" in doc["concurrency"]["group"]
    assert doc["concurrency"]["cancel-in-progress"] is False
    for job in doc["jobs"].values():
        for step in job["steps"]:
            if "run" in step:
                subprocess.run(["bash", "-n"], input=step["run"], check=True, text=True)


def test_backfill_keeps_distinct_filing_dates_and_rejects_ambiguous_revisions(tmp_path):
    source = tmp_path / "market_data"
    folder = source / "quarterly/financial_balance"
    folder.mkdir(parents=True)
    pd.DataFrame(
        [
            {
                "symbol": "000001.SZ",
                "report_date": "2025-12-31",
                "report_type": 1.0,
                "pub_date": "2026-03-01",
                "total_assets": 100.0,
            }
        ]
    ).to_parquet(folder / "base.parquet")
    raw = pd.DataFrame(
        {
            "ts_code": ["000001.SZ"] * 5,
            "end_date": "20251231",
            "report_type": "1",
            "ann_date": ["20260301", "20260401", "20260501", None, "20251230"],
            "total_assets": [100, 200, 300, 99, 50],
            "bond_payable": [5, 7, 8, 9, 10],
        }
    )

    def backfill(rows):
        return bf.backfill_financial_balance(
            source,
            FakeBackfillClient({"balancesheet_vip": rows}),
            start_year=2025,
            end_year=2025,
            observed=date(2026, 4, 30),
        )

    assert backfill(raw)["added_rows"] == 1
    assert backfill(raw)["added_rows"] == 0
    saved = cov.read(source, "financial_balance").sort_values("pub_date")
    assert saved.bonds_payable.tolist() == [5, 7]
    assert saved.total_assets.tolist() == [100, 200]

    # Unflagged conflicting same-day duplicate is quarantined without modifying saved rows.
    conflict_res = backfill(pd.concat([raw, raw.iloc[:1].assign(bond_payable=80)]))
    assert conflict_res["revisions_resolved"] == 0
    assert conflict_res["conflicting_rows_held"] == 2
    assert list((tmp_path / "disclosure_review/financial_balance").glob("*.parquet"))
    pd.testing.assert_frame_equal(saved, cov.read(source, "financial_balance").sort_values("pub_date"))

    # Explicitly flagged update_flag="0" vs "1" pair resolves cleanly to the revision.
    flagged = pd.concat(
        [
            raw.iloc[:1].assign(update_flag="0", bond_payable=5),
            raw.iloc[:1].assign(update_flag="1", bond_payable=80),
            raw.iloc[1:2].assign(update_flag="0"),
        ],
        ignore_index=True,
    )
    resolved_res = backfill(flagged)
    assert resolved_res["revisions_resolved"] == 1
    assert resolved_res["conflicting_rows_held"] == 0


def test_backfill_fina_indicator_resolves_update_flag_and_holds_unflagged_conflicts(tmp_path: Path) -> None:
    source = tmp_path / "market_data"
    folder = source / "quarterly/fina_indicator"
    folder.mkdir(parents=True)
    pd.DataFrame(
        {
            "symbol": ["000001.SZ", "000002.SZ"],
            "report_date": [date(2024, 12, 31), date(2024, 12, 31)],
            "pub_date": [date(2025, 3, 20), date(2025, 3, 25)],
            "roe": [10.0, 20.0],
        }
    ).to_parquet(folder / "2024.parquet")

    raw = pd.DataFrame(
        {
            "ts_code": ["000001.SZ", "000001.SZ", "000002.SZ", "000002.SZ"],
            "end_date": ["20241231"] * 4,
            "ann_date": ["20250320", "20250320", "20250325", "20250325"],
            "update_flag": ["0", "1", "1", "1"],
            "roe_waa": [11.0, 12.5, 19.0, 21.0],
            "dt_eps": [1.1, 1.3, 2.0, 2.5],
            "profit_dedt": [100.0, 120.0, 200.0, 250.0],
            "ocf_to_profit": [90.0, 95.0, 80.0, 85.0],
        }
    )
    res = bf.backfill_fina_indicator(
        source,
        FakeBackfillClient({"fina_indicator_vip": raw}),
        start_year=2024,
        end_year=2024,
        observed=date(2026, 12, 28),
    )
    assert res["status"] == "ok"
    assert res["revisions_resolved"] == 1
    assert res["conflicting_rows_held"] == 2
    assert list((tmp_path / "disclosure_review/fina_indicator").glob("*.parquet"))
    fi = cov.read(source, "fina_indicator").set_index("symbol")
    assert fi.loc["000001.SZ", "roe_waa"] == pytest.approx(12.5)
    assert fi.loc["000001.SZ", "dt_eps"] == pytest.approx(1.3)
    assert fi.loc["000001.SZ", "profit_dedt"] == pytest.approx(120.0)
    assert fi.loc["000001.SZ", "ocf_to_profit"] == pytest.approx(95.0)
    assert pd.isna(fi.loc["000002.SZ", "roe_waa"])


def test_suspension_backfill_reconciles_stage_and_keeps_both_types(tmp_path):
    day = date(2015, 1, 5)
    source = tmp_path / "market_data"
    (source / "meta").mkdir(parents=True)
    pd.DataFrame({"date": [day], "is_trading_day": [True]}).to_parquet(
        source / "meta/trading_calendar.parquet"
    )
    baseline = snap.build(tmp_path, source, minimum=1)
    staged = tmp_path / "_staging/backfill_20261229/stock_suspend.parquet"
    staged.parent.mkdir(parents=True)
    raw = pd.DataFrame({"ts_code": "000001.SZ", "trade_date": "20150105", "suspend_type": ["S", "R"]})
    raw.to_parquet(staged)
    with pytest.raises(ValueError, match="staging keys"):
        bf.backfill_stock_suspend(source, FakeBackfillClient({"suspend_d": raw.iloc[:1]}), day, day)
    assert not cov.files_for(source, "stock_suspend")

    def run():
        return bf.run_backfill(
            tmp_path,
            FakeBackfillClient({"suspend_d": raw}),
            tables=["stock_suspend"],
            start_year=2015,
            end_year=2015,
            observed=day,
            start_date=day,
            minimum_tables=1,
        )

    result = run()
    assert result["publishable"] and result["new_snapshot"] != baseline
    assert result["results"][0]["staged_rows_verified"] == 2
    assert result["results"][0]["non_null_pct"]["reason"] == 0
    assert set(cov.read(source, "stock_suspend").suspend_type) == {"S", "R"}
    assert run()["results"][0]["added_rows"] == 0


def test_2015_daily_basic_and_money_flow_isolate_short_year(tmp_path):
    source = tmp_path / "market_data"
    (source / "meta").mkdir(parents=True)
    (source / "daily").mkdir()
    first, last = date(2015, 12, 31), date(2016, 1, 4)
    pd.DataFrame({"date": [first, last], "is_trading_day": True}).to_parquet(
        source / "meta/trading_calendar.parquet"
    )
    symbols = ["000001.SZ", "600000.SH"]
    pd.DataFrame({"symbol": symbols * 2, "date": [first, first, last, last], "close": 10.0}).to_parquet(
        source / "daily/stock_daily.parquet"
    )
    baseline = snap.build(tmp_path, source, minimum=2)
    manifest = tmp_path / "manifest.json"
    manifest.write_text(json.dumps({"v2_snapshot_id": baseline, "routine": {"snapshot": baseline}}))

    def raw(trade_date, **kwargs):
        return pd.DataFrame(
            {
                "ts_code": symbols,
                "trade_date": trade_date,
                "pb": 1.0,
                "circ_mv": 20.0,
                "net_mf_vol": [-3, 1],
                "turnover_rate": 1.0,
                "turnover_rate_f": 2.0,
            }
        )

    def flow(trade_date, **kwargs):
        rows = raw(trade_date)
        return rows.iloc[:1] if trade_date == "20160104" else rows

    client = FakeBackfillClient({"daily_basic": raw, "moneyflow": flow})
    for table in ("daily_basic", "money_flow"):
        result = bf.run_backfill(
            tmp_path,
            client,
            tables=[table],
            start_year=2015,
            end_year=2016,
            start_date=first,
            end_date=last,
            observed=last,
            minimum_tables=2,
        )
        assert result["publishable"]
    assert result["results"][0]["skipped_years"] == [2016]
    assert result["results"][0]["status"] == "partial"
    assert set(cov.read(source, "money_flow").date) == {first}
    assert set(cov.read(source, "daily_basic").date) == {first, last}
    history = json.loads(manifest.read_text())["routine"]["historical_scopes"]
    assert set(history["money_flow"]) == {"2015-12-31/2015-12-31"}


def test_legacy_unsigned_event_only_matching_unique_quantity_gets_new_rank(tmp_path):
    source = tmp_path / "market_data"
    folder = source / "event/shareholder_changes"
    folder.mkdir(parents=True)
    pd.DataFrame(
        {"symbol": ["000001.SZ"], "announce_date": date(2024, 1, 4), "shareholder": "A", "change_shares": 100}
    ).to_parquet(folder / "old.parquet")
    raw = pd.DataFrame(
        {
            "ts_code": "000001.SZ",
            "ann_date": "20240104",
            "holder_name": "A",
            "in_de": "DE",
            "change_vol": [100, 200],
            "after_share": [400, 200],
        }
    )
    for rows in (raw, raw.iloc[::-1]):
        result = bf.backfill_shareholder_changes(
            source,
            FakeBackfillClient({"stk_holdertrade": rows}),
            start_year=2024,
            end_year=2024,
            observed=date(2025, 1, 1),
        )
        assert result["conflicting_rows_held"] == result["existing_key_conflicts"] == 0
        data = cov.read(source, "shareholder_changes").sort_values("rank")
        assert data.change_shares.tolist() == [-200, -100]


def test_only_legacy_detail_holding_ratio_is_moved_out_of_issuer_pledge_field(tmp_path):
    folder = tmp_path / "event"
    folder.mkdir()
    name = "equity_pledge"
    pd.DataFrame(
        {
            "symbol": ["X", "Y"],
            "announce_date": [date(2025, 1, 1)] * 2,
            "pledgor": "holder",
            "pledge_shares": 10000.0,
            "total_pledge_ratio": 0.4,
            "_source": ["pledge_detail", "other"],
        }
    ).to_parquet(folder / f"{name}.parquet")
    rows = pd.DataFrame(
        {
            "ts_code": ["X"],
            "ann_date": "20250101",
            "holder_name": "holder",
            "pledge_amount": 1,
            "h_total_ratio": 40,
            "holding_amount": 3,
        }
    )
    for _ in range(2):
        bf.backfill_pledge(
            tmp_path,
            FakeBackfillClient({"pledge_detail": rows}),
            targets=(name,),
            start_year=2025,
            end_year=2025,
            observed=date(2025, 1, 2),
        )
    out = cov.read(tmp_path, name).set_index("symbol")
    assert pd.isna(out.loc["X", "total_pledge_ratio"])
    assert out.loc["X", "holding_ratio"] == out.loc["X", "legacy_unverified_total_pledge_ratio"] == 0.4
    assert out.loc["X", "holding_shares"] == 30000
    assert out.loc["Y", "total_pledge_ratio"] == 0.4


def test_suspension_retry_uses_only_exact_provider_matches(tmp_path):
    day = date(2015, 1, 5)
    source = tmp_path / "market_data"
    (source / "meta").mkdir(parents=True)
    pd.DataFrame({"date": [day], "is_trading_day": [True]}).to_parquet(
        source / "meta/trading_calendar.parquet"
    )
    staged = tmp_path / "_staging/backfill_20261229/stock_suspend.parquet"
    staged.parent.mkdir(parents=True)
    raw = pd.DataFrame({"ts_code": "000001.SZ", "trade_date": "20150105", "suspend_type": ["S", "R"]})
    raw.to_parquet(staged)

    def fetch(**params):
        if "ts_code" not in params:
            return raw.iloc[:1]
        assert params["suspend_type"] == "R" and params["ts_code"] == "000001.SZ"
        return pd.concat([raw, raw.assign(ts_code="000002.SZ")], ignore_index=True)

    client = FakeBackfillClient({"suspend_d": fetch})
    report = bf.backfill_stock_suspend(source, client, day, day)
    assert report["staged_rows_recovered"] == 1
    assert report["staged_rows_verified"] == report["rows_after"] == 2
    assert set(cov.read(source, "stock_suspend").symbol) == {"000001.SZ"}


def test_independently_documented_resumption_needs_both_archive_and_actual_trades(tmp_path):
    day = date(2026, 1, 19)
    source = tmp_path / "market_data"
    (source / "meta").mkdir(parents=True)
    (source / "daily").mkdir()
    pd.DataFrame({"date": [day], "is_trading_day": [True]}).to_parquet(
        source / "meta/trading_calendar.parquet"
    )
    bars = pd.DataFrame({"symbol": ["688005.SH"], "date": day, "open": 29.88, "close": 33.18, "volume": 1})
    path = source / "daily/stock_daily.parquet"
    bars.to_parquet(path)
    stage = tmp_path / "_staging/backfill_20261229/stock_suspend.parquet"
    stage.parent.mkdir(parents=True)
    client = FakeBackfillClient({})
    assert bf.backfill_stock_suspend(source, client, day, day)["added_rows"] == 0
    event = pd.DataFrame({"symbol": ["688005.SH"], "date": day, "suspend_type": "R"})
    event.assign(symbol="600001.SH").to_parquet(stage)
    with pytest.raises(ValueError, match="staging keys"):
        bf.backfill_stock_suspend(source, client, day, day)
    event.to_parquet(stage)
    for invalid in (
        bars.assign(volume=0),
        bars.assign(close=32),
        pd.concat([bars, bars.assign(date=date(2026, 1, 16))]),
    ):
        invalid.to_parquet(path)
        with pytest.raises(ValueError, match="corroborate"):
            bf.backfill_stock_suspend(source, client, day, day)
    bars.to_parquet(path)
    result = bf.backfill_stock_suspend(source, client, day, day)
    assert result["staged_rows_verified"] == len(result["documented_resumptions"]) == 1
    assert result["non_null_pct"]["reason"] == result["non_null_pct"]["resume_date"] == 0


def test_corroborated_halt_extensions_preserve_disputed_flags_outside_tradable_events(tmp_path):
    source = tmp_path / "market_data"
    (source / "meta").mkdir(parents=True)
    (source / "daily").mkdir()
    days = [date(2026, 1, d) for d in (14, 15, 16, 19)]
    pd.DataFrame({"date": days, "is_trading_day": True}).to_parquet(source / "meta/trading_calendar.parquet")
    pd.DataFrame(
        {"symbol": ["688005.SH"], "date": days[-1], "open": 29.88, "close": 33.18, "volume": 100}
    ).to_parquet(source / "daily/stock_daily.parquet")
    stage = tmp_path / "_staging/backfill_20261229/stock_suspend.parquet"
    stage.parent.mkdir(parents=True)
    events = pd.DataFrame(
        {"symbol": "688005.SH", "date": [*days, days[1], days[2]], "suspend_type": list("SSSRRR")}
    )
    events.iloc[:5].to_parquet(stage)
    live = events.drop(index=[3])

    def fetch(trade_date, **params):
        return live.loc[live.date.map(lambda day: day.strftime("%Y%m%d")).eq(trade_date)]

    client = FakeBackfillClient({"suspend_d": fetch})
    result = bf.backfill_stock_suspend(source, client, days[0], days[-1])
    assert result["staged_rows_verified"] == 5
    assert result["staged_rows_accepted"] == result["rows_after"] == 4
    assert result["staged_rows_held"] == 1 and result["superseded_resumptions"] == 2
    review = tmp_path / "disclosure_review/stock_suspend/extended_halt"
    assert set(pd.read_parquet(review).date) == set(days[1:3])
    live = events
    assert bf.backfill_stock_suspend(source, client, days[0], days[-1])["added_rows"] == 0
    live = pd.concat([events, events.iloc[[3]].assign(suspend_type="S")])
    with pytest.raises(ValueError, match="Conflicting suspension"):
        bf.backfill_stock_suspend(source, client, days[0], days[-1])
