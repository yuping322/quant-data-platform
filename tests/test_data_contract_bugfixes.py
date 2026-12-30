"""Regression tests for data contract, normalizer, and ingestion bug fixes."""

from __future__ import annotations

from datetime import date
from pathlib import Path

import pandas as pd
import pytest

from qdata.contracts import DEFAULT_CONTRACTS
from qdata.providers.tushare import _normalize_fina_indicator, _normalize_financial_balance
from scripts import fulla_coverage as cache
from scripts import fulla_optional as opt
from scripts import fulla_supplement as extra


def _seed_calendar(root: Path) -> None:
    (root / "meta").mkdir(parents=True, exist_ok=True)
    pd.DataFrame(
        {
            "date": ["2026-12-25", "2026-12-26", "2026-12-27"],
            "is_trading_day": [True, False, False],
        }
    ).to_parquet(root / "meta/trading_calendar.parquet")


def test_audit_opinion_contract_and_announce_date_populated(tmp_path: Path) -> None:
    contract = DEFAULT_CONTRACTS.get("audit_opinion")
    assert "announce_date" in contract.field_names
    assert "ann_date" not in contract.field_names
    assert contract.field("announce_date").aliases == ("ann_date",)

    _seed_calendar(tmp_path)
    pd.DataFrame({"symbol": ["600000.SH"], "name": ["test"]}).to_parquet(tmp_path / "meta/stock_info.parquet")

    def query(api: str, **params: object) -> pd.DataFrame:
        assert api == "fina_audit"
        return pd.DataFrame(
            {
                "ts_code": ["600000.SH"],
                "ann_date": ["20261020"],
                "end_date": ["20260930"],
                "audit_result": ["标准无保留意见"],
                "audit_agency": ["毕马威"],
            }
        )

    refresh = extra.Refresh(tmp_path, date(2026, 12, 25), date(2026, 12, 27), 10, query)
    data, origin = opt.optional(refresh, "audit_opinion")
    assert cache.append(tmp_path, "audit_opinion", data, origin)["added"] == 1
    stored = cache.read(tmp_path, "audit_opinion")
    assert "ann_date" not in stored
    assert stored["announce_date"].tolist() == [date(2026, 10, 20)]

    # Rows containing only date columns (no observation value) must still be rejected.
    date_only = pd.DataFrame(
        {
            "symbol": ["600001.SH"],
            "report_date": ["2026-09-30"],
            "ann_date": ["2026-10-20"],
            "announce_date": ["2026-10-20"],
        }
    )
    with pytest.raises(ValueError, match="missing observation"):
        cache.append(tmp_path, "audit_opinion", date_only, "fina_audit")


@pytest.mark.parametrize("name", ["equity_pledge", "stock_pledge_detail"])
def test_pledge_preserves_ratios_and_release_fields(tmp_path: Path, name: str) -> None:
    contract = DEFAULT_CONTRACTS.get(name)
    assert {"pledge_ratio", "is_release", "release_date"} <= set(contract.field_names)

    _seed_calendar(tmp_path)

    def query(api: str, **params: object) -> pd.DataFrame:
        assert api == "pledge_detail"
        return pd.DataFrame(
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
        )

    refresh = extra.Refresh(tmp_path, date(2026, 12, 25), date(2026, 12, 27), 10, query)
    data, origin = opt.optional(refresh, name)
    assert cache.append(tmp_path, name, data, origin)["added"] == 1
    row = cache.read(tmp_path, name).iloc[0]
    assert row["pledge_shares"] == pytest.approx(500_000.0)
    assert row["pledge_ratio"] == pytest.approx(0.25)
    assert row["is_release"] == "N"
    assert row["end_date"] == date(2027, 12, 20)
    assert pd.isna(row.get("release_date"))
    if name == "equity_pledge":
        assert row["holding_ratio"] == pytest.approx(0.40)
        assert pd.isna(row.get("total_pledge_ratio"))
    else:
        assert row["total_shares_pledged"] == pytest.approx(1_000_000.0)


def test_shareholder_changes_applies_direction_sign_and_keeps_avg_price(tmp_path: Path) -> None:
    contract = DEFAULT_CONTRACTS.get("shareholder_changes")
    assert {"avg_price", "direction"} <= set(contract.field_names)

    _seed_calendar(tmp_path)

    def query(api: str, **params: object) -> pd.DataFrame:
        assert api == "stk_holdertrade"
        return pd.DataFrame(
            {
                "ts_code": ["000001.SZ", "000001.SZ", "000002.SZ"],
                "ann_date": ["20261220", "20261220", "20261221"],
                "holder_name": ["高管甲", "高管乙", "股东丙"],
                "in_de": ["DE", "IN", None],
                "change_vol": [1000.0, 2500.0, -300.0],
                "after_share": [9000.0, 12500.0, 5000.0],
                "avg_price": [12.5, 11.8, 15.0],
            }
        )

    refresh = extra.Refresh(tmp_path, date(2026, 12, 25), date(2026, 12, 27), 10, query)
    data, origin = refresh.inputs("shareholder_changes")
    assert cache.append(tmp_path, "shareholder_changes", data, origin)["added"] == 3
    stored = cache.read(tmp_path, "shareholder_changes").set_index("shareholder")
    assert stored.loc["高管甲", "change_shares"] == pytest.approx(-1000.0)
    assert stored.loc["高管甲", "direction"] == "DE"
    assert stored.loc["高管甲", "avg_price"] == pytest.approx(12.5)
    assert stored.loc["高管乙", "change_shares"] == pytest.approx(2500.0)
    assert stored.loc["高管乙", "direction"] == "IN"
    assert stored.loc["高管乙", "avg_price"] == pytest.approx(11.8)
    assert stored.loc["股东丙", "change_shares"] == pytest.approx(-300.0)


def test_tushare_balance_and_fina_indicator_normalizers() -> None:
    bal = _normalize_financial_balance(
        pd.DataFrame(
            {
                "ts_code": ["000001.SZ"],
                "end_date": ["20251231"],
                "ann_date": ["20260320"],
                "bond_payable": [1_234_567.0],
            }
        )
    )
    assert bal["bonds_payable"].iloc[0] == pytest.approx(1_234_567.0)

    fi = _normalize_fina_indicator(
        pd.DataFrame(
            {
                "ts_code": ["000001.SZ"],
                "end_date": ["20251231"],
                "ann_date": ["20260320"],
                "roe_waa": [14.2],
                "dt_eps": [1.35],
                "profit_dedt": [9_000_000.0],
                "ocf_to_profit": [112.5],
                "assets_turn": [0.85],
                "ar_turn": [6.4],
                "inv_turn": [4.2],
            }
        )
    )
    assert fi["roe_waa"].iloc[0] == pytest.approx(14.2)
    assert fi["dt_eps"].iloc[0] == pytest.approx(1.35)
    assert fi["profit_dedt"].iloc[0] == pytest.approx(9_000_000.0)
    assert fi["ocf_to_profit"].iloc[0] == pytest.approx(112.5)
    assert fi["assets_turnover"].iloc[0] == pytest.approx(0.85)
    assert fi["ar_turnover"].iloc[0] == pytest.approx(6.4)
    assert fi["inventory_turnover"].iloc[0] == pytest.approx(4.2)

    contract = DEFAULT_CONTRACTS.get("fina_indicator")
    for field_name in ("roe_waa", "dt_eps", "profit_dedt", "ocf_to_profit"):
        assert field_name in contract.field_names
        assert contract.field(field_name).description
