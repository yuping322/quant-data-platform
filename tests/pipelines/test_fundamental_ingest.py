from __future__ import annotations

import pandas as pd
import pytest

from qdata import DataQuery, open_client
from qdata.catalog import Catalog
from qdata.pipelines import fundamental_ingest as fi


class _FakePro:
    """Duck-types the subset of tushare's pro_api used by fundamental_ingest."""

    def __init__(self, symbols: list[str], *, thin_period: str | None = None):
        self.symbols = symbols
        self.thin_period = thin_period

    def _symbols_for(self, period: str) -> list[str]:
        return self.symbols[:1] if period == self.thin_period else self.symbols

    def income_vip(self, period: str, fields: str) -> pd.DataFrame:
        symbols = self._symbols_for(period)
        n = len(symbols)
        return pd.DataFrame(
            {
                "ts_code": symbols, "ann_date": [f"{period[:6]}28"] * n,
                "f_ann_date": [f"{period[:6]}28"] * n, "end_date": [period] * n,
                "report_type": ["1"] * n, "comp_type": ["1"] * n, "update_flag": [1] * n,
                "revenue": [100.0] * n, "oper_cost": [60.0] * n, "operate_profit": [30.0] * n,
                "n_income": [25.0] * n, "income_tax": [5.0] * n,
                "fin_exp_int_exp": [2.0] * n, "int_exp": [float("nan")] * n,
            }
        )

    def balancesheet_vip(self, period: str, fields: str) -> pd.DataFrame:
        symbols = self._symbols_for(period)
        n = len(symbols)
        return pd.DataFrame(
            {
                "ts_code": symbols, "ann_date": [f"{period[:6]}28"] * n,
                "f_ann_date": [f"{period[:6]}28"] * n, "end_date": [period] * n,
                "report_type": ["1"] * n, "comp_type": ["1"] * n, "update_flag": [1] * n,
                "total_assets": [1000.0] * n, "accounts_receiv": [50.0] * n,
                "inventories": [30.0] * n, "acct_payable": [20.0] * n,
            }
        )

    def cashflow_vip(self, period: str, fields: str) -> pd.DataFrame:
        symbols = self._symbols_for(period)
        n = len(symbols)
        return pd.DataFrame(
            {
                "ts_code": symbols, "ann_date": [f"{period[:6]}28"] * n,
                "f_ann_date": [f"{period[:6]}28"] * n, "end_date": [period] * n,
                "report_type": ["1"] * n, "comp_type": ["1"] * n, "update_flag": [1] * n,
                "n_cashflow_act": [15.0] * n,
            }
        )


def _symbols(n: int) -> list[str]:
    return [f"{600000 + i}.SH" for i in range(n)]


def test_fetch_income_maps_fields_and_prefers_general_company_interest_expense():
    pro = _FakePro(_symbols(3))
    frame = fi.fetch_income(pro, "20250630")
    assert list(frame.columns) == fi.INCOME_COLUMNS
    assert frame["report_date"].iloc[0] == "2025-06-30"
    assert frame["pub_date"].iloc[0] == "2025-06-28"
    assert frame["operating_revenue"].iloc[0] == 100.0
    assert frame["interest_expense"].iloc[0] == 2.0  # fin_exp_int_exp, not the NaN int_exp


def test_dedupe_latest_keeps_update_flag_one():
    df = pd.DataFrame(
        {
            "ts_code": ["A.SH", "A.SH"], "end_date": ["20250630", "20250630"],
            "update_flag": [0, 1], "value": ["stale", "fresh"],
        }
    )
    out = fi._dedupe_latest(df)
    assert len(out) == 1
    assert out["value"].iloc[0] == "fresh"


def test_quarter_end_periods_covers_the_range():
    periods = fi.quarter_end_periods("2025-01-01", "2025-12-31")
    assert periods == ["20250331", "20250630", "20250930", "20251231"]


def test_coverage_check_rejects_thin_period_and_duplicates():
    thin = pd.DataFrame({"symbol": ["A"], "report_date": ["2025-06-30"]})
    with pytest.raises(ValueError, match="only 1 rows"):
        fi._coverage_check("financial_income", thin, "20250630", min_rows=5)

    dupes = pd.DataFrame({"symbol": ["A", "A"], "report_date": ["2025-06-30", "2025-06-30"]})
    with pytest.raises(ValueError, match="duplicate"):
        fi._coverage_check("financial_income", dupes, "20250630", min_rows=1)


def test_run_commits_snapshot_readable_via_client(tmp_path, monkeypatch):
    fake_pro = _FakePro(_symbols(5))
    monkeypatch.setattr(fi, "_connect", lambda token=None: fake_pro)

    result = fi.run(str(tmp_path), periods=["20250630", "20250930"], min_rows=1)

    assert result["periods"] == 2
    catalog = Catalog(tmp_path)
    assert catalog.current_snapshot() == result["snapshot_id"]

    client = open_client(tmp_path)
    res = client.query(DataQuery(dataset="financial_income"))
    assert len(res.data) == 2 * 5
    assert set(res.data["operating_revenue"]) == {100.0}


def test_run_preserves_a_prior_daily_ingest_snapshot(tmp_path, monkeypatch):
    from qdata.catalog import Catalog as C
    from qdata.storage import CanonicalStore

    catalog = C(tmp_path)
    store = CanonicalStore(tmp_path)
    frame = pd.DataFrame({"symbol": ["600000.SH"], "date": ["2025-01-01"], "close": [10.0]})
    version = store.write_version("stock_daily", "2025-01", frame)
    catalog.register_partition(
        version_id=version["version_id"], dataset="stock_daily", partition_value="2025-01",
        path=version["path"], checksum=version["checksum"],
        materialization_id=version["materialization_id"], contract_version="1.0.0",
    )
    catalog.create_snapshot(
        [{"dataset": "stock_daily", "partition_value": "2025-01",
          "version_id": version["version_id"], "path": version["path"]}]
    )

    fake_pro = _FakePro(_symbols(3))
    monkeypatch.setattr(fi, "_connect", lambda token=None: fake_pro)
    fi.run(str(tmp_path), periods=["20250630"], min_rows=1)

    client = open_client(tmp_path)
    stock_daily = client.query(DataQuery(dataset="stock_daily"))
    assert len(stock_daily.data) == 1  # daily_ingest's data is still there
    income = client.query(DataQuery(dataset="financial_income"))
    assert len(income.data) == 3


def test_run_aborts_before_commit_on_a_thin_period(tmp_path, monkeypatch):
    fake_pro = _FakePro(_symbols(5), thin_period="20250630")
    monkeypatch.setattr(fi, "_connect", lambda token=None: fake_pro)

    with pytest.raises(ValueError, match="only 1 rows"):
        fi.run(str(tmp_path), periods=["20250630"], min_rows=5)

    catalog = Catalog(tmp_path)
    assert catalog.current_snapshot() is None
