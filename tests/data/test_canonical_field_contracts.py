from __future__ import annotations

import pandas as pd

from qdata.contracts import DEFAULT_CONTRACTS
from qdata.data_download.normalizers import DataNormalizer


def test_turnover_rate_contract_is_fraction() -> None:
    daily = DEFAULT_CONTRACTS.get("stock_daily")
    valuation = DEFAULT_CONTRACTS.get("stock_valuation")

    assert daily.field("turnover_rate").unit == "ratio"
    assert valuation.field("turnover_ratio").unit == "ratio"


def test_legacy_cashflow_names_converge_to_canonical_columns() -> None:
    raw = pd.DataFrame(
        {
            "symbol": ["000001.SZ"],
            "report_date": ["2025-03-31"],
            "pub_date": ["2025-04-30"],
            "report_type": ["quarterly"],
            "net_operate_cash_flow": [100.0],
            "net_invest_cash_flow": [-20.0],
            "net_finance_cash_flow": [30.0],
            "change_in_cash": [110.0],
        }
    )

    result = DataNormalizer.normalize("financial_cashflow", raw)

    assert result.loc[0, "operating_cf"] == 100.0
    assert result.loc[0, "investing_cf"] == -20.0
    assert result.loc[0, "financing_cf"] == 30.0
    assert result.loc[0, "net_increase_cash"] == 110.0
    assert "net_operate_cash_flow" not in result.columns
    assert "net_invest_cash_flow" not in result.columns
    assert "net_finance_cash_flow" not in result.columns
    assert "change_in_cash" not in result.columns
