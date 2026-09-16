from __future__ import annotations

import pandas as pd

from qdata.data.tushare_adapter import TushareDataSource


def test_tushare_valuation_converts_turnover_to_ratio(monkeypatch):
    source = TushareDataSource()
    raw = pd.DataFrame(
        {
            "trade_date": ["2025-01-02"],
            "pe": [10.0],
            "pe_ttm": [9.0],
            "pb": [1.2],
            "ps": [2.0],
            "ps_ttm": [1.9],
            "total_mv": [100.0],
            "circ_mv": [80.0],
            "turnover_rate": [1.23],
            "dv_ratio": [2.0],
            "dv_ttm": [2.1],
        }
    )
    monkeypatch.setattr(source, "_ensure_pro", lambda: None)
    monkeypatch.setattr(source, "_call_pro_with_retry", lambda *args, **kwargs: raw)

    result = source.get_valuation("000001.SZ")

    assert result.loc[pd.Timestamp("2025-01-02"), "turnover_ratio"] == 0.0123
