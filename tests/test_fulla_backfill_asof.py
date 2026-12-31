from datetime import date
from types import SimpleNamespace

import pandas as pd

from scripts import fulla_backfill, fulla_backfill_sample
from scripts.fulla_snapshot import build


def test_historical_financial_run_never_demands_the_next_quarter_or_accepts_later_disclosure(tmp_path):
    source = tmp_path / "market_data"
    folder = source / "quarterly" / "financial_income"
    folder.mkdir(parents=True)
    pd.DataFrame(
        {
            "symbol": ["000001.SZ"],
            "report_type": "1",
            "report_date": date(2023, 12, 31),
            "pub_date": date(2024, 4, 2),
            "net_profit": 1.0,
        }
    ).to_parquet(folder / "2023.parquet")
    build(tmp_path, source, minimum=1)
    periods = []

    def pages(api, period, **params):
        periods.append(period)
        return pd.DataFrame(
            {
                "ts_code": ["000001.SZ", "000002.SZ"],
                "end_date": period,
                "ann_date": ["20240430", "20241030"],
                "report_type": "1",
                "n_income": 2.0,
            }
        )

    result = fulla_backfill.run_backfill(
        tmp_path,
        SimpleNamespace(pages=pages),
        tables=["financial_income"],
        start_year=2024,
        end_year=2024,
        end_date=date(2024, 6, 29),
        observed=date(2025, 1, 1),
        minimum_tables=1,
    )
    assert periods == ["20240331"]
    assert result["publishable"] and result["results"][0]["rows_after"] == 2


def test_dated_iv_sample_selects_the_whole_validation_set():
    dependencies = {
        "trading_calendar",
        "stock_daily",
        "option_daily",
        "option_list",
        "option_stats",
        "etf_option_iv_surface",
    }
    paths = [f"daily/{name}/data.parquet" for name in dependencies]
    groups = fulla_backfill_sample.plan(["option_iv_evidence"], date(2025, 3, 31), date(2025, 4, 1), paths)
    assert set(groups["option_iv_evidence"]) == set(paths)
