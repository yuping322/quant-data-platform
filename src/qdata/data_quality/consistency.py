"""Historical data consistency checks and time-series correlation."""

from __future__ import annotations

from datetime import datetime, timedelta
from typing import Any

import pandas as pd

from .comparator import ALL_CONFIGS, _find_date_col, align_dataframes, compare_sources
from .sources import fetch_from_sources

ANCHOR_DATES = ["2018-01-02", "2020-01-02", "2022-01-04", "2024-01-02"]


def check_historical_consistency(
    symbols: list[str],
    sources: list[str],
    method: str = "stock_daily",
    anchor_dates: list[str] | None = None,
) -> dict[str, Any]:
    config_ctor = ALL_CONFIGS.get(method) or ALL_CONFIGS.get(method.removeprefix("get_"))
    if config_ctor is None:
        return {"error": f"Unknown method '{method}'", "results": {}}
    config = config_ctor()
    dates = anchor_dates or ANCHOR_DATES
    lookback = 5

    results: dict[str, list[dict]] = {}
    for sym in symbols:
        sym_results = []
        for ad in dates:
            ad_dt = datetime.strptime(ad, "%Y-%m-%d")
            start = (ad_dt - timedelta(days=lookback)).strftime("%Y-%m-%d")
            end = ad_dt.strftime("%Y-%m-%d")

            fr = fetch_from_sources(
                sources, config.method, sym, start_date=start, end_date=end
            )
            summary = compare_sources(fr, config, symbol=sym)

            has_data = False
            for res in fr.values():
                if res.data is not None and not res.data.empty:
                    df = res.data.copy()
                    if isinstance(df.index, pd.DatetimeIndex):
                        df = df.reset_index()
                    date_col = _find_date_col(df)
                    if date_col and ad in df[date_col].astype(str).str[:10].values:
                        has_data = True
                        break

            sym_results.append(
                {
                    "anchor_date": ad,
                    "summary": summary,
                    "has_data": has_data,
                }
            )
        results[sym] = sym_results
    return {"results": results, "anchor_dates": dates, "method": method}


def check_timeseries_correlation(
    symbol: str,
    sources: list[str],
    method: str = "get_stock_daily",
    end_date: str | None = None,
    count: int = 60,
) -> dict[str, Any]:
    fr = fetch_from_sources(sources, method, symbol, end_date=end_date, count=count)
    aligned = align_dataframes(fr)
    source_names = list(aligned.keys())

    correlations = {}
    for sa, sb in [
        (source_names[i], source_names[j])
        for i in range(len(source_names))
        for j in range(i + 1, len(source_names))
    ]:
        df_a, df_b = aligned[sa], aligned[sb]
        merged = df_a.merge(
            df_b,
            on=_find_date_col(df_a) or "date",
            suffixes=(f"_{sa}", f"_{sb}"),
            how="inner",
        )
        close_a = f"close_{sa}"
        close_b = f"close_{sb}"
        if close_a in merged.columns and close_b in merged.columns:
            corr = merged[close_a].corr(merged[close_b])
            n_points = len(merged)
            valid_corr = not pd.isna(corr)
            correlations[f"{sa} vs {sb}"] = {
                "pearson_r": round(float(corr), 6) if valid_corr else None,
                "n_overlap": n_points,
                "pass": bool(valid_corr and float(corr) >= 0.999),
            }

    return {
        "symbol": symbol,
        "method": method,
        "correlations": correlations,
    }
