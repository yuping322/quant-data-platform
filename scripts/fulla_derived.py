"""Calendar-bounded views. Use the original prices and units of FullA."""

import duckdb
import pandas as pd

from scripts.fulla_coverage import files_for, read


def recent(source, name, start, end):
    files = [str(p) for p in files_for(source, name)]
    with duckdb.connect(config={"threads": 2, "memory_limit": "1GB"}) as db:
        return db.execute(
            """
            SELECT * FROM read_parquet(?, hive_partitioning=false,union_by_name=true)
            WHERE cast(date AS DATE) BETWEEN ? AND ?
        """,
            [files, start, end],
        ).df()


def periods(prices, calendar, end, code, freq):
    """Emit only completed periods, including holiday-shortened trading weeks."""
    dates = pd.DatetimeIndex(pd.to_datetime(calendar).unique()).sort_values()
    freq_key = dates.to_period(freq)
    bounds = pd.DataFrame({"stamp": dates, "period": freq_key}).groupby("period").stamp.agg(["min", "max"])
    first = pd.Timestamp(prices.date.min())
    valid = bounds[
        (bounds["min"] >= first) & (bounds["max"] <= pd.Timestamp(end)) & (bounds.index < freq_key[-1])
    ]
    prices = prices.copy()
    prices["date"] = pd.to_datetime(prices.date)
    prices["period"] = prices.date.dt.to_period(freq)
    prices = prices[prices.period.isin(valid.index)].sort_values("date")
    if prices.duplicated([code, "date"]).any():
        raise ValueError("duplicate bars")
    if code == "symbol":
        prices = prices[prices.adjust.eq("none")]
    grouped = prices.groupby([code, "period"], as_index=False)
    result = grouped.agg(
        open=("open", "first"),
        high=("high", "max"),
        low=("low", "min"),
        close=("close", "last"),
        volume=("volume", "sum"),
        amount=("amount", "sum"),
    )
    result["date"] = result.period.map(valid["max"])
    if code == "symbol":
        result["adjust"] = "none"
    return result.drop(columns="period")


def derive(source, name, start, end, calendar):
    if name == "index_components":
        return read(source, "index_weight", ["index_code", "date", "symbol"])
    if name == "index_valuation":
        base = recent(source, "index_daily_basic", start, end)
        return base.dropna(subset=["pe", "pb"], how="all")
    if name == "market_spot":
        stock = recent(source, "stock_daily", start, end)
        values = recent(source, "stock_valuation", start, end)
        data = stock.merge(values, on=["symbol", "date"], validate="1:1", suffixes=("", "_val"))
        data["turnover_rate"] = data.turnover_ratio
        return data
    if name == "index_spot":
        return recent(source, "index_daily", start, end)
    if name in ("limit_up_pool", "limit_down_pool", "limit_stats"):
        bars = recent(source, "limit_data", start, end)
        if not set(bars.limit_type.unique()) <= set("UDZ"):
            raise ValueError("unknown limit category")
        if name == "limit_stats":
            return (
                bars.groupby(["date", "limit_type"])
                .size()
                .unstack(fill_value=0)
                .reindex(columns=list("UDZ"), fill_value=0)
                .rename(columns={"U": "limit_up_count", "D": "limit_down_count", "Z": "break_upboard_count"})
                .reset_index()
            )
        if name == "limit_up_pool":
            return (
                bars[bars.limit_type.eq("U")]
                .rename(columns={"first_time": "first_limit_time", "last_time": "last_limit_time"})
                .assign(pool_type="today")
            )
        return bars[bars.limit_type.eq("D")].rename(columns={"first_time": "limit_time"})
    if name in ("macro_series", "macro_indicator"):
        parts = []
        for ds in [
            "gdp_data",
            "shibor_rate",
            "m2_supply",
            "social_financing",
            "pmi_index",
            "ppi_data",
            "cpi_data",
        ]:
            data = read(source, ds)
            for col in data.select_dtypes(include="number"):
                if col.startswith("_"):
                    continue
                parts.append(
                    data[["date", col]].rename(columns={col: "value"}).assign(indicator=ds + "." + col)
                )
        return pd.concat(parts, ignore_index=True).dropna()
    family, interval = name.split("_")
    return periods(
        recent(source, family + "_daily", start, end),
        calendar,
        end,
        "symbol" if family == "stock" else "index_code",
        "W-FRI" if interval == "weekly" else "M",
    )
