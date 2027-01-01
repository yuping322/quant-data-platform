"""Dated market evidence for missing FullA fields. No live lookup or write here."""

from __future__ import annotations

from functools import lru_cache

import duckdb
import numpy as np
import pandas as pd

from qdata.time_utils import parse_date_series
from scripts.fulla_coverage import files_for, read
from scripts.fulla_sessions import UNIT_VERSION

TARGETS = {
    "block_trade",
    "block_deal_summary",
    "north_holdings",
    "stock_hot_rank",
    "stock_weekly",
    "stock_monthly",
    "limit_down_pool",
    "limit_up_pool",
    "option_stats",
}
INPUTS = {"stock_daily", "trading_calendar", "stock_info", "etf_list", "limit_data"}
_BAR = {"open": "first", "high": "max", "low": "min", "close": "last", "volume": "sum", "amount": "sum"}
_DAILY = [*_BAR, "turnover_rate", "change", "change_pct", "pre_close"]
_PREMIUM = ["premium_amount", "discount_amount", "premium_ratio", "discount_ratio"]


def _col(frame, key):
    return frame[key] if key in frame else pd.Series(np.nan, index=frame.index)


def _number(frame, key):
    x = pd.to_numeric(_col(frame, key), errors="coerce").astype(float)
    return x.where(np.isfinite(x))


def _indexed(frame, days, code):
    keys = pd.MultiIndex.from_arrays([days, code.astype("string")], names=["day", "code"])
    unique = days.notna() & code.notna() & code.astype("string").str.strip().ne("") & ~keys.duplicated(False)
    return frame.set_axis(keys).loc[unique.to_numpy(dtype=bool, na_value=False)]


def _match(ref, keys):
    index = pd.MultiIndex.from_frame(keys)
    return ref.reindex(index).set_axis(keys.index)


def _time(values):
    # limit_data.first_time is the field used by fulla_derived for the down pool.
    raw = values.astype("string").str.strip()
    clock = raw.str.replace(r"^(\d\d):(\d\d):(\d\d)$", r"\1\2\3", regex=True)
    valid = clock.str.fullmatch(r"[0-2]\d[0-5]\d[0-5]\d", na=False)
    session = clock.between("092500", "113000") | clock.between("130000", "150000")
    return clock.where(valid & session.fillna(False))


class MarketFields:
    def __init__(self, source, start, stop, client):
        self.source = source
        self.start, self.stop = pd.Timestamp(start), pd.Timestamp(stop)
        self._paths = [str(p) for p in files_for(source, "stock_daily")]
        # The full daily panel contains millions of observations. Keep one year
        # of projected columns, including when processing many small target shards.
        self._daily = lru_cache(maxsize=1)(self._daily_year)
        self._lookup = lru_cache(maxsize=4)(self._reference)

    def _daily_year(self, year):
        empty = pd.DataFrame(columns=["day", "code", *_DAILY]).set_index(["day", "code"])
        if not self._paths:
            return empty
        with duckdb.connect(config={"threads": 2, "memory_limit": "1GB"}) as db:
            bars = db.read_parquet(self._paths, union_by_name=True, hive_partitioning=False)
            if not {"symbol", "date", "adjust", "close"} <= set(bars.columns):
                return empty
            cols = ", ".join(f'"{c}"' for c in _DAILY if c in bars.columns)
            day = "date"
            if str(bars.types[bars.columns.index("date")]) != "DATE":
                day = "coalesce(try_cast(date::varchar as date), try_strptime(date::varchar, '%Y%m%d')::date)"
            rows = (
                bars.filter("adjust = 'none'")
                .project(f"symbol, {day} as day, {cols}")
                .filter(f"day between date '{int(year)}-01-01' and date '{int(year)}-12-31'")
                .df()
            )
        values = pd.DataFrame({c: _number(rows, c) for c in _DAILY})
        return _indexed(values, parse_date_series(rows.day), rows.symbol).sort_index()

    def _reference(self, name):
        frame = read(self.source, name)
        if name == "block_trade":
            return self._block_totals(frame)
        if name in ("north_holdings", "block_deal_summary"):
            # A target key can be repeated in a different historical shard.
            day = parse_date_series(_col(frame, "date"))
            code = _col(frame, "symbol").astype("string") if name == "north_holdings" else None
            index = pd.MultiIndex.from_arrays([day, code]) if code is not None else pd.Index(day)
            return index[index.duplicated(keep=False)]
        if name == "trading_calendar":
            flags = (
                _col(frame, "is_trading_day")
                .astype("string")
                .str.lower()
                .map({"true": True, "1": True, "1.0": True, "false": False, "0": False, "0.0": False})
            )
            flags.index = parse_date_series(_col(frame, "date"))
            return flags.loc[~flags.index.duplicated(False)]
        if name == "limit_data":
            frame = frame.loc[_col(frame, "limit_type").eq("D")]
            first = _time(_col(frame, "first_time"))
            last = _col(frame, "last_time")
            times = first.where(last.isna() | first.le(_time(last)))
            return _indexed(times, parse_date_series(_col(frame, "date")), _col(frame, "symbol"))

        etf = name == "etf_list"
        day = parse_date_series(_col(frame, "fetch_date"))
        text = _col(frame, "name").astype("string").str.strip()
        valid = ~text.str.lower().isin(["", "-", "--", "none", "nan", "null"])
        for field, bound in [("listing_date" if etf else "list_date", day.ge), ("delist_date", day.le)]:
            stamp = _col(frame, field)
            valid &= stamp.isna() | bound(parse_date_series(stamp))
        return _indexed(text.where(valid), day, _col(frame, "etf_code" if etf else "symbol"))

    def _closes(self, keys):
        close = pd.Series(np.nan, index=keys.index)
        for year, batch in keys.groupby(keys.day.dt.year):
            close.loc[batch.index] = _match(self._daily(year).close, batch).astype(float)
        return close.where(close.gt(0))

    def _hold_amount(self, data, keys):
        # The contract records Stock Connect holdings in shares and value in CNY.
        shares = _number(data, "holding_shares")
        valid = keys.code.str.fullmatch(r"[0-9]{6}\.(?:SH|SZ)", na=False)
        valid &= ~keys.duplicated(keep=False) & ~pd.MultiIndex.from_frame(keys).isin(
            self._lookup("north_holdings")
        )
        valid &= shares.ge(0) & shares.mod(1).eq(0)
        valid &= _col(data, "holding_ratio").isna() | _number(data, "holding_ratio").between(0, 100)
        amount = shares.where(valid) * self._closes(keys)
        return amount.where(np.isfinite(amount))

    def _block_totals(self, trades):
        """Use the existing daily formula only on intact, unit-verified trade groups."""
        from scripts.fulla_views import block_summary

        empty = pd.DataFrame(columns=["total_amount", *_PREMIUM], dtype=float)
        if trades.empty or not {"date", "symbol", "rank", "_unit_version"} <= set(trades):
            return empty
        days = parse_date_series(trades.date)
        if days.isna().any():
            return empty
        selected = days.between(self.start, self.stop)
        if files_for(self.source, "block_deal_summary"):
            targets = read(self.source, "block_deal_summary", ["date"])
            selected &= days.isin(parse_date_series(targets.date))
        rows = trades.loc[selected].copy()
        if rows.empty:
            return empty
        rows["date"] = days.loc[selected]
        rows["symbol"] = rows.symbol.astype("string")
        for col in ("price", "amount", "volume", "rank"):
            rows[col] = _number(rows, col)
        valid = rows._unit_version.eq(UNIT_VERSION).fillna(False)
        valid &= rows[["price", "amount", "volume"]].gt(0).all(axis=1)
        valid &= rows["rank"].ge(0) & rows["rank"].mod(1).eq(0)
        valid &= ~rows.duplicated(["date", "symbol", "rank"], keep=False)
        valid &= _col(rows, "trade_count").isna() | _number(rows, "trade_count").eq(1)
        keys = pd.DataFrame({"day": rows.date, "code": rows.symbol})
        close = self._closes(keys)
        valid &= close.notna() & (_col(rows, "close").isna() | _number(rows, "close").eq(close))
        keep = valid.groupby(rows.date).transform("all")
        if not keep.any():
            return empty
        bars = rows.loc[keep, ["date", "symbol"]].assign(close=close.loc[keep]).drop_duplicates()
        return block_summary(rows.loc[keep], bars).set_index("date")

    def _block_candidates(self, data, days):
        totals = self._lookup("block_trade").reindex(days).set_axis(data.index)
        valid = _col(data, "_unit_version").eq(UNIT_VERSION).fillna(False)
        valid &= ~days.duplicated(keep=False) & ~days.isin(self._lookup("block_deal_summary"))
        valid &= totals.total_amount.gt(0) & np.isfinite(totals).all(axis=1)
        # No partial day, mixed currency scales or contradiction with a recorded split.
        for field in ["total_amount", *_PREMIUM]:
            same = np.isclose(_number(data, field), totals[field], rtol=1e-13, atol=1e-10)
            if field != "total_amount":
                same |= _col(data, field).isna().to_numpy()
            valid &= same
        return {
            field: (totals[field].where(valid), "block_trade.complete_day_unadjusted_close." + field)
            for field in _PREMIUM
        }

    def _daily_change(self, data, keys, hot):
        out = pd.Series(np.nan, index=data.index)
        for year, batch in keys.groupby(keys.day.dt.year):
            rows = data.loc[batch.index]
            bars = _match(self._daily(year), batch).astype(float)
            close = _number(rows, "price" if hot else "close")
            valid = close.gt(0) & np.isclose(close, bars.close, rtol=1e-10, atol=1e-10)
            pct = bars.change_pct
            # THS reports percentages to two decimals. An intraday quote cannot
            # inherit the closing change unless both price and percent agree.
            if hot:
                valid &= np.isclose(_number(rows, "change_pct"), pct, atol=0.00500001, rtol=0)
            previous = bars.pre_close.fillna(bars.close - bars.change)
            valid &= previous.isna() | (
                previous.gt(0) & np.isclose((bars.close / previous - 1) * 100, pct, atol=0.00500001, rtol=0)
            )
            valid &= bars.change.isna() | np.isclose(bars.close - previous, bars.change, rtol=1e-9, atol=1e-9)
            out.loc[batch.index] = (bars.change if hot else pct).where(valid)
        return out

    def _turnover(self, data, keys, freq):
        out = pd.Series(np.nan, index=data.index)
        calendar = self._lookup("trading_calendar")
        for day, batch in keys.groupby("day"):
            period = day.to_period(freq)
            weekdays = pd.bdate_range(period.start_time, period.end_time)
            flags = calendar.reindex(weekdays)
            if flags.isna().any():
                continue
            sessions = weekdays[flags.to_numpy(dtype=bool)]
            if sessions.empty or sessions[-1] != day:
                continue
            parts = []
            for year in sessions.year.unique():
                bars = self._daily(year)
                if not bars.empty:
                    parts.append(bars.loc[bars.index.get_level_values("day").isin(sessions)])
            if not parts:
                continue
            bars = pd.concat(parts).dropna(subset=[*_BAR, "turnover_rate"])
            prices = bars[["open", "high", "low", "close"]]
            valid = (
                prices.gt(0).all(axis=1)
                & bars.high.eq(prices.max(axis=1))
                & bars.low.eq(prices.min(axis=1))
                & bars[["volume", "amount", "turnover_rate"]].ge(0).all(axis=1)
            )
            grouped = bars.loc[valid].groupby(level="code")
            summary = grouped.agg({**_BAR, "turnover_rate": "sum"})
            # Same period definition and OHLCV as fulla_derived.periods. A
            # missing/suspended day or a repeated key invalidates the whole sum.
            summary = summary.loc[grouped.size().eq(len(sessions))].reindex(batch.code).set_axis(batch.index)
            rows = data.loc[batch.index]
            matched = _col(rows, "adjust").eq("none")
            for field in _BAR:
                matched &= np.isclose(_number(rows, field), summary[field], rtol=1e-10, atol=1e-8)
            out.loc[batch.index] = summary.turnover_rate.where(matched)
        return out

    def candidates(self, name, data):
        if name not in TARGETS:
            return {}
        days = parse_date_series(_col(data, "date"))
        code = _col(data, "underlying_code" if name == "option_stats" else "symbol").astype("string")
        keys = pd.DataFrame({"day": days.where(days.between(self.start, self.stop)), "code": code})
        result = {}
        if name == "north_holdings":
            result["hold_amount"] = (
                self._hold_amount(data, keys),
                "holding_shares.same_day_unadjusted_close.cny",
            )
        if name == "block_deal_summary":
            return self._block_candidates(data, keys.day)
        if name in {"limit_down_pool", "limit_up_pool", "block_trade", "option_stats"}:
            etf = name == "option_stats"
            parent = "etf_list" if etf else "stock_info"
            result["underlying_name" if etf else "name"] = (
                _match(self._lookup(parent), keys),
                f"{parent}.same_day_name",
            )
        if name == "limit_down_pool":
            result["limit_time"] = (_match(self._lookup("limit_data"), keys), "limit_data.down_first_time")
        if name in {"stock_hot_rank", "block_trade"}:
            hot = name == "stock_hot_rank"
            field = "change" if hot else "change_pct"
            result[field] = (self._daily_change(data, keys, hot), f"stock_daily.unadjusted_{field}")
        if name in {"stock_weekly", "stock_monthly"}:
            freq = "W-FRI" if name == "stock_weekly" else "M"
            result["turnover_rate"] = (
                self._turnover(data, keys, freq),
                "stock_daily.complete_period_sum_daily_ratios",
            )
        return result
