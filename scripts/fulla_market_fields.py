"""Dated market evidence for missing FullA fields. No writes here."""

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
INPUTS = {
    "stock_daily",
    "trading_calendar",
    "stock_info",
    "etf_list",
    "limit_data",
    "name_history",
    "etf_hist",
    "convert_bond_hist",
}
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


def _bar_date(bars):
    if str(bars.types[bars.columns.index("date")]) == "DATE":
        return "date"
    return "coalesce(try_cast(date::varchar as date), try_strptime(date::varchar, '%Y%m%d')::date)"


def _time(values):
    # limit_data.first_time is the field used by fulla_derived for the down pool.
    raw = values.astype("string").str.strip()
    clock = raw.str.replace(r"^(\d\d):(\d\d):(\d\d)$", r"\1\2\3", regex=True)
    clock = clock.str.replace(r"^(9\d{4})$", r"0\1", regex=True)
    valid = clock.str.fullmatch(r"[0-2]\d[0-5]\d[0-5]\d", na=False)
    session = clock.between("092500", "113000") | clock.between("130000", "150000")
    return clock.where(valid & session.fillna(False))


def _name(series):
    text = series.astype("string").str.strip()
    return text.mask(text.str.lower().isin(["", "-", "--", "none", "nan", "null"]))


def _intervals(frame, client, stop):
    """Keep every local change as a boundary, even if it cannot prove a name."""
    starts = parse_date_series(_col(frame, "effective_date")).astype("datetime64[ns]")
    changes = pd.DataFrame(
        {
            "code": _col(frame, "symbol").astype("string"),
            "start": starts,
            "history_name": _name(_col(frame, "new_name")),
            "ann": parse_date_series(_col(frame, "ann_date")),
            "end": parse_date_series(_col(frame, "end_date")),
        }
    )
    changes = changes.loc[changes.code.notna() & starts.le(stop)].copy()
    if changes.empty:
        return changes
    unique = ~changes.duplicated(["code", "start"], keep=False)
    changes["ambiguous"] = ~unique
    # The contract normally projects away both dates. Only restore them from
    # the same issuer, effective date and exact name in a unique disclosure.
    if not {"ann_date", "end_date"} <= set(frame) and hasattr(client, "pages"):
        raw = client.pages(
            "namechange",
            start_date=changes.start.min().strftime("%Y%m%d"),
            end_date=stop.strftime("%Y%m%d"),
            fields="ts_code,name,start_date,end_date,ann_date",
            limit=1000,
            max_pages=50,
        )
        dates = pd.DataFrame(
            {
                "name": _name(_col(raw, "name")),
                "ann": parse_date_series(_col(raw, "ann_date")),
                "end": parse_date_series(_col(raw, "end_date")),
            }
        )
        raw_start = parse_date_series(_col(raw, "start_date")).astype("datetime64[ns]")
        raw_code = _col(raw, "ts_code").astype("string")
        ref = _indexed(dates, raw_start, raw_code)
        matched = _match(ref, changes[["start", "code"]])
        unique &= changes.history_name.eq(matched.name).fillna(False)
        for col, source in (("ann", "ann_date"), ("end", "end_date")):
            if source in frame:
                unique &= changes[col].eq(matched[col])
            else:
                changes[col] = matched[col]
        # A change omitted from the archive can invalidate a local interval,
        # but cannot supply a name without a corresponding historical key.
        recorded = pd.MultiIndex.from_frame(changes[["start", "code"]])
        returned = pd.MultiIndex.from_arrays([raw_start, raw_code])
        changes["ambiguous"] |= ~unique & recorded.isin(returned)
        additional = ~returned.isin(recorded)
        if additional.any():
            extra = dates.loc[additional & raw_start.notna() & raw_code.notna()].copy()
            extra = extra.rename(columns={"name": "history_name"}).assign(
                code=raw_code.loc[extra.index], start=raw_start.loc[extra.index]
            )
            extra["ambiguous"] = extra.duplicated(["code", "start"], keep=False)
            changes = pd.concat(
                [changes.assign(valid_key=unique), extra.assign(valid_key=False)], ignore_index=True
            )
            unique = changes.pop("valid_key")
    changes["valid"] = unique & changes.ann.notna() & changes.end.ge(changes.start)
    changes = changes.sort_values("start")
    # An earlier, still active interval invalidates any overlapping period.
    ends = changes.end.astype("datetime64[ns]").fillna(pd.Timestamp.min)
    changes["previous_end"] = ends.groupby(changes.code).cummax().groupby(changes.code).shift()
    return changes


class MarketFields:
    def __init__(self, source, start, stop, client):
        self.source = source
        self.start, self.stop = pd.Timestamp(start), pd.Timestamp(stop)
        self.client = client
        self.diagnostics = {}
        self._limit_days = {}
        self._history = lru_cache(maxsize=1)(
            lambda: _intervals(read(source, "name_history"), client, self.stop)
        )
        self._paths = [str(p) for p in files_for(source, "stock_daily")]
        # The full daily panel contains millions of observations. Keep one year
        # of projected columns, including when processing many small target shards.
        self._daily = lru_cache(maxsize=1)(self._daily_year)
        self._lookup = lru_cache(maxsize=4)(self._reference)

    def _count(self, table, **counts):
        stats = self.diagnostics.setdefault(table, {})
        for key, value in counts.items():
            stats[key] = stats.get(key, 0) + int(value)

    def _daily_year(self, year):
        empty = pd.DataFrame(columns=["day", "code", *_DAILY]).set_index(["day", "code"])
        if not self._paths:
            return empty
        with duckdb.connect(config={"threads": 2, "memory_limit": "1GB"}) as db:
            bars = db.read_parquet(self._paths, union_by_name=True, hive_partitioning=False)
            if not {"symbol", "date", "adjust", "close"} <= set(bars.columns):
                return empty
            cols = ", ".join(f'"{c}"' for c in _DAILY if c in bars.columns)
            day = _bar_date(bars)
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
            return frame

        etf = name == "etf_list"
        day = parse_date_series(_col(frame, "fetch_date"))
        text = _name(_col(frame, "name"))
        valid = text.notna()
        for field, bound in [("listing_date" if etf else "list_date", day.ge), ("delist_date", day.le)]:
            stamp = _col(frame, field)
            valid &= stamp.isna() | bound(parse_date_series(stamp))
        code = _col(frame, "etf_code" if etf else "symbol")
        if etf:
            return _indexed(text.where(valid), day, code)
        # A duplicate snapshot must not turn into a free pass for another feed.
        duplicated = pd.MultiIndex.from_arrays([day, code]).duplicated(False)
        refs = pd.DataFrame({"name": text, "blocked": ~valid | duplicated})
        refs.index = pd.MultiIndex.from_arrays([day, code.astype("string")])
        return refs.loc[day.notna().to_numpy() & ~refs.index.duplicated()]

    def _names(self, name, keys, direct):
        snapshot = _match(self._lookup("stock_info"), keys)
        blocked = snapshot.blocked.eq(True) | (
            snapshot.name.notna() & direct.notna() & direct.ne(snapshot.name)
        )
        result = snapshot.name.fillna(direct)
        changes = self._history()
        dated = keys.dropna().copy()
        if not changes.empty and not dated.empty:
            dated["day"] = dated.day.astype("datetime64[ns]")
            dated["pos"] = dated.index
            matched = (
                pd.merge_asof(
                    dated.sort_values("day"),
                    changes,
                    by="code",
                    left_on="day",
                    right_on="start",
                )
                .set_index("pos")
                .reindex(keys.index)
            )
            observed = matched.valid.eq(True) & matched.day.le(matched.end) & matched.day.ge(matched.ann)
            overlaps = matched.day.le(matched.previous_end)
            blocked |= overlaps | (
                matched.history_name.notna()
                & (matched.day.le(matched.end) | matched.end.isna() | matched.day.eq(matched.start))
                & (
                    matched.ambiguous.eq(True)
                    | matched.day.lt(matched.ann)
                    | (result.notna() & result.ne(matched.history_name))
                )
            )
            candidate = matched.history_name.where(observed & ~overlaps)
            self._count(name, announced_history=candidate.notna().sum())
            result = result.fillna(candidate)
        self._count(name, same_day=snapshot.name.notna().sum(), name_blocked=blocked.sum())
        return result.mask(blocked)

    def _pool(self, name, data, keys):
        kind = "D" if name == "limit_down_pool" else "U"
        frame = self._lookup("limit_data")
        parent = frame.loc[_col(frame, "limit_type").eq(kind)]
        ref = _indexed(parent, parse_date_series(_col(parent, "date")), _col(parent, "symbol"))
        original = _match(ref, keys)
        first = _col(original, "first_time").astype("string")
        last = _col(original, "last_time").astype("string")
        direct = pd.Series(pd.NA, index=data.index, dtype="string")
        turnover = _number(data, "turnover_rate")
        comparable = turnover.notna() & turnover.eq(_number(original, "turnover_rate"))
        blocked = turnover.notna() & _col(original, "turnover_rate").notna() & ~comparable
        if hasattr(self.client, "pages"):
            for day, batch in keys.loc[comparable].groupby("day"):
                if day not in self._limit_days:
                    if len(self._limit_days) >= 60:
                        continue
                    raw = self.client.pages(
                        "limit_list_d",
                        trade_date=day.strftime("%Y%m%d"),
                        limit=1000,
                        fields="ts_code,trade_date,limit,name,turnover_ratio,first_time,last_time",
                    )
                    if not raw.empty and not parse_date_series(_col(raw, "trade_date")).eq(day).all():
                        raise ValueError("Unexpected date for limit_list_d")
                    self._limit_days[day] = raw
                raw = self._limit_days[day]
                selected = raw.loc[_col(raw, "limit").eq(kind)]
                indexed = _indexed(
                    selected, parse_date_series(_col(selected, "trade_date")), _col(selected, "ts_code")
                )
                panel = _match(indexed, batch)
                same = _number(panel, "turnover_ratio").eq(turnover.loc[batch.index])
                for col in ("first_time", "last_time"):
                    stored, actual = _col(original, col).loc[batch.index], _col(panel, col)
                    same &= stored.isna() | _time(stored).eq(_time(actual)).fillna(False)
                    same &= actual.isna() | _time(actual).notna()
                begin, finish = _time(_col(panel, "first_time")), _time(_col(panel, "last_time"))
                same &= begin.isna() | finish.isna() | begin.le(finish)
                direct.loc[batch.index] = _name(_col(panel, "name")).where(same)
                if kind == "D":
                    first = first.fillna(_col(panel, "first_time").astype("string").where(same))
                    last = last.fillna(_col(panel, "last_time").astype("string").where(same))
                blocked.loc[batch.index] |= _col(panel, "ts_code").notna() & ~same
        time = _time(first)
        time = time.where(~blocked & (last.isna() | time.le(_time(last))))
        self._count(
            name,
            matching_turnover=comparable.sum(),
            direct_name=direct.notna().sum(),
            first_reported=first.notna().sum(),
            first_valid=time.notna().sum(),
        )
        return direct, time, blocked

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
        close = self._closes(keys)
        self._count(
            "north_holdings",
            mainland_codes=keys.code.str.fullmatch(r"[0-9]{6}\.(?:SH|SZ)", na=False).sum(),
            hk_codes=keys.code.str.endswith(".HK", na=False).sum(),
            valid_holdings=valid.sum(),
            priced_holdings=(valid & close.notna()).sum(),
        )
        amount = shares.where(valid) * close
        return amount.where(np.isfinite(amount))

    def _block_closes(self, keys):
        """Use native prices for funds and convertibles, never as stock proxies."""
        close = self._closes(keys)
        for table, field, pattern in (
            ("etf_hist", "etf_code", r"(?:5\d{5}\.SH|1[56]\d{4}\.SZ)"),
            ("convert_bond_hist", "symbol", r"(?:11\d{4}\.SH|12\d{4}\.SZ)"),
        ):
            selected = keys.code.str.fullmatch(pattern, na=False)
            if not selected.any():
                continue
            paths = [str(p) for p in files_for(self.source, table)]
            eligible = keys.loc[selected & close.isna()]
            close.loc[selected] = np.nan
            if not paths or eligible.empty:
                continue
            with duckdb.connect(config={"threads": 2, "memory_limit": "1GB"}) as db:
                bars = db.read_parquet(paths, union_by_name=True, hive_partitioning=False)
                if not {field, "date", "close", "amount", "volume"} <= set(bars.columns):
                    continue
                if "adjust" in bars.columns:
                    bars = bars.filter("adjust = 'none'")
                start, stop = eligible.day.min().date(), eligible.day.max().date()
                rows = (
                    bars.project(f'{field} as code, {_bar_date(bars)} as day, "close", amount, volume')
                    .filter(f"day between date '{start}' and date '{stop}'")
                    .df()
                )
            active = _number(rows, "volume").gt(0) & _number(rows, "amount").gt(0)
            prices = _number(rows, "close")
            reference = _indexed(prices.where(active & prices.gt(0)), parse_date_series(rows.day), rows.code)
            close.loc[eligible.index] = _match(reference, eligible)
            self._count("block_deal_summary", **{table + "_matched": close.loc[eligible.index].notna().sum()})
        return close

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
        close = self._block_closes(keys)
        valid &= close.notna() & (_col(rows, "close").isna() | _number(rows, "close").eq(close))
        keep = valid.groupby(rows.date).transform("all")
        self._count(
            "block_deal_summary",
            trades=len(rows),
            missing_prices=close.isna().sum(),
            unpriced_funds=(
                close.isna() & rows.symbol.str.fullmatch(r"(?:5\d{5}\.SH|1[56]\d{4}\.SZ)", na=False)
            ).sum(),
            unpriced_bonds=(
                close.isna() & rows.symbol.str.fullmatch(r"(?:1[01]\d{4}\.SH|1[23]\d{4}\.SZ)", na=False)
            ).sum(),
            missing_units=rows._unit_version.ne(UNIT_VERSION).fillna(True).sum(),
            complete_days=rows.date.loc[keep].nunique(),
        )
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
        if name == "option_stats":
            result["underlying_name"] = (_match(self._lookup("etf_list"), keys), "etf_list.same_day_name")
        if name in {"limit_down_pool", "limit_up_pool", "block_trade"}:
            direct = pd.Series(pd.NA, index=data.index, dtype="string")
            blocked = pd.Series(False, index=data.index)
            method = "stock_info.same_day_or_name_history.announced_interval"
            if name != "block_trade":
                direct, times, blocked = self._pool(name, data, keys)
                method += "_or_limit_list_d.same_day"
                if name == "limit_down_pool":
                    result["limit_time"] = (times, "limit_data_or_limit_list_d.down_first_time")
            result["name"] = (self._names(name, keys, direct).mask(blocked), method)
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
