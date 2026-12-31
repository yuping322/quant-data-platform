"""Append missing post-close cross sections to the existing FullA coarse lake.

FullA has one unadjusted bar per symbol. Use contract units, including
fractional turnover, shares and CNY. Never mutate existing shards.
"""

from __future__ import annotations

import os
import time
import uuid
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from qdata.contracts import DEFAULT_CONTRACTS
from qdata.storage._parquet import _schema_to_arrow_type, is_valid_parquet_file

UNIT_VERSION = "shares-cny-ratio-v1"

APIS = {
    "stock_daily": "daily",
    "stock_valuation": "daily_basic",
    "adj_factor": "adj_factor",
    "stk_limit_price": "stk_limit",
    "etf_hist": "fund_daily",
    "money_flow": "moneyflow",
    "convert_bond_hist": "cb_daily",
    "industry_daily": "sw_daily",
    "index_daily_basic": "index_dailybasic",
    "index_daily": "index_daily",
    "limit_data": "limit_list_d",
    "dragon_tiger": "top_list",
    "block_trade": "block_trade",
    "north_money": "moneyflow_hsgt",
    "margin_trading": "margin_detail",
}
MIN_ROWS = {
    "stock_daily": 4000,
    "stock_valuation": 4000,
    "adj_factor": 4000,
    "stk_limit_price": 4000,
    "money_flow": 4000,
    "margin_trading": 2000,
    "etf_hist": 1000,
    "index_daily": 10,
    "index_daily_basic": 10,
    "industry_daily": 100,
    "convert_bond_hist": 100,
}


class ExpiredCalendar(ValueError):
    """The cached calendar does not cover the requested cutoff."""


def sessions(root, today, requested):
    files = [
        root / "meta/trading_calendar.parquet",
        *sorted((root / "meta/trading_calendar").glob("*.parquet")),
    ]
    frame = pd.concat([pd.read_parquet(path) for path in files], ignore_index=True)
    dates = pd.to_datetime(frame.date)
    if dates.max().date() < today:
        raise ExpiredCalendar("Trading calendar expired")
    opened = frame.is_trading_day.astype(str).str.lower().isin(["1", "true", "1.0"])
    days = sorted(
        set(dates[opened & (dates.dt.day_of_week < 5) & (dates.dt.date <= today)].dt.strftime("%Y-%m-%d"))
    )
    if not days or (requested and requested not in days):
        raise ValueError("No confirmed closed trading session for requested date")
    return days


def _extend_calendar(root, today, observed, pro):
    # A weekly extension may have missed the release of next year's calendar.
    # Use the same validation and immutable shard format before selecting sessions.
    from qdata.providers import TushareProvider
    from scripts.fulla_coverage import append
    from scripts.fulla_supplement import Refresh

    provider = TushareProvider(pro_api=pro, min_interval_sec=0.34)
    refresh = Refresh(root, today, observed, 0, provider._call)
    frame, origin = refresh.inputs("trading_calendar")
    dates = pd.to_datetime(frame.date)
    if dates.duplicated().any() or dates.max().date() < today:
        raise ExpiredCalendar("Calendar extension did not uniquely cover the cutoff")
    result = append(root, "trading_calendar", frame, origin)
    if result["state"] != "ok" or result["added"] != len(frame):
        raise ExpiredCalendar("Failed to append the complete calendar extension")
    print(f"Extended trading calendar through {dates.max().date()}", flush=True)
    return result


class EmptyBatch(ValueError):
    """A valid provider response with no session records."""


def _fetch_pages(pro, api, day, params):
    stamp = day.replace("-", "")
    request = getattr(pro, api)
    frame = request(trade_date=stamp, **params)
    if frame is None or frame.empty:
        raise EmptyBatch(f"{api} empty for {day}")
    # The SDK discards pagination metadata. Probe round-number responses at
    # common row limits and reject ignored offsets instead of storing a prefix.
    size = 1000
    if len(frame) % size == 0:
        parts = [frame]
        offset = len(frame)
        seen = {tuple(frame.iloc[0].astype(str))}
        for _ in range(20):
            page = request(trade_date=stamp, offset=offset, limit=size, **params)
            if page is None:
                raise ValueError(f"{api} invalid page for {day}")
            if page.empty:
                break
            first = tuple(page.iloc[0].astype(str))
            if first in seen or len(page) > size or not page.columns.equals(frame.columns):
                raise ValueError(f"{api} invalid pagination for {day}")
            parts.append(page)
            seen.add(first)
            offset += len(page)
            if len(page) < size:
                break
        else:
            raise ValueError(f"{api} too many pages for {day}")
        frame = pd.concat(parts, ignore_index=True)
    if not frame.trade_date.astype(str).str.replace("-", "", regex=False).eq(stamp).all():
        raise ValueError(f"{api} unexpected date for {day}")
    return frame


def batch(pro, api, day, **params):
    for attempt in range(3):
        try:
            return _fetch_pages(pro, api, day, params)
        except Exception:
            if attempt == 2:
                raise
            time.sleep(2 ** (attempt + 1))


def coverage(directory):
    counts: dict[str, int] = {}
    latest, sample = "", None
    for file in sorted(f for f in directory.glob("*.parquet") if is_valid_parquet_file(f)):
        values = pd.to_datetime(pd.read_parquet(file, columns=["date"]).date)
        if values.empty:
            continue
        end = values.max().strftime("%Y-%m-%d")
        if end > latest:
            latest, sample = end, file
        for d, n in values.value_counts().items():
            key = d.strftime("%Y-%m-%d")
            counts[key] = counts.get(key, 0) + int(n)
    if not sample:
        raise ValueError(f"No existing FullA schema: {directory.name}")
    return counts, sample


def write_shard(directory, sample, day, frame):
    name = directory.name
    if len(frame) < MIN_ROWS.get(name, 1):
        raise ValueError(f"{name} {day} incomplete ({len(frame)})")
    frame = frame.copy()
    frame["date"] = pd.Timestamp(day)
    frame["_source"] = "tushare"
    schema = pq.read_schema(sample).remove_metadata()
    # A historical Arrow null column carries no usable type information.
    contract = DEFAULT_CONTRACTS.get(name)
    for attr in contract.fields:
        if attr.name in frame and attr.name not in schema.names:
            schema = schema.append(pa.field(attr.name, _schema_to_arrow_type(attr.dtype)))
    if "_unit_version" in frame and "_unit_version" not in schema.names:
        schema = schema.append(pa.field("_unit_version", pa.string()))
    columns = {}
    for field in schema:
        values = frame.get(field.name)
        if values is not None and pa.types.is_null(field.type):
            attr = contract.field(field.name)
            if attr is None:
                columns[field.name] = pa.array(values, from_pandas=True)
                continue
            field = pa.field(field.name, _schema_to_arrow_type(attr.dtype))
        if values is None:
            col = pa.nulls(len(frame), type=field.type)
        else:
            if pa.types.is_string(field.type) or pa.types.is_large_string(field.type):
                if field.name in ("date", "pub_date"):
                    values = pd.to_datetime(values).dt.strftime("%Y-%m-%d")
                values = values.astype("string")
            elif pa.types.is_floating(field.type):
                values = pd.to_numeric(values, errors="raise")
            elif pa.types.is_integer(field.type):
                values = pd.to_numeric(values, errors="raise").round().astype("Int64")
            col = pa.array(values, type=field.type, from_pandas=True)
        columns[field.name] = col
    table = pa.table(columns)
    path = directory / (day.replace("-", "_") + ".parquet")
    if path.exists():
        raise ValueError(f"Refusing to replace {path}")
    tmp_path = path.with_name(f".{path.name}.{os.getpid()}.{uuid.uuid4().hex[:8]}.tmp")
    try:
        pq.write_table(table, tmp_path, compression="zstd")
        if pq.read_table(tmp_path).num_rows != len(frame):
            raise ValueError("Read-back count mismatch")
        os.replace(tmp_path, path)
    except Exception:
        tmp_path.unlink(missing_ok=True)
        raise
    print(f"Appended {name} {day} {len(frame)}", flush=True)
    return len(frame)


def _lookup(fetch, api, day, field):
    reference = fetch(api, day)
    if reference.ts_code.isna().any() or reference.ts_code.duplicated().any():
        raise ValueError(f"Ambiguous reference {api} for {day}")
    if "trade_date" in reference:
        stamps = reference.trade_date.astype("string").str.replace("-", "", regex=False)
        if not stamps.eq(day.replace("-", "")).fillna(False).all():
            raise ValueError(f"Unexpected reference date for {api}")
    return pd.to_numeric(reference.set_index("ts_code")[field], errors="raise")


def transform(name, raw, day, fetch):
    f = raw.rename(columns={"ts_code": "symbol", "vol": "volume", "pct_chg": "change_pct"}).copy()
    if name in ("stock_daily", "etf_hist"):
        f["volume"] *= 100
        f["amount"] *= 1000
        if name == "stock_daily":
            f["adjust"] = "none"
            if fetch is not None:
                # Ordinary float turnover, identical to stock_valuation.turnover_ratio.
                rate = _lookup(fetch, "daily_basic", day, "turnover_rate")
                f["turnover_rate"] = f.symbol.map(rate) / 100.0
            f["amplitude"] = (f.high - f.low) / f.pre_close.replace(0, float("nan")) * 100
        else:
            adj = (
                fetch("fund_adj", day).drop_duplicates("ts_code", keep="last").set_index("ts_code").adj_factor
            )
            f["adj_factor"] = f.symbol.map(adj)
            f = f.rename(columns={"symbol": "etf_code", "change_pct": "pct_change"})
    elif name == "convert_bond_hist":
        # The provider can send three zero quotes for a non-trading bond.
        # Keep the settlement close. No open, high or low was observed.
        quotes = ["open", "high", "low"]
        no_trade = f.volume.eq(0) & f.amount.eq(0) & f.close.gt(0) & f[quotes].eq(0).all(axis=1)
        if no_trade.any():
            print(f"Untraded bonds with zero OHL on {day}: {no_trade.sum()}")
            f.loc[no_trade, quotes] = float("nan")
    elif name == "stock_valuation":
        f = f.rename(
            columns={
                "pe": "pe_ratio",
                "pb": "pb_ratio",
                "ps": "ps_ratio",
                "total_mv": "market_cap",
                "circ_mv": "circulating_market_cap",
                "total_share": "total_shares",
                "float_share": "circulating_shares",
                "turnover_rate": "turnover_ratio",
            }
        )
        for col in ["market_cap", "circulating_market_cap", "total_shares", "circulating_shares"]:
            f[col] *= 10000
        if "turnover_ratio" in f:
            f["turnover_ratio"] = pd.to_numeric(f.turnover_ratio, errors="raise") / 100.0
        f["_unit_version"] = UNIT_VERSION
        # Date-level end-of-session valuation, never an intraday disclosure time.
        f["pub_date"] = pd.Timestamp(day)
    elif name == "stk_limit_price":
        f = f.rename(columns={"up_limit": "limit_up_price", "down_limit": "limit_down_price"})
    elif name == "money_flow":
        from qdata.providers.tushare import net_mf_volume_shares

        f["net_inflow"] = f.net_mf_amount * 10000
        if "net_mf_vol" in f:
            f["net_mf_volume_shares"] = net_mf_volume_shares(f.net_mf_vol)
        total = pd.Series(0.0, index=f.index)
        for tag, role in zip(
            ["sm", "md", "lg", "elg"], ["small", "medium", "large", "super_large"], strict=True
        ):
            buy, sell = f["buy_" + tag + "_amount"], f["sell_" + tag + "_amount"]
            f[role + "_net_inflow"] = (buy - sell) * 10000
            total = total + buy + sell
        for col in list(f):
            if col.endswith("net_inflow"):
                f[col + "_pct"] = f[col] / (total * 5000).replace(0, float("nan")) * 100
    elif name == "margin_trading":
        for source, dest in {
            "rzye": "margin_balance",
            "rzmre": "margin_buy",
            "rzche": "margin_repay",
            "rqye": "short_balance",
            "rqmcl": "short_sell",
        }.items():
            f[dest] = f[source]
    elif name == "industry_daily":
        f = f.rename(columns={"symbol": "industry_code", "name": "industry_name", "pct_change": "change_pct"})
    elif name == "limit_data":
        f = f.rename(
            columns={"limit": "limit_type", "float_mv": "float_mkt_cap", "turnover_ratio": "turnover_rate"}
        )
    elif name == "dragon_tiger":
        f = f.rename(columns={"l_buy": "buy_amount", "l_sell": "sell_amount"})
        f["rank"] = f.groupby("symbol").cumcount() + 1
    elif name == "block_trade":
        from qdata.providers.tushare import _normalize_block_trade

        f = _normalize_block_trade(raw.assign(trade_date=day))
        f["_unit_version"] = UNIT_VERSION
        f["trade_count"] = 1
        if fetch is not None:
            prices = _lookup(fetch, "daily", day, "close")
            f["close"] = f.symbol.map(prices.where(prices.gt(0)))
            f["premium_rate"] = (f.price / f.close - 1.0) * 100
    elif name == "north_money":
        from qdata.providers.tushare import _normalize_north_money

        f = _normalize_north_money(raw.assign(trade_date=day))
        f["_unit_version"] = UNIT_VERSION
    elif name.startswith("index_daily"):
        f = f.rename(columns={"symbol": "index_code", "change_pct": "pct_change"})
    return f


def adjustment_gaps(bars, factors):
    """Count missing traded keys and unusable values separately from total source rows."""
    for frame in (bars, factors):
        if frame.ts_code.isna().any() or frame.ts_code.duplicated().any():
            raise ValueError("Invalid adjustment identity")
    values = pd.to_numeric(factors.adj_factor, errors="coerce").astype(float)
    valid = values.gt(0) & values.lt(float("inf"))
    return bars.loc[~bars.ts_code.isin(factors.loc[valid, "ts_code"])], int((~valid).sum())


def _validated_factors(pro, day, bars, *, retry, report):
    # A cross section can initially contain more rows than the stock feed yet
    # still omit a traded code. Re-fetch a whole same-day observation, never
    # merge two partial ones, forward-fill or invent a neutral multiplier.
    waits = (0, 30, 90, 180) if retry else (0,)
    for attempt, delay in enumerate(waits):
        if delay:
            time.sleep(delay)
        factors = batch(pro, "adj_factor", day)
        missing, invalid = adjustment_gaps(bars, factors)
        if missing.empty and invalid == 0:
            if attempt:
                report.setdefault("adjustment_rechecks", {})[day] = {
                    "attempts": attempt + 1,
                    "rows": len(factors),
                    "covered": len(bars),
                }
            return factors
        print(
            f"::warning::Adjustment coverage {day} attempt={attempt + 1} "
            f"missing={len(missing)} invalid={invalid}",
            flush=True,
        )
    raise ValueError(f"Incomplete adjustment coverage on {day}")


def update(root: Path, mode: str, requested: str | None, days: int, *, as_of: date | None = None):
    from functools import lru_cache

    import tushare as ts

    now = datetime.now(ZoneInfo("Asia/Shanghai"))
    today = now.date() - timedelta(days=int(now.hour < 16))
    if as_of is not None:
        today = min(today, as_of)
    pro = ts.pro_api(os.environ["TUSHARE_TOKEN"], timeout=25)
    pro._DataApi__http_url = "https://api.waditu.com/dataapi"
    extension = None
    try:
        calendar = sessions(root, today, requested)
    except ExpiredCalendar:
        if requested:
            raise
        extension = _extend_calendar(root, today, now.date(), pro)
        calendar = sessions(root, today, requested)

    @lru_cache(maxsize=10)
    def fetch(api, day):
        return batch(pro, api, day)

    verified_factors: dict[str, pd.DataFrame] = {}
    report: dict[str, Any] = {"ok": True, "mode": mode, "through": requested or calendar[-1], "tables": {}}
    if extension:
        report["calendar_extension"] = extension
    for name, api in APIS.items():
        directory = root / "daily" / name
        counts, sample = coverage(directory)
        latest = max(counts)
        due = calendar[:-1] if name == "margin_trading" else calendar
        if requested:
            due = [requested]
        # A later shard does not prove earlier sessions were delivered.
        window = max(days, {"daily": 5, "weekly": 10, "monthly": 22}[mode])
        targets = sorted(set(due[-window:]) | {d for d in due if d > latest})
        if name == "north_money" and not requested:
            targets = targets[-max(window, 5) :]
        if len(targets) > 62:
            raise ValueError(f"{name}: over 62 sessions missing, run explicit backfill")
        rows = {}
        print(f"{name}: through {latest}, checking {len(targets)} sessions", flush=True)
        for day in targets:
            if day in counts:
                if counts[day] < MIN_ROWS.get(name, 1):
                    raise ValueError(f"{name} {day} existing partial shard")
                continue
            if name == "index_daily":
                # The all-index endpoint is truncated at 10,000 rows. Request only
                # the existing index universe, never accept an arbitrary subset.
                previous = pd.read_parquet(sample, columns=["date", "index_code"])
                codes = previous.loc[previous.date == previous.date.max(), "index_code"].unique()
                raw = pd.concat([batch(pro, api, day, ts_code=code) for code in codes], ignore_index=True)
                if set(raw.ts_code) != set(codes) or len(raw) != len(codes):
                    raise ValueError(f"Incomplete index universe on {day}")
            elif name == "adj_factor" and day in verified_factors:
                raw = verified_factors.pop(day)
            else:
                try:
                    raw = fetch(api, day)
                except EmptyBatch:
                    if name != "north_money" or requested:
                        raise
                    # Connect and the mainland exchanges have different calendars.
                    # Never turn a missing observation into a zero or a valid session.
                    print(f"::warning::No Connect record for {day}, retaining the last reported date")
                    report.setdefault("unavailable", []).append(f"{name}/{day}")
                    continue
            frame = transform(name, raw, day, fetch)
            if name in ("stock_daily", "stock_valuation", "adj_factor", "money_flow", "stk_limit_price") and (
                frame.symbol.duplicated().any() or frame.symbol.isna().any()
            ):
                raise ValueError(f"{name} duplicate or missing symbols")
            if name == "stock_daily":
                if not frame.close.gt(0).all():
                    raise ValueError(f"Invalid closes on {day}")
                verified_factors[day] = _validated_factors(
                    pro, day, raw, retry=not requested and day == calendar[-1], report=report
                )
            if name == "adj_factor":
                _, invalid = adjustment_gaps(raw, raw)
                if invalid:
                    raise ValueError(f"Invalid adjustment values on {day}")
            if name == "north_money" and frame.north_net_inflow.isna().all():
                # This feed may withhold northbound flows. Do not create a blank
                # partition or infer flows from turnover. Revisit on the next run.
                print(f"::warning::Northbound flow unavailable for {day}")
                report.setdefault("unavailable", []).append(f"{name}/{day}")
                continue
            rows[day] = write_shard(directory, sample, day, frame)
        if name == "north_money" and not requested and due and max([latest, *rows]) < due[-min(5, len(due))]:
            raise ValueError("Connect missing for five consecutive sessions")
        report["tables"][name] = {"through": max([latest, *rows]), "appended": rows}
    return report
