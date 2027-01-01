"""Bind historical Tushare option bars to that day's exchange contract bulletins."""

from __future__ import annotations

import hashlib
import json
from datetime import date
from typing import Any

import numpy as np
import pandas as pd

from qdata.time_utils import parse_date_series

from . import _exchange_options as exchange


def historical_inputs(
    basics: pd.DataFrame, daily: pd.DataFrame, observed: date
) -> tuple[pd.DataFrame, pd.DataFrame, dict[str, str]]:
    """Use the later master only to verify identity, never as the historical strike."""
    info = basics.loc[basics.ts_code.isin(daily.ts_code)].copy()
    if (
        info.ts_code.duplicated().any()
        or daily.duplicated(["ts_code", "trade_date"]).any()
        or set(info.ts_code) != set(daily.ts_code)
        or not {"list_date", "opt_code", "maturity_date"} <= set(info)
    ):
        raise ValueError("Invalid option master coverage")
    info["underlying"] = info.opt_code
    info["list_date"] = parse_date_series(info.list_date, errors="raise")
    info["maturity_date"] = parse_date_series(info.maturity_date, errors="raise")
    info["expiry"] = info.maturity_date
    if "delist_date" in info:
        delisted = parse_date_series(info.delist_date, errors="raise")
        info["expiry"] = info.expiry.where(delisted.isna() | delisted.gt(info.expiry), delisted)
    info["strikes"] = [frozenset([float(value)]) for value in info.exercise_price]
    dates = parse_date_series(daily.trade_date, errors="raise")
    if dates.isna().any() or dates.gt(pd.Timestamp(observed)).any():
        raise ValueError("Invalid option session")
    definitions: list[dict[str, Any]] = []
    panels = []
    evidence = {}
    for stamp, bars in daily.groupby(dates):
        day = stamp.strftime("%Y-%m-%d")
        active = info.loc[info.ts_code.isin(bars.ts_code)]
        if (
            set(active.exchange) != {"SSE", "SZSE"}
            or active[["list_date", "expiry", "maturity_date"]].isna().any().any()
            or not (active.list_date.le(stamp) & active.expiry.ge(stamp)).all()
        ):
            raise ValueError("Incomplete dated option contract coverage")
        # Any omitted contract must be accounted for, including zero-volume quotes.
        # A closing risk bulletin may exclude the complete expiry-day cohort.
        rows = exchange._shanghai(day) + exchange._shenzhen(day)
        symbols = {row[0] for row in rows}
        master = {row.ts_code: row for row in active.itertuples(index=False)}
        omitted = set(master) - symbols
        expires = set(active.loc[active.maturity_date.eq(stamp) & active.expiry.eq(stamp), "ts_code"])
        if (
            not rows
            or len(rows) != len(symbols)
            or not symbols <= set(master)
            or (omitted and omitted != expires)
            or not any(s.endswith(".SH") for s in symbols)
            or not any(s.endswith(".SZ") for s in symbols)
        ):
            raise ValueError("Incomplete exchange bulletin")
        if omitted:
            excluded = bars.loc[bars.ts_code.isin(omitted)]
            values = excluded[["oi", "vol", "amount"]].apply(pd.to_numeric, errors="raise")
            close = pd.to_numeric(excluded.close, errors="raise")
            traded = close.loc[close.notna() | values.vol.ne(0)]
            if (
                not np.isfinite(values.to_numpy(float, na_value=np.nan)).all()
                or values.lt(0).any().any()
                or not np.isfinite(traded.to_numpy(float, na_value=np.nan)).all()
            ):
                raise ValueError("Invalid expiry-day option quote")
        definitions.extend(exchange._terms(day, row, master[row[0]]) for row in rows)
        panels.append(bars.loc[bars.ts_code.isin(symbols)])
        raw = json.dumps(sorted(rows), separators=(",", ":"), allow_nan=False)
        evidence[day] = hashlib.sha256(raw.encode()).hexdigest()
    return pd.DataFrame(definitions), pd.concat(panels, ignore_index=True), evidence
