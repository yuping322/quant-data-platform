"""Dated, unadjusted observations from FRED. Observation dates are not release dates.

EIA WTI spot in USD per barrel: https://fred.stlouisfed.org/series/DCOILWTICO
OECD monthly merchandise trade between China and the world in USD:
https://fred.stlouisfed.org/series/XTEXVA01CNM667N
https://fred.stlouisfed.org/series/XTIMVA01CNM667N
"""

from datetime import date
from io import StringIO
from time import sleep

import numpy as np
import pandas as pd
import requests

WTI = "DCOILWTICO"
EXPORTS = "XTEXVA01CNM667N"
IMPORTS = "XTIMVA01CNM667N"


def _series(code: str) -> pd.Series:
    url = "https://fred.stlouisfed.org/graph/fredgraph.csv"
    for attempt in range(3):
        try:
            response = requests.get(url, params={"id": code}, timeout=(4, 12))
            response.raise_for_status()
            break
        except requests.RequestException as exc:
            status = exc.response.status_code if exc.response is not None else None
            if attempt == 2 or (status is not None and status < 500 and status != 429):
                raise
            sleep(2**attempt)

    raw = pd.read_csv(StringIO(response.text), na_values=["."])
    if not isinstance(raw.index, pd.RangeIndex) or raw.columns.tolist() not in (
        ["observation_date", code],
        ["DATE", code],
    ):
        raise ValueError("unexpected FRED columns")
    dates = pd.DatetimeIndex(pd.to_datetime(raw.iloc[:, 0], format="%Y-%m-%d", errors="raise"))
    if dates.hasnans or dates.has_duplicates:
        raise ValueError("invalid FRED dates")
    values = pd.to_numeric(raw[code], errors="raise")
    values.index = dates.rename("date")
    values = values.dropna().sort_index()
    if values.empty or not np.isfinite(values).all():
        raise ValueError("invalid FRED observations")
    return values


def _trade() -> pd.DataFrame:
    # The legacy qdata fields use thousands of US dollars. FRED labels a
    # month on its first day, while FullA labels the same period at month end.
    exports, imports = _series(EXPORTS), _series(IMPORTS)
    flows = {}
    for key, values in (("export", exports), ("import", imports)):
        if not (values.index.day == 1).all() or (values <= 0).any():
            raise ValueError("invalid monthly merchandise series")
        prior = values.shift(freq=pd.DateOffset(years=1)).reindex(values.index)
        flows[key + "_amount"] = values / 1000
        flows[key + "_yoy"] = (values / prior - 1) * 100
    # Never commit half a month while the second series is still pending.
    frame = pd.DataFrame(flows).dropna(subset=["export_amount", "import_amount"])
    frame["trade_balance"] = frame.export_amount - frame.import_amount
    frame.index = frame.index + pd.offsets.MonthEnd(0)
    return frame


def fetch_macro(name: str, start: date, end: date) -> tuple[pd.DataFrame, str]:
    """Return only actual observations in the closed interval. Changes are in percent."""
    if name == "crude_oil":
        price = _series(WTI)
        prior = price.shift()
        frame = pd.DataFrame(
            {"crude_oil_price": price, "crude_oil_change_pct": (price / prior.where(prior.ne(0)) - 1) * 100}
        )
        origin = f"fred.eia.{WTI}"
    elif name == "foreign_trade":
        frame = _trade()
        origin = f"fred.oecd.{EXPORTS}.{IMPORTS}"
    else:
        raise KeyError(name)
    return frame.loc[pd.Timestamp(start) : pd.Timestamp(end)].reset_index(), origin
