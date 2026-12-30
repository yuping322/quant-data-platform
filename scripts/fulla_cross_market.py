"""Historical ETF and macro inputs. Never infer a publication date from a market date."""

from __future__ import annotations

from datetime import timedelta
from xml.etree import ElementTree

import numpy as np
import pandas as pd
import requests

from qdata.time_utils import parse_date_series
from scripts.fulla_optional import convert_euros

# Eastmoney's China / US government yield series. Do not take US yields or GDP from this feed.
TENORS = {
    "EMM00588704": "yield_cn_2y",
    "EMM00166462": "yield_cn_5y",
    "EMM00166466": "yield_cn_10y",
    "EMM00166469": "yield_cn_30y",
    "EMM01276014": "yield_cn_spread_10_2",
}


def domestic_yields(start, end):
    if start > end:
        raise ValueError("inverted bond window")
    frames = []
    previous = None
    for page in range(1, 51):
        response = requests.get(
            "https://datacenter.eastmoney.com/api/data/get",
            params={
                "type": "RPTA_WEB_TREASURYYIELD",
                "sty": "ALL",
                "st": "SOLAR_DATE",
                "sr": "-1",
                "p": page,
                "ps": 500,
                "pageNo": page,
                "pageNum": page,
            },
            timeout=(5, 15),
        )
        response.raise_for_status()
        result = response.json()["result"]
        raw = pd.DataFrame(result["data"])
        if raw.empty or len(raw) > 500 or not {"SOLAR_DATE", *TENORS} <= set(raw):
            raise ValueError("invalid CN yield response")
        dates = pd.to_datetime(raw.SOLAR_DATE, errors="raise").dt.normalize()
        if (
            dates.hasnans
            or dates.duplicated().any()
            or not dates.is_monotonic_decreasing
            or (previous is not None and dates.max() >= previous)
        ):
            raise ValueError("overlapping CN yield pages")
        previous = dates.min()
        frame = raw[list(TENORS)].rename(columns=TENORS).apply(pd.to_numeric, errors="raise")
        if np.isinf(frame.to_numpy(dtype=float, na_value=np.nan)).any():
            raise ValueError("invalid CN yields")
        frames.append(frame.assign(date=dates))
        if previous.date() <= start or page == int(result["pages"]):
            break
    else:
        raise ValueError("CN yield page budget")
    data = pd.concat(frames, ignore_index=True)
    data = data[data.date.dt.date.between(start, end)].dropna(subset=list(TENORS.values()), how="all")
    if data.yield_cn_10y.count() == 0:
        raise ValueError("missing domestic 10Y")
    return data.sort_values("date").reset_index(drop=True)


class InvalidNAV(ValueError):
    def __init__(self, count):
        super().__init__("invalid fund NAV")
        self.count = count


def etf_publication(frame, observed, *, shares=False):
    data = frame.copy()
    data["date"] = parse_date_series(data.date, errors="raise")
    if "ann_date" not in data:
        data["ann_date"] = pd.NaT
    data["ann_date"] = parse_date_series(data.ann_date, errors="coerce")
    if data.date.isna().any() or (data.ann_date < data.date).any():
        raise ValueError("invalid fund observation or disclosure date")
    if shares:
        # fund_share has no announcement date. The earliest defensible
        # day-level availability is after our actual observation, never
        # trade_date + 1 for a history request. Keep ann_date untouched.
        data["available_at"] = data.ann_date.fillna(pd.Timestamp(observed) + timedelta(days=1))
        values = pd.to_numeric(data.fd_share, errors="raise")
        if values.isna().any() or not np.isfinite(values).all() or (values < 0).any():
            raise ValueError("invalid fund shares")
    else:
        data["unit_nav"] = pd.to_numeric(data.unit_nav, errors="raise")
        valid = (np.isfinite(data.unit_nav) & data.unit_nav.gt(0)).fillna(False)
        if not valid.all():
            raise InvalidNAV(int((~valid).sum()))
    return data[data.ann_date.isna() | data.ann_date.le(pd.Timestamp(observed))].copy()


def _fx(start, end):
    # Routine updates use a 90-day feed. Historical requests need the complete reference file.
    response = requests.get("https://www.ecb.europa.eu/stats/eurofxref/eurofxref-hist.xml", timeout=(5, 45))
    response.raise_for_status()
    data = convert_euros(ElementTree.fromstring(response.content), start, end)
    if data.empty or data.date.duplicated().any() or not np.isfinite(data.usd_cny).all():
        raise ValueError("invalid historical FX response")
    return data


def backfill_external(source, client, start, stop, observed, tables):
    from scripts.fulla_panels import _append, _metadata
    from scripts.fulla_supplement import Refresh

    if start > stop or stop > observed:
        raise ValueError("invalid external input window")
    results = []
    if "currency_exchange_rate" in tables:
        results.append(_append(source, "currency_exchange_rate", _fx(start, stop), "ecb.reference"))
    selected = sorted(set(tables) & {"etf_nav_premium", "etf_share_flow", "fund_nav", "bond_yield"})
    if not selected:
        return results
    chunks = {name: [] for name in selected}
    origins = {name: set() for name in selected}
    invalid = dict.fromkeys(selected, 0)
    cn = domestic_yields(start, stop) if "bond_yield" in selected else None
    first = start
    while first <= stop:
        last = min(first + timedelta(days=30), stop)
        refresh = Refresh(source, last, observed, (last - first).days, client.call)
        for name in selected:
            if name == "bond_yield":
                raw = refresh.pages("us_tycr", **refresh.window)
                if not raw.empty:
                    frame = raw.rename(
                        columns={"trade_date": "date", **{f"y{n}": f"yield_us_{n}y" for n in (2, 5, 10, 30)}}
                    )
                    frame["date"] = parse_date_series(frame.date, errors="raise")
                else:
                    frame = pd.DataFrame()
                origin = "us_tycr+eastmoney.cn"
            else:
                try:
                    frame, origin = refresh.etf(name)
                except InvalidNAV as exc:
                    # No partial fund series may leave staging. Independent groups can still be checked.
                    invalid[name] += exc.count
                    continue
            if frame.empty:
                continue
            if not frame.date.dt.date.between(first, last).all():
                raise ValueError(f"{name} outside requested window")
            chunks[name].append(frame)
            origins[name].add(origin)
        first = last + timedelta(days=1)
    for name in selected:
        result = _metadata(source, name)
        if invalid[name]:
            result.update(status="invalid_nav", invalid_nav=invalid[name])
        elif not chunks[name]:
            result.update(status="empty")
        else:
            data = pd.concat(chunks[name], ignore_index=True)
            if name == "bond_yield":
                data = data.merge(cn, on="date", how="outer", validate="1:1")
                if "yield_us_10y" not in data or not data.yield_us_10y.notna().any():
                    raise ValueError("missing US 10Y")
            missing = int(data.ann_date.isna().sum()) if "ann_date" in data else 0
            observed_shares = (
                name == "etf_share_flow" and "available_at" in data and data.available_at.notna().all()
            )
            if missing and not observed_shares:
                result.update(status="missing_publication", missing_publication=missing)
            else:
                result = _append(source, name, data, "+".join(sorted(origins[name])))
                if missing:
                    result.update(observation_only=missing, observation_day=str(observed))
        results.append(result)
    return results
