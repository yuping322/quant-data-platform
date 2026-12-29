"""Fetch dated SW memberships. Source dates are effective dates, not observation receipts."""

from __future__ import annotations

import time
from datetime import date
from itertools import groupby

import pandas as pd

from qdata.providers.daily_refresh import TushareDailySource
from qdata.time_utils import parse_date_series

_COLUMNS = ["symbol", "industry_l1", "in_date", "out_date"]
_PAGE_SIZE = 2000
_DAY = pd.Timedelta(days=1)


def _request(source, endpoint, **kwargs):
    """Reuse the daily adapter's transport retry and translate SDK quota messages."""

    def fetch():
        time.sleep(0.34)
        try:
            data = getattr(source.pro, endpoint)(**kwargs)
        except OSError:
            raise
        except Exception as error:
            message = str(error).lower()
            if any(term in message for term in ("每分钟", "频率", "429", "rate limit", "timeout")):
                raise OSError(f"{endpoint} temporarily unavailable") from None
            raise
        if not isinstance(data, pd.DataFrame):
            raise ValueError(f"invalid {endpoint} response")
        return data

    return source._call_with_retry(fetch)


def _members(source, code: str, current: str):
    # Same pagination guard as fulla_sessions._fetch_pages, with the membership endpoint cap.
    offset = 0
    seen = set()
    columns = None
    for _ in range(60):
        page = _request(
            source, "index_member_all", l1_code=code, is_new=current, limit=_PAGE_SIZE, offset=offset
        )
        if page.empty:
            return
        if columns is None:
            columns = page.columns
        if len(page) > _PAGE_SIZE or not columns.equals(page.columns):
            raise ValueError("invalid membership page")
        if "l1_code" in page and not page.l1_code.eq(code).fillna(False).all():
            raise ValueError("unexpected SW industry code")
        # SDK may ignore offset and repeat a page. Ignore row order when detecting a repeat.
        ids = set(pd.util.hash_pandas_object(page, index=False).tolist())
        if ids & seen:
            raise ValueError("repeated or overlapping membership page")
        seen.update(ids)
        yield page
        offset += len(page)
        if len(page) < _PAGE_SIZE:
            return
    raise ValueError("membership page budget exceeded")


def _resolve(records):
    """Resolve overlaps on inclusive effective intervals without expanding to daily observations."""
    for symbol, rows in groupby(records, key=lambda r: r[0]):
        spans = list(rows)
        if len(spans) == 1:
            yield spans[0]
            continue
        boundaries = {start for _, _, start, _ in spans}
        boundaries.update(stop + _DAY for _, _, _, stop in spans if pd.notna(stop))
        points = sorted(boundaries)
        result = []
        for i, begin in enumerate(points):
            active = [r for r in spans if r[2] <= begin and (pd.isna(r[3]) or begin <= r[3])]
            if not active:
                continue
            # Bounded historical evidence takes precedence over an overlapping present-day
            # classification. For equal evidence prefer the most recent effective change.
            bounded = [r for r in active if pd.notna(r[3])]
            candidates = bounded or active
            latest = max(r[2] for r in candidates)
            names = {r[1] for r in candidates if r[2] == latest}
            if (
                len(names) > 1
                and all(isinstance(n, tuple) for n in names)
                and len({n[0] for n in names}) == 1
            ):
                # Disagreement on L2 alone does not invalidate the parent industry.
                names = {(next(iter(names))[0], None)}
            if len(names) != 1:
                # Preserve an explicit coverage gap rather than choosing by vendor row order.
                continue
            name = names.pop()
            finish = points[i + 1] - _DAY if i + 1 < len(points) else pd.NaT
            if result and result[-1][1] == name and result[-1][3] + _DAY == begin:
                begin = result.pop()[2]
            result.append((symbol, name, begin, finish))
        yield from result


def industries(pro, start: str, end: str) -> pd.DataFrame:
    """Return whole SW L1/L2 intervals intersecting [start, end], including open memberships."""
    first, last = pd.Timestamp(date.fromisoformat(start)), pd.Timestamp(date.fromisoformat(end))
    if first > last:
        raise ValueError("reversed history range")
    source = TushareDailySource(pro)
    classes = _request(source, "index_classify", src="SW2021")
    if not {"index_code", "level"} <= set(classes):
        raise ValueError("missing SW classification")
    codes = classes.loc[classes.level.eq("L1"), "index_code"]
    if codes.empty or codes.isna().any() or codes.astype(str).str.strip().eq("").any():
        raise ValueError("missing SW L1 codes")
    frames = []
    for code in sorted(codes.unique()):
        for current in ("Y", "N"):
            frames.extend(_members(source, code, current))
    if not frames:
        raise ValueError("empty SW history")
    data = pd.concat(frames, ignore_index=True).rename(
        columns={"ts_code": "symbol", "l1_name": "industry_l1"}
    )
    if not set(_COLUMNS) <= set(data):
        raise ValueError("missing SW history columns")
    has_l2 = "l2_name" in data
    data = data[_COLUMNS + (["l2_name"] if has_l2 else [])].copy()
    for key in ("symbol", "industry_l1"):
        data[key] = data[key].astype("string").str.strip()
    # SW may also return non-A-share identifiers. Never infer their exchange.
    received = len(data)
    data = data.loc[data.symbol.str.fullmatch(r"[0-9]{6}\.(?:SH|SZ|BJ)", na=False)].copy()
    invalid = data.industry_l1.isna() | data.industry_l1.eq("")
    for key in ("in_date", "out_date"):
        values = data[key].replace(r"^\s*$", pd.NA, regex=True)
        parsed = parse_date_series(values, errors="coerce")
        invalid |= values.notna() & parsed.isna()
        data[key] = parsed.astype("datetime64[ns]")
    invalid |= data.in_date.isna() | (data.out_date < data.in_date)
    # Quarantine the whole symbol so a discarded change cannot prolong another spell.
    excluded = data.loc[invalid, "symbol"].unique()
    data = data.loc[~data.symbol.isin(excluded)]
    if data.empty:
        raise ValueError("no valid A-share membership")
    rejected = received - len(data)
    if has_l2:
        child = data.pop("l2_name").astype("string").str.strip().replace("", pd.NA)
        data = data.copy()
        data["industry_l1"] = list(
            zip(data.industry_l1, child.astype(object).where(child.notna(), None), strict=True)
        )
    data = data.drop_duplicates().sort_values(["symbol", "in_date"])
    result = pd.DataFrame(_resolve(data.itertuples(index=False, name=None)), columns=_COLUMNS)
    if has_l2:
        result["industry_l2"] = result.industry_l1.map(lambda v: v[1])
        result["industry_l1"] = result.industry_l1.map(lambda v: v[0])
    result = result.astype({"in_date": "datetime64[ns]", "out_date": "datetime64[ns]"})
    keep = (result.in_date <= last) & (result.out_date.isna() | (result.out_date >= first))
    clean = result.loc[keep].reset_index(drop=True)
    clean.attrs["quarantined_rows"] = rejected
    return clean
