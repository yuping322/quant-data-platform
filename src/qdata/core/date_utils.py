from __future__ import annotations

import logging
from datetime import date, datetime
from typing import Any

import pandas as pd

logger = logging.getLogger(__name__)

_NONE_ERR = "Cannot normalize None to pd.Timestamp"


def normalize_date(value: Any) -> pd.Timestamp:  # noqa: C901, PLR0911
    if value is None:
        raise ValueError(_NONE_ERR)

    if isinstance(value, pd.Timestamp):
        if value.tz is not None:
            return value.tz_localize(None).normalize()
        return value.normalize() if value.time() != value.min.time() else value

    if isinstance(value, datetime):
        if value.tzinfo is not None:
            result = pd.Timestamp(value).tz_localize(None)
        else:
            result = pd.Timestamp(value)
        return result.normalize()

    if isinstance(value, date):
        return pd.Timestamp(value)

    # Use the tuple form for Python 3.9 compatibility; ``int | float`` in an
    # ``isinstance`` call is only supported by newer runtimes.
    if isinstance(value, (int, float)):
        s = str(int(value))
        if len(s) == 8 and s.isdigit():
            return pd.Timestamp(f"{s[:4]}-{s[4:6]}-{s[6:]}")
        return pd.Timestamp(s)

    if isinstance(value, str):
        cleaned = value.replace("-", "").replace("/", "").replace(" ", "")
        if len(cleaned) == 8 and cleaned.isdigit():
            return pd.Timestamp(f"{cleaned[:4]}-{cleaned[4:6]}-{cleaned[6:]}")
        return pd.Timestamp(value)

    msg = f"Cannot parse date: {value!r}"
    raise ValueError(msg)


def normalize_date_str(value: Any) -> str | None:
    if value is None:
        return None
    return normalize_date(value).strftime("%Y-%m-%d")


def normalize_dates_in_df(
    df: pd.DataFrame,
    columns: list[str] | None = None,
) -> pd.DataFrame:
    result = df.copy()
    target_cols: list[str] = []

    if columns is not None:
        target_cols = [c for c in columns if c in result.columns]
    else:
        for col in result.columns:
            if pd.api.types.is_datetime64_any_dtype(result[col]):
                target_cols.append(col)

    for col in target_cols:
        if pd.api.types.is_datetime64_any_dtype(result[col]):
            try:
                if hasattr(result[col].dt, "tz") and result[col].dt.tz is not None:
                    result[col] = result[col].dt.tz_localize(None)
            except Exception:
                logger.exception("Failed to localize timezone for column %s", col)
    return result


def tushare_date(value: str) -> str:
    cleaned = value.replace("-", "").replace("/", "")
    if len(cleaned) == 8 and cleaned.isdigit():
        return cleaned
    return normalize_date(value).strftime("%Y%m%d")


def shanghai_today() -> str:
    import zoneinfo  # noqa: PLC0415

    shanghai = zoneinfo.ZoneInfo("Asia/Shanghai")
    return datetime.now(shanghai).strftime("%Y-%m-%d")


def dates_between(start: str, end: str) -> list[str]:
    try:
        from qdata.core.store import StoreManager  # noqa: PLC0415

        mgr = StoreManager()
        cal = mgr.read("trading_calendar")
        if cal is not None and not cal.empty and "date" in cal.columns:
            cal["date"] = pd.to_datetime(cal["date"])
            return (
                cal[
                    (cal["date"] >= pd.Timestamp(start))
                    & (cal["date"] <= pd.Timestamp(end))
                ]["date"]
                .dt.strftime("%Y-%m-%d")
                .tolist()
            )
    except Exception:
        logger.debug("trading_calendar not available, falling back to bdate_range")

    return [d.strftime("%Y-%m-%d") for d in pd.bdate_range(start=start, end=end)]


__all__ = [
    "dates_between",
    "normalize_date",
    "normalize_date_str",
    "normalize_dates_in_df",
    "shanghai_today",
    "tushare_date",
]
