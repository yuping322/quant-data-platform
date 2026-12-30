"""Canonical timezone, date/datetime parsing, and strict JSON utilities for qdata."""

from __future__ import annotations

import json
import math
from datetime import date, datetime, timezone
from decimal import Decimal
from typing import Any
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd

SHANGHAI_TZ = ZoneInfo("Asia/Shanghai")


def shanghai_now() -> datetime:
    """Return timezone-aware current datetime in Asia/Shanghai."""
    return datetime.now(SHANGHAI_TZ)


def shanghai_today() -> date:
    """Return current calendar date in Asia/Shanghai."""
    return shanghai_now().date()


def utc_now() -> datetime:
    """Return timezone-aware current datetime in UTC."""
    return datetime.now(timezone.utc)


def _is_int_yyyymmdd(value: object) -> bool:
    if isinstance(value, bool) or value is None:
        return False
    if isinstance(value, (int, np.integer)):
        iv = int(value)
        return 19000101 <= iv <= 21991231
    if isinstance(value, (float, np.floating)):
        fv = float(value)
        return math.isfinite(fv) and fv.is_integer() and 19000101 <= int(fv) <= 21991231
    return False


def _format_yyyymmdd(value: object) -> object:
    if _is_int_yyyymmdd(value):
        iv = int(float(value))  # type: ignore[arg-type]
        return f"{iv // 10000:04d}-{(iv // 100) % 100:02d}-{iv % 100:02d}"
    return value


def _sanitize_object_value(value: object) -> object:
    # Pandas 2.x can raise inside its C parser when a Python date follows
    # an offset-bearing ISO string. Keep the offset and parse like types.
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, np.integer, float, np.floating)):
        if _is_int_yyyymmdd(value):
            return _format_yyyymmdd(value)
        return None
    return value


def parse_datetime_series(
    values: pd.Series | Any,
    *,
    format: str | None = None,
    errors: str = "coerce",
    utc: bool = False,
) -> pd.Series:
    """Safely parse date/datetime series without treating YYYYMMDD numbers as epoch ns.

    Handles:
    - integer / float YYYYMMDD (e.g. ``20250102``, ``20250102.0``)
    - mixed valid/invalid numeric values (invalid numbers become NaT, never 1970 epoch ns)
    - mixed object columns containing ints/floats/strings/dates
    - heterogeneous string formats via ``format="mixed"`` fallback
    """
    ser = values if isinstance(values, pd.Series) else pd.Series(values)

    if ser.empty:
        return pd.to_datetime(ser, errors=errors, utc=utc)

    if pd.api.types.is_datetime64_any_dtype(ser):
        return pd.to_datetime(ser, errors=errors, utc=utc)

    if format is not None:
        return pd.to_datetime(ser, format=format, errors=errors, utc=utc)

    if pd.api.types.is_integer_dtype(ser) or pd.api.types.is_float_dtype(ser):
        non_na = ser.dropna()
        if non_na.empty:
            dtype = "datetime64[ns, UTC]" if utc else "datetime64[ns]"
            return pd.Series(pd.NaT, index=ser.index, dtype=dtype)
        has_invalid = any(not _is_int_yyyymmdd(v) for v in non_na)
        if has_invalid and errors == "raise":
            raise ValueError(f"Unparseable numeric date values detected in series {ser.name!r}")
        formatted = ser.map(lambda v: _format_yyyymmdd(v) if _is_int_yyyymmdd(v) else None)
        return pd.to_datetime(formatted, format="%Y-%m-%d", errors=errors, utc=utc)

    if ser.dtype == object or pd.api.types.is_string_dtype(ser):
        non_na = ser.dropna()
        if non_na.empty:
            dtype = "datetime64[ns, UTC]" if utc else "datetime64[ns]"
            return pd.Series(pd.NaT, index=ser.index, dtype=dtype)
        has_numeric = any(
            isinstance(v, (bool, int, np.integer, float, np.floating)) for v in non_na
        )
        if has_numeric or (ser.dtype == object and pd.api.types.infer_dtype(non_na) == "mixed"):
            if errors == "raise" and any(
                isinstance(v, (bool, int, np.integer, float, np.floating))
                and not _is_int_yyyymmdd(v)
                for v in non_na
            ):
                raise ValueError(f"Unparseable numeric date values detected in series {ser.name!r}")
            normalized = ser.map(_sanitize_object_value)
            return pd.to_datetime(normalized, format="mixed", errors=errors, utc=utc)
        try:
            return pd.to_datetime(ser, format="mixed", errors=errors, utc=utc)
        except (TypeError, ValueError):
            return pd.to_datetime(ser, errors=errors, utc=utc)

    return pd.to_datetime(ser, errors=errors, utc=utc)


def parse_shanghai_series(values: pd.Series, *, errors: str = "coerce") -> pd.Series:
    """Parse instants into naive Shanghai wall time, including mixed offsets."""
    try:
        parsed = parse_datetime_series(values, errors=errors)
        if pd.api.types.is_datetime64_any_dtype(parsed):
            if parsed.dt.tz is not None:
                return parsed.dt.tz_convert(SHANGHAI_TZ).dt.tz_localize(None)
            return parsed
    except (ValueError, TypeError):
        pass

    # Pandas refuses mixed offsets unless utc=True, which would also
    # incorrectly interpret every naive timestamp in the column as UTC.
    def local(value: Any) -> pd.Timestamp:
        stamp = parse_datetime_series([value], errors=errors).iloc[0]
        if pd.notna(stamp) and stamp.tzinfo is not None:
            return stamp.tz_convert(SHANGHAI_TZ).tz_localize(None)
        return stamp

    return pd.to_datetime(values.map(local), errors=errors)


def parse_date_series(values: pd.Series | Any, *, errors: str = "coerce") -> pd.Series:
    """Parse values into a date-normalized datetime64[ns] Series."""
    dt = parse_datetime_series(values, errors=errors)
    return dt.dt.normalize() if hasattr(dt, "dt") else dt


def parse_iso_date_series(values: pd.Series | Any, *, errors: str = "coerce") -> pd.Series:
    """Parse values into YYYY-MM-DD strings (preserving missing values as None)."""
    dt = parse_datetime_series(values, errors=errors)
    return pd.Series(
        [v.strftime("%Y-%m-%d") if pd.notna(v) else None for v in dt],
        index=dt.index,
        dtype=object,
    )


def _assert_finite_json(value: Any, path: str = "$") -> None:
    if isinstance(value, bool) or value is None:
        return
    if isinstance(value, (float, np.floating)):
        if not math.isfinite(float(value)):
            raise ValueError(f"Non-finite float value {value!r} at {path} is forbidden in strict JSON")
        return
    if isinstance(value, Decimal):
        if not value.is_finite():
            raise ValueError(f"Non-finite Decimal value {value!r} at {path} is forbidden in strict JSON")
        return
    if isinstance(value, dict):
        for k, v in value.items():
            _assert_finite_json(v, f"{path}.{k}")
        return
    if isinstance(value, (list, tuple)):
        for idx, item in enumerate(value):
            _assert_finite_json(item, f"{path}[{idx}]")
        return


def json_dumps_strict(value: Any, **kwargs: Any) -> str:
    """Serialize JSON strictly rejecting NaN/Infinity including np.floating and Decimal."""
    allow_nan = kwargs.pop("allow_nan", False)
    if allow_nan is not False:
        raise ValueError("allow_nan=True is forbidden in json_dumps_strict")
    _assert_finite_json(value)
    return json.dumps(value, allow_nan=False, **kwargs)


__all__ = [
    "SHANGHAI_TZ",
    "json_dumps_strict",
    "parse_date_series",
    "parse_datetime_series",
    "parse_iso_date_series",
    "parse_shanghai_series",
    "shanghai_now",
    "shanghai_today",
    "utc_now",
]
