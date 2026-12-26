"""Shared helpers for zero-SDK free market & financial providers (EastMoney, Sina, Tencent)."""

from __future__ import annotations

import re
from collections.abc import Sequence
from datetime import date, timedelta
from zoneinfo import ZoneInfo

from qdata.contracts.market_rules import market_prefix

DEFAULT_USER_AGENT = (
    "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
)

_SHANGHAI_TZ = ZoneInfo("Asia/Shanghai")
_SECUCODE_RE = re.compile(r"^\d{6}\.(SH|SZ|BJ)$")
_EXCH_ALIASES = {
    "SH": "SH",
    "XSHG": "SH",
    "SZ": "SZ",
    "XSHE": "SZ",
    "BJ": "BJ",
    "BJSE": "BJ",
}


def shanghai_today() -> date:
    """Return the current calendar date in Asia/Shanghai."""
    from datetime import datetime

    return datetime.now(_SHANGHAI_TZ).date()


def normalize_cn_symbol(symbol: str) -> tuple[str, str, str]:
    """Return ``(code6, ts_code, prefixed_code)`` using canonical ``market_prefix`` SSoT.

    Examples:
    - ``"920071"`` -> ``("920071", "920071.BJ", "bj920071")``
    - ``"510300"`` -> ``("510300", "510300.SH", "sh510300")``
    - ``"600546.XSHG"`` -> ``("600546", "600546.SH", "sh600546")``
    - ``"sz000001"`` -> ``("000001", "000001.SZ", "sz000001")``
    """
    raw = str(symbol or "").strip().upper()
    if not raw:
        return "", "", ""
    if "." in raw:
        code_part, exch_part = raw.split(".", 1)
        code = code_part.zfill(6) if code_part.isdigit() and len(code_part) <= 6 else code_part
        exch = _EXCH_ALIASES.get(exch_part.upper(), market_prefix(raw, uppercase=True))
    elif len(raw) == 8 and raw[:2] in ("SH", "SZ", "BJ") and raw[2:].isdigit():
        exch, code = raw[:2], raw[2:]
    else:
        code = raw.zfill(6) if raw.isdigit() and len(raw) <= 6 else raw
        exch = market_prefix(code, uppercase=True)
    return code, f"{code}.{exch}", f"{exch.lower()}{code}"


def normalize_iso_date(value: object) -> str:
    """Normalize date/datetime/YYYYMMDD/YYYY-MM-DD into canonical ``YYYY-MM-DD`` (or ``""``)."""
    if value is None:
        return ""
    if isinstance(value, date):
        return value.strftime("%Y-%m-%d")
    s = str(value).strip()
    if not s:
        return ""
    if len(s) == 8 and s.isdigit():
        return f"{s[:4]}-{s[4:6]}-{s[6:8]}"
    return s[:10]


def is_valid_secucode(secucode: str) -> bool:
    """Validate canonical ``NNNNNN.(SH|SZ|BJ)`` format before URL/filter interpolation."""
    return bool(_SECUCODE_RE.match(secucode))


def statutory_pub_date(rd: date) -> date:
    """Return conservative A-share statutory filing deadline for a report period end date.

    Prevents PIT look-ahead bias when an upstream source omits ``NOTICE_DATE``.
    """
    if rd.month == 3 and rd.day == 31:
        return date(rd.year, 4, 30)
    if rd.month == 6 and rd.day == 30:
        return date(rd.year, 8, 31)
    if rd.month == 9 and rd.day == 30:
        return date(rd.year, 10, 31)
    if rd.month == 12 and rd.day == 31:
        return date(rd.year + 1, 4, 30)
    return rd + timedelta(days=120)


def resolve_instruments(
    request_instruments: Sequence[str],
    parameters: dict[str, object],
    default_instruments: Sequence[str],
) -> tuple[str, ...]:
    """Resolve instrument list from request, parameters['instruments'], or provider defaults."""
    if request_instruments:
        return tuple(str(x) for x in request_instruments)
    param_inst = parameters.get("instruments")
    if isinstance(param_inst, (list, tuple)) and param_inst:
        return tuple(str(x) for x in param_inst)
    return tuple(str(x) for x in default_instruments)


def estimate_kline_limit(
    start: object,
    end: object,
    explicit_limit: object = None,
    *,
    from_today: bool = False,
    default_limit: int = 320,
) -> int:
    """Compute a safe kline bar count so long historical date spans are not truncated."""
    if explicit_limit is not None:
        return max(1, int(str(explicit_limit)))
    if start is None:
        return default_limit
    start_iso = normalize_iso_date(start)
    if not start_iso:
        return default_limit
    try:
        start_d = date.fromisoformat(start_iso)
    except ValueError:
        return default_limit
    if from_today:
        ref_end = shanghai_today()
    else:
        end_iso = normalize_iso_date(end)
        if end_iso:
            try:
                ref_end = date.fromisoformat(end_iso)
            except ValueError:
                ref_end = shanghai_today()
        else:
            ref_end = shanghai_today()
    cal_days = max(0, (ref_end - start_d).days) + 1
    return max(default_limit, int(cal_days * 0.75) + 30)
