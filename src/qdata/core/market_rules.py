"""Single Source of Truth for A-share market rules & canonical unit floors.

Shared across `qdata.quality`, `qdata.core.store`, and `qdata.data_quality`
so board limit caps, unit sanity floors, and date bounds never drift.
"""

from __future__ import annotations

# Canonical unit sanity floors (post-normalization: CNY / shares)
MARKET_CAP_MIN_YUAN: float = 1e8  # A-share min market cap in 元 (catches 万元 errors)
VOLUME_MIN_SHARES: float = 100.0  # 1 lot = 100 shares (catches 手→股 errors)
AMOUNT_MIN_YUAN: float = 1.0  # Turnover in 元 (catches 分/厘 errors)

# Valid A-share historical date floor (SSE opened Dec 1990)
MIN_VALID_DATE_STR: str = "1990-01-01"

# Board-specific daily price-change ceilings (with 0.5% rounding margin)
BSE_LIMIT_THRESHOLD: float = 0.305
STAR_CHINEXT_LIMIT_THRESHOLD: float = 0.205
MAIN_BOARD_ANOMALY_THRESHOLD: float = 0.20


def board_limit_threshold(symbol: str) -> float:
    """Return A-share board-aware daily price-change ceiling (with rounding margin).

    - BSE (`.BJ` or `8/43/83/87/92` prefix): 30.5%
    - ChiNext (`300/301`) & STAR (`688/689`): 20.5%
    - Main board (including IPO/re-listing tolerance): 20.0%
    """
    s = str(symbol).upper()
    if s.endswith(".BJ") or s.startswith(("8", "43", "83", "87", "92")):
        return BSE_LIMIT_THRESHOLD
    if s.startswith(("300", "301", "688", "689")):
        return STAR_CHINEXT_LIMIT_THRESHOLD
    return MAIN_BOARD_ANOMALY_THRESHOLD




def market_prefix(symbol: str, *, uppercase: bool = False) -> str:
    """Return canonical A-share exchange prefix (``bj``/``sh``/``sz``) for a symbol or 6-digit code.

    Respects explicit ``.BJ``/``.SH``/``.SZ`` (and JoinQuant ``.BJSE``/``.XSHG``/``.XSHE``)
    suffixes first, then falls back to canonical 6-digit code prefix rules:
    - BSE: ``8/4/92`` -> ``bj`` (43/83/87/920xxx)
    - SSE: ``6/5/90`` -> ``sh`` (60/68 stocks, 51/56/58 ETFs & funds, 900 B-shares)
    - SZSE: ``0/1/2/3`` and everything else -> ``sz``
    """
    s = str(symbol).strip().upper()
    if s.endswith(".BJ") or s.endswith(".BJSE"):
        prefix = "bj"
    elif s.endswith(".SH") or s.endswith(".XSHG"):
        prefix = "sh"
    elif s.endswith(".SZ") or s.endswith(".XSHE"):
        prefix = "sz"
    else:
        code = s.split(".", maxsplit=1)[0]
        if code.startswith(("8", "4", "92")):
            prefix = "bj"
        elif code.startswith(("6", "5", "90")):
            prefix = "sh"
        else:
            prefix = "sz"
    return prefix.upper() if uppercase else prefix


__all__ = [
    "AMOUNT_MIN_YUAN",
    "BSE_LIMIT_THRESHOLD",
    "MAIN_BOARD_ANOMALY_THRESHOLD",
    "MARKET_CAP_MIN_YUAN",
    "MIN_VALID_DATE_STR",
    "STAR_CHINEXT_LIMIT_THRESHOLD",
    "VOLUME_MIN_SHARES",
    "board_limit_threshold",
    "market_prefix",
]
