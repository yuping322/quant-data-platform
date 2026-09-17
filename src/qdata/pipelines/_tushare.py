"""Shared Tushare Pro connection/retry helpers for the ingest pipelines."""

from __future__ import annotations

import logging
import os
import time

logger = logging.getLogger(__name__)


def connect(token: str | None = None):
    import tushare as ts

    token = (
        token
        or os.environ.get("ANALYSIS_TUSHARE_TOKEN")
        or os.environ.get("QDATA_TUSHARE_TOKEN")
    )
    if not token:
        raise RuntimeError(
            "Tushare token not set. Export ANALYSIS_TUSHARE_TOKEN "
            "(or QDATA_TUSHARE_TOKEN), or pass --token."
        )
    ts.set_token(token)
    return ts.pro_api(token)


def call(fn, *args, tries: int = 5, base_sleep: float = 1.0, **kwargs):
    """Call a tushare pro_api method with exponential backoff.

    Tushare's SDK raises plain ``Exception`` for both rate limiting and
    transient network failures, so this retries any failure up to ``tries``
    times before giving up and propagating it.
    """
    last_exc: Exception | None = None
    for attempt in range(tries):
        try:
            return fn(*args, **kwargs)
        except Exception as exc:  # noqa: BLE001 - tushare has no typed errors
            last_exc = exc
            if attempt == tries - 1:
                break
            sleep_for = base_sleep * (2**attempt)
            logger.warning("tushare call failed (%s); retrying in %.1fs", exc, sleep_for)
            time.sleep(sleep_for)
    assert last_exc is not None
    raise last_exc


def trading_days(pro, start: str, end: str) -> list[str]:
    """Return YYYYMMDD trading days between ``start`` and ``end`` (inclusive)."""
    cal = call(
        pro.trade_cal,
        exchange="SSE",
        start_date=start.replace("-", ""),
        end_date=end.replace("-", ""),
    )
    cal = cal[cal["is_open"] == 1].sort_values("cal_date")
    return cal["cal_date"].tolist()


__all__ = ["call", "connect", "trading_days"]
