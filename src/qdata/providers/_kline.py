"""Public daily price failover and per-registry EastMoney rate limiting."""

from __future__ import annotations

import threading
import time
from http.client import RemoteDisconnected
from typing import Any

import numpy as np
import pandas as pd
import requests

from ._free_utils import normalize_cn_symbol, normalize_iso_date, resolve_instruments
from .spi import ProviderRequest, ProviderResponse

ROUTES = {
    "eastmoney.kline.etf_hist": ("etf_hist", "etf_code", ("tencent.quote.etf_hist",)),
    "eastmoney.kline.index_daily": ("index_daily", "index_code", ("tencent.quote.index_daily",)),
    "akshare.eastmoney.stock_zh_a_hist": (
        "stock_daily",
        "symbol",
        ("tencent.quote.stock_daily", "sina.quote.stock_daily"),
    ),
}


def _remote_close(exc: BaseException) -> bool:
    """A wrapped reset may lack the usual RemoteDisconnected text."""
    pending = [exc]
    seen: set[int] = set()
    while pending:
        cause = pending.pop()
        if id(cause) in seen:
            continue
        seen.add(id(cause))
        if isinstance(cause, (RemoteDisconnected, ConnectionResetError)):
            return True
        for child in (
            *cause.args,
            cause.__cause__,
            cause.__context__,
            getattr(cause, "reason", None),
            getattr(cause, "original_error", None),
        ):
            if isinstance(child, BaseException):
                pending.append(child)
    return False


def retryable(exc: requests.RequestException) -> bool:
    """Apply only after ruling out a provider cooldown."""
    if isinstance(exc, requests.exceptions.SSLError):
        return False
    if isinstance(exc, requests.HTTPError):
        return exc.response is not None and exc.response.status_code in (502, 503, 504)
    return isinstance(exc, (requests.ConnectionError, requests.Timeout))


class KlineCooldown:
    """The direct and SDK adapters use the same host. Avoid prolonging a rejection."""

    def __init__(self) -> None:
        self.until = 0.0
        self._next = 0.0
        self._lock = threading.Lock()

    def acquire(self) -> None:
        """Space successful requests across adapters, including the ETF adjustment leg."""
        with self._lock:
            self.check()
            remaining = self._next - time.monotonic()
            if remaining > 0:
                time.sleep(remaining)
                self.check()
            self._next = time.monotonic() + 5.0

    def check(self) -> None:
        if time.monotonic() < self.until:
            raise RuntimeError("EastMoney price feed cooling down")

    def rejected(self, exc: Exception) -> bool:
        response = getattr(exc, "response", None)
        if not (
            type(exc).__name__ == "Push2RateLimitError"
            or getattr(response, "status_code", None) == 429
            or _remote_close(exc)
            or "RemoteDisconnected" in str(exc)
            or "Remote end closed connection without response" in str(exc)
        ):
            return False
        wait = 300
        if response is not None:
            seconds = response.headers.get("Retry-After", "")
            if seconds.isdecimal() and len(seconds) < 10:
                wait = max(wait, int(seconds))
        self.until = max(self.until, time.monotonic() + wait)
        return True


def _valid_bars(response: ProviderResponse, req: ProviderRequest, key: str, source: str) -> bool:
    frame = response.data
    if (
        response.error
        or response.metadata.get("failed_instruments")
        or not isinstance(frame, pd.DataFrame)
        or frame.empty
    ):
        return False
    prices = ["open", "high", "low", "close"]
    if not {key, "date", *prices} <= set(frame):
        return False
    if "_source" in frame and not frame["_source"].eq(source).fillna(False).all():
        return False
    codes = resolve_instruments(req.instruments, req.parameters, ())
    if not codes or set(frame[key]) != {normalize_cn_symbol(s)[1] for s in codes}:
        return False
    dates = pd.to_datetime(frame.date, errors="coerce").dt.strftime("%Y-%m-%d")
    if dates.isna().any() or frame.assign(date=dates).duplicated([key, "date"]).any():
        return False
    if req.start and dates.min() < normalize_iso_date(req.start):
        return False
    if req.end and dates.max() > normalize_iso_date(req.end):
        return False
    numbers = frame[prices].apply(pd.to_numeric, errors="coerce")
    if not np.isfinite(numbers.to_numpy(dtype=float, na_value=np.nan)).all() or (numbers <= 0).any().any():
        return False
    if (numbers.high < numbers.max(axis=1)).any() or (numbers.low > numbers.min(axis=1)).any():
        return False
    if key == "symbol" and ("adjust" not in frame or not frame.adjust.eq("none").fillna(False).all()):
        return False
    if (
        key == "etf_code"
        and str(req.parameters.get("adjust", "raw_with_adj_factor")).lower() == "raw_with_adj_factor"
    ):
        if "adj_factor" not in frame:
            return False
        factors = pd.to_numeric(frame.adj_factor, errors="coerce").to_numpy(dtype=float, na_value=np.nan)
        if not np.isfinite(factors).all() or not (factors > 0).all():
            return False
    return True


def fetch_prices(registry: Any, source: str, request: ProviderRequest) -> ProviderResponse:
    dataset, key, alternatives = ROUTES[source]
    if dataset != request.dataset:
        return ProviderResponse(error="Mismatched market data binding")
    if key == "symbol" and request.parameters.get("adjust", "none") != "none":
        return ProviderResponse(error="Only unadjusted stock prices are supported")
    if key != "symbol" and str(request.parameters.get("adjust", "none")).lower() not in (
        "none",
        "qfq",
        "hfq",
        *(["raw_with_adj_factor"] if key == "etf_code" else []),
    ):
        return ProviderResponse(error="Unsupported price adjustment")
    attempts: list[str] = []
    errors: dict[str, str] = {}
    for candidate in (source, *alternatives):
        provider = registry.get(candidate)
        if provider is None:
            continue
        try:
            response = provider.fetch(request)
            if _valid_bars(response, request, key, candidate):
                return ProviderResponse(
                    data=response.data.assign(_source=candidate),
                    raw=response.raw,
                    metadata={
                        **response.metadata,
                        "requested_source": source,
                        "actual_source": candidate,
                        "failed_sources": attempts,
                        "failures": errors,
                    },
                    status_code=response.status_code,
                )
            reason = response.error or ""
            if "cooling down" in reason:
                errors[candidate] = "cooldown"
            elif response.metadata.get("rate_limited") is True:
                errors[candidate] = "rate_limited"
            else:
                errors[candidate] = "fetch_failed" if reason else "invalid"
        except (requests.RequestException, ValueError, RuntimeError):
            errors[candidate] = "fetch_failed"
        attempts.append(candidate)
    return ProviderResponse(
        error="No valid market data response", metadata={"failed_sources": attempts, "failures": errors}
    )
