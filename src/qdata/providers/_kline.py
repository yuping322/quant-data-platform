"""Public daily price failover and per-registry EastMoney rate limiting."""

from __future__ import annotations

import math
import threading
import time
from email.utils import parsedate_to_datetime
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
        self._spacing = 5.0
        self._lock = threading.Lock()
        self._wait_budget = 0
        self._pair_recovery = False
        self._pending_adjustment: object | None = None
        self.waited_legs: list[str] = []
        self.waited = 0
        self.rejections = 0
        self.reason = ""
        self.leg = ""

    def pace_probe(self) -> None:
        """The manual audit can afford to leave a full cooldown between successful calls."""
        with self._lock:
            self._spacing = 300.0

    def allow_one_wait(self, seconds: int) -> None:
        """Only a dedicated probe opts in. Normal fetches fail over immediately."""
        if not 0 <= seconds <= 360:
            raise ValueError("Invalid public provider wait budget")
        with self._lock:
            if not self.waited:
                self._wait_budget = seconds

    def allow_paired_probe(self) -> None:
        """Opt in for a dedicated probe with two dependent calls and a 600s total cap."""
        with self._lock:
            if not self.waited:
                self._wait_budget = 360
                self._pair_recovery = True

    def remaining(self) -> int:
        return max(0, math.ceil(self.until - time.monotonic()))

    def wait_once(self, pair: object | None = None) -> bool:
        """Allow one pause per eligible leg, never shorten a delay or retry a denial."""
        with self._lock:
            seconds = self.remaining()
            budget = self._wait_budget
            # Only the linked HFQ call can resume after an interrupted raw request.
            # A second rejection of the same leg cannot consume this allowance.
            if pair is not None and self._pending_adjustment is pair and self.leg == "adjusted":
                budget = min(360, 600 - self.waited)
            if (
                self.reason not in {"rate_limited", "connection_closed"}
                or not 0 < seconds <= budget
            ):
                return False
            self._wait_budget = 0
            self._pending_adjustment = pair if self._pair_recovery and self.leg == "raw" else None
            self.waited_legs.append(self.leg)
            self.waited += seconds
        time.sleep(seconds)
        # Another rejection can extend this deadline during the wait.
        return self.remaining() == 0

    def acquire(self) -> None:
        """Space successful requests across adapters, including the ETF adjustment leg."""
        while True:
            with self._lock:
                self.check()
                remaining = self._next - time.monotonic()
                if remaining <= 0:
                    self._next = time.monotonic() + self._spacing
                    return
            # A previous request may complete with a rejection while we
            # wait. Leave the lock available so it can extend the deadline.
            time.sleep(remaining)

    def check(self) -> None:
        if time.monotonic() < self.until:
            raise RuntimeError("EastMoney price feed cooling down")

    def rejected(self, exc: Exception, leg: str = "raw") -> bool:
        response = getattr(exc, "response", None)
        status = getattr(response, "status_code", None)
        if status in (401, 403, 407, 451):
            reason = "access_denied"
        elif status == 429 or type(exc).__name__ == "Push2RateLimitError":
            reason = "rate_limited"
        elif isinstance(exc, requests.exceptions.SSLError):
            return False
        elif (
            _remote_close(exc)
            or "RemoteDisconnected" in str(exc)
            or "Remote end closed connection without response" in str(exc)
        ):
            reason = (
                "proxy_closed" if isinstance(exc, requests.exceptions.ProxyError) else "connection_closed"
            )
        else:
            return False
        wait = 300
        if response is not None:
            header = response.headers.get("Retry-After", "").strip()
            if header.isdecimal():
                wait = max(wait, int(header) if len(header) <= 10 else 10**10)
            elif header:
                try:
                    deadline = parsedate_to_datetime(header)
                    if deadline.tzinfo is not None:
                        wait = max(wait, math.ceil(deadline.timestamp() - time.time()))
                except (ValueError, TypeError, OverflowError):
                    pass
        with self._lock:
            self.until = max(self.until, time.monotonic() + wait)
            self.rejections += 1
            self.reason = reason
            self.leg = leg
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
