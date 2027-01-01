"""Small read-only probes for native providers. Emit counts only, never payloads."""

from __future__ import annotations

import argparse
import json
import logging
import math
import time
from dataclasses import replace
from datetime import date, timedelta

import numpy as np
import pandas as pd

from qdata.contracts import DEFAULT_CONTRACTS
from qdata.providers import (
    TUSHARE_ETF_HIST_BINDING,
    TUSHARE_ETF_NAV_PREMIUM_BINDING,
    ProviderBinding,
    ProviderRegistry,
    ProviderRequest,
    ProviderResponse,
    register_free_providers,
    register_tushare_etf_provider,
    register_tushare_provider,
)
from qdata.providers._kline import ROUTES, KlineCooldown
from qdata.providers.akshare_market import AkShareMarketProvider
from qdata.quality import contract_gate, dataset_gate
from qdata.time_utils import parse_date_series

STOCK_ROUTE = "akshare.eastmoney.stock_zh_a_hist"


def sample(binding: ProviderBinding, session: date, announcement: date) -> ProviderRequest:
    table = binding.dataset
    start = end = session
    params = {
        "cal_start": session.strftime("%Y%m01"),
        "cal_end": session.strftime("%Y%m%d"),
        "max_trade_dates": 1,
    }
    codes: tuple[str, ...] = ()
    if table.startswith("index_"):
        codes = ("000300.SH",)
    elif table in ("etf_hist", "etf_nav_premium", "etf_share_flow"):
        codes = ("510300.SH",)
    elif table == "fund_nav":
        codes = ("110011",)
    if binding.source_id == "akshare.option.option_stats":
        params["require_trade_date"] = True
    if binding.source_id == TUSHARE_ETF_HIST_BINDING.source_id:
        params["reject_conflicting_prices"] = True
    if table.startswith("financial_") or table == "fina_indicator":
        if binding.provider_family == "tushare":
            start = end = announcement
        else:
            start = session - timedelta(days=365)
            codes = ("600519.SH",)
    elif table not in ("option_stats", "etf_option_iv_surface") and (
        binding.provider_family != "tushare" or binding.source_id.count(".") > 1
    ):
        start = session - timedelta(days=29)
        if table.startswith("stock_"):
            codes = ("600519.SH",)
    return ProviderRequest(table, codes, start, end, parameters=params)


def _etf_closes(response: ProviderResponse, source: str, request: ProviderRequest) -> pd.Series | None:
    """One native observation per session for the exact sample ETF, including the target day."""
    frame = response.data
    if (
        frame is None
        or frame.empty
        or not {"etf_code", "date", "close"} <= set(frame)
        or response.metadata.get("actual_source", source) != source
        or ("_source" in frame and not frame["_source"].eq(source).fillna(False).all())
        or len(request.instruments) != 1
        or not request.start
        or not request.end
        or not frame.etf_code.eq(request.instruments[0]).fillna(False).all()
    ):
        return None
    days = parse_date_series(frame.date)
    start, end = pd.Timestamp(request.start).normalize(), pd.Timestamp(request.end).normalize()
    close = pd.to_numeric(frame.close, errors="coerce").astype(float)
    if (
        not days.is_unique
        or not days.between(start, end).all()
        or days.max() != end
        or not (np.isfinite(close) & close.gt(0)).all()
    ):
        return None
    return close.rename("close").set_axis(days).rename_axis("date")


def _verified_premiums(response: ProviderResponse, request: ProviderRequest, prices: pd.Series) -> int:
    close = _etf_closes(response, TUSHARE_ETF_NAV_PREMIUM_BINDING.source_id, request)
    frame = response.data
    if close is None or len(close) != len(prices) or not {"unit_nav", "premium_rate"} <= set(frame):
        return 0
    nav = pd.to_numeric(frame.unit_nav, errors="coerce").astype(float).set_axis(close.index)
    premium = pd.to_numeric(frame.premium_rate, errors="coerce").astype(float).set_axis(close.index)
    valid = close.eq(prices.reindex(close.index)) & np.isfinite(nav) & nav.gt(0) & np.isfinite(premium)
    expected = close / nav.where(valid) - 1
    return int((valid & np.isclose(premium, expected, rtol=1e-10, atol=1e-12)).sum())


def check(registry: ProviderRegistry, binding: ProviderBinding, request: ProviderRequest) -> dict:
    provider = registry.get(binding.source_id)
    if provider is None:
        return {"status": "unsupported"}
    clock = getattr(provider, "cooldown", None) if binding.source_id in ROUTES else None
    before = clock.rejections if isinstance(clock, KlineCooldown) else 0
    prices = None
    if binding.source_id == TUSHARE_ETF_NAV_PREMIUM_BINDING.source_id:
        history = TUSHARE_ETF_HIST_BINDING
        params = {**request.parameters, "reject_conflicting_prices": True}
        bars = registry.fetch(history.source_id, replace(request, dataset=history.dataset, parameters=params))
        if bars.error:
            return {"status": "fetch_failed", "verified_premium_formula": 0}
        prices = _etf_closes(bars, history.source_id, request)
        if prices is None:
            return {"status": "invalid", "verified_premium_formula": 0}
        # Pass only proven native quotes. Keep an independent copy for the formula check.
        quotes = prices.reset_index().assign(etf_code=request.instruments[0])
        request = replace(request, parameters={**request.parameters, "existing_prices": quotes})
    response = registry.fetch(binding.source_id, request)
    if prices is not None:
        if response.error:
            return {"status": "fetch_failed", "verified_premium_formula": 0}
        if response.data is None or response.data.empty:
            return {"status": "empty", "rows": 0, "verified_premium_formula": 0}
    if binding.source_id == "akshare.option.option_stats" and response.error and request.end:
        reason = response.metadata.get("failed_dates", {}).get(request.end.strftime("%Y%m%d"))
        if reason in {"SSE_date", "SSE_volume", "SSE_identity", "timeout", "connection", "format", "sdk"} or (
            isinstance(reason, str)
            and len(reason) == 8
            and reason.startswith("http_")
            and reason[5:].isdigit()
        ):
            return {"status": "fetch_failed", "reason": reason}
    failures = response.metadata.get("failures", {})
    route = {}
    if binding.source_id in failures:
        route["primary_status"] = failures[binding.source_id]
    actual = response.metadata.get("actual_source")
    if actual and actual != binding.source_id:
        route["actual_source"] = actual
    if isinstance(clock, KlineCooldown) and (clock.rejections > before or clock.remaining()):
        route.update(
            rejection=clock.reason,
            rejected_leg=clock.leg,
            cooldown_remaining=clock.remaining(),
            cooldown_waited=clock.waited,
            waited_legs=list(clock.waited_legs),
            new_rejections=clock.rejections - before,
        )
    if response.error:
        for reason in (
            "Repeated or overlapping provider page",
            "Provider ignored page size",
            "Financial request ignored security scope",
            "Financial page ignored announcement date",
            "Invalid option master coverage",
            "Option session coverage mismatch",
            "Incomplete dated option contract coverage",
            "Incomplete exchange bulletin",
            "Incomplete historical IV coverage",
            "Unresolved option contract without dated terms",
            "Ambiguous option settlement",
            "Conflicting option terms on one observation day",
            "adjustment_unconfirmed",
            "contract_identity",
            "contract_format",
            "SZSE_mismatch",
            "SZSE_date",
            "SSE_date",
        ):
            if reason in response.error:
                return {"status": "fetch_failed", "reason": reason}
        return {"status": "fetch_failed", **route}
    frame = response.data
    if frame is None or frame.empty:
        return {"status": "empty", "rows": 0}
    contract = DEFAULT_CONTRACTS.get(binding.dataset)
    gate = contract_gate(
        frame,
        required=tuple(f.name for f in contract.fields if f.required),
        primary_key=contract.storage_key,
        nullable_pk_cols=contract.metadata.get("nullable_pk_cols", ()),
        table=binding.dataset,
    )
    if binding.dataset == "financial_balance" and "balance_checks" in frame.attrs:
        route["balance_checks"] = frame.attrs["balance_checks"]
    partition = dataset_gate(frame, partition_field=contract.partition_spec)
    session_ok = True
    if prices is not None:
        verified = _verified_premiums(response, request, prices)
        session_ok = verified == len(frame)
        route = {"session_valid": session_ok, "verified_premium_formula": verified}
    if binding.source_id == "akshare.option.option_stats" and request.end:
        session_ok = "date" in frame and parse_date_series(frame.date).eq(pd.Timestamp(request.end)).all()
        route["session_valid"] = bool(session_ok)
    if binding.dataset == "etf_option_iv_surface" and request.end:
        session_ok = "date" in frame and bool(
            parse_date_series(frame.date).dt.strftime("%Y-%m-%d").eq(request.end.isoformat()[:10]).all()
        )
        route["session_valid"] = session_ok
        if "contract_evidence_sha256" in frame.attrs:
            route["contract_source"] = "SSE+SZSE"
            route["exchange_terms"] = int(frame.attrs["exchange_terms"])
    if binding.source_id in ROUTES and request.end:
        # This is a completed-session probe. A historical prefix alone is not
        # evidence that the requested daily bar is available.
        key = ROUTES[binding.source_id][1]
        session_ok = False
        if {"date", key} <= set(frame):
            target = parse_date_series(frame.date).dt.strftime("%Y-%m-%d").eq(request.end.isoformat()[:10])
            session_ok = bool(target.any() and set(frame.loc[target, key]) == set(frame[key]))
        route["session_valid"] = session_ok
    return {
        "status": ("fallback" if "actual_source" in route else "ok")
        if gate.passed and partition.passed and session_ok
        else "invalid",
        **route,
        "rows": len(frame),
        "duplicates": gate.metrics["duplicate_keys"],
        **{
            k: int(frame.attrs[k])
            for k in ("input_rows", "resolved_revisions", "confirmed_filings", "unresolved_rows")
            if k in frame.attrs
        },
        "missing_keys": gate.metrics["missing_pk_columns"],
        "null_keys": gate.metrics["null_pk_columns"],
        "partition_valid": partition.passed,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "source", choices=("tushare", "free", "eastmoney-kline", "eastmoney-stock", "sse-options")
    )
    parser.add_argument("session", type=date.fromisoformat)
    parser.add_argument("announcement", type=date.fromisoformat)
    parser.add_argument(
        "--wait-for-cooldown",
        action="store_true",
        help="Allow one cooldown (360s max). The dedicated K-line probe may resume both "
        "legs of one ETF request within 600s total. Public probes can wait out a closed connection "
        "before the next K-line route (up to 300s each) and space all K-line calls "
        "at least 300s after a successful direct K-line request.",
    )
    args = parser.parse_args()
    logging.disable(logging.CRITICAL)
    registry = ProviderRegistry()
    probe_clock: KlineCooldown | None = None
    if args.source == "tushare":
        bindings = register_tushare_provider(registry, min_interval_sec=1) + register_tushare_etf_provider(
            registry
        )
    else:
        if args.source == "eastmoney-stock":
            # Use the normal price gates with only the requested provider registered.
            # In particular a rejected SDK call must not query any alternate host.
            stock = AkShareMarketProvider()
            bindings = tuple(b for b in stock.capabilities() if b.source_id == STOCK_ROUTE)
            if len(bindings) != 1:
                raise SystemExit("Missing AkShare stock binding")
            registry.register(STOCK_ROUTE, stock)
        else:
            bindings = register_free_providers(registry)
        if args.wait_for_cooldown:
            # All K-line adapters share this single per-probe budget.
            clock = getattr(registry.get(STOCK_ROUTE), "cooldown", None)
            if not isinstance(clock, KlineCooldown):
                raise SystemExit("Missing shared public price request clock")
            probe_clock = clock
            clock.pace_probe()
            if args.source == "eastmoney-kline":
                clock.allow_paired_probe()
            else:
                clock.allow_one_wait(360)
    if args.source == "eastmoney-kline":
        bindings = tuple(b for b in bindings if b.endpoint in ("push2his_kline", "stock_zh_a_hist"))
        if len(bindings) != 3:
            raise SystemExit("Missing EastMoney market bindings")
    if args.source == "sse-options":
        bindings = tuple(b for b in bindings if b.source_id == "akshare.option.option_stats")
        if len(bindings) != 1:
            raise SystemExit("Missing SSE option statistics binding")
    failed = fallbacks = 0
    stock_ready = 0.0
    for index, binding in enumerate(bindings):
        if index and args.source != "tushare":
            time.sleep(2)
        # A transport disconnect on the first route otherwise prevents the next
        # two from ever reaching their upstream. Keep the original shared clock
        # and retry budget. Never retry a denial or reset a provider deadline.
        pause = 0
        if binding.source_id in ROUTES and probe_clock and probe_clock.reason == "connection_closed":
            remaining = probe_clock.remaining()
            if 0 < remaining <= 300:
                pause = remaining
                time.sleep(pause)
        # The SDK targets the same push2his host as the ETF and index. Account
        # for time already spent on other feeds without resetting the shared
        # rejection deadline or consuming a recovery attempt.
        spacing = 0
        if binding.source_id == STOCK_ROUTE and probe_clock and stock_ready and not probe_clock.remaining():
            spacing = max(0, math.ceil(stock_ready - time.monotonic()))
            if spacing:
                time.sleep(spacing)
        request = sample(binding, args.session, args.announcement)
        try:
            result = check(registry, binding, request)
        except Exception:
            result = {"status": "exception"}
        if probe_clock and binding.endpoint == "push2his_kline" and result["status"] == "ok":
            stock_ready = time.monotonic() + 300
        if pause:
            result["prior_route_wait"] = pause
        if spacing:
            result["sdk_spacing_wait"] = spacing
        fallbacks += int(result["status"] == "fallback")
        failed += int(result["status"] not in ("ok", "fallback"))
        print(
            json.dumps({"source": binding.source_id, "table": binding.dataset, **result}, allow_nan=False),
            flush=True,
        )
    print(
        f"{len(bindings) - failed - fallbacks}/{len(bindings)} passed directly, "
        f"{fallbacks} via fallback, {failed} unavailable"
    )
    # A working alternate is useful, but this is still a native-source check.
    return int(bool(failed or fallbacks))


if __name__ == "__main__":
    raise SystemExit(main())
