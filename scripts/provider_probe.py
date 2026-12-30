"""Small read-only probes for native providers. Emit counts only, never payloads."""

from __future__ import annotations

import argparse
import json
import logging
import time
from datetime import date, timedelta

from qdata.contracts import DEFAULT_CONTRACTS
from qdata.providers import (
    ProviderBinding,
    ProviderRegistry,
    ProviderRequest,
    register_free_providers,
    register_tushare_etf_provider,
    register_tushare_provider,
)
from qdata.quality import contract_gate, dataset_gate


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


def check(registry: ProviderRegistry, binding: ProviderBinding, request: ProviderRequest) -> dict:
    provider = registry.get(binding.source_id)
    if provider is None:
        return {"status": "unsupported"}
    response = provider.fetch(request)
    if response.error:
        for reason in (
            "Repeated or overlapping provider page",
            "Provider ignored page size",
            "Financial request ignored security scope",
            "Financial page ignored announcement date",
        ):
            if reason in response.error:
                return {"status": "fetch_failed", "reason": reason}
        return {"status": "fetch_failed"}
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
    partition = dataset_gate(frame, partition_field=contract.partition_spec)
    return {
        "status": "ok" if gate.passed and partition.passed else "invalid",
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
    parser.add_argument("source", choices=("tushare", "free", "eastmoney-kline"))
    parser.add_argument("session", type=date.fromisoformat)
    parser.add_argument("announcement", type=date.fromisoformat)
    args = parser.parse_args()
    logging.disable(logging.CRITICAL)
    registry = ProviderRegistry()
    if args.source == "tushare":
        bindings = register_tushare_provider(registry, min_interval_sec=1) + register_tushare_etf_provider(
            registry
        )
    else:
        bindings = register_free_providers(registry)
    if args.source == "eastmoney-kline":
        bindings = tuple(b for b in bindings if b.endpoint in ("push2his_kline", "stock_zh_a_hist"))
        if len(bindings) != 3:
            raise SystemExit("Missing EastMoney market bindings")
    failed = 0
    for index, binding in enumerate(bindings):
        if index and args.source != "tushare":
            time.sleep(2)
        request = sample(binding, args.session, args.announcement)
        try:
            result = check(registry, binding, request)
        except Exception:
            result = {"status": "exception"}
        failed += int(result["status"] != "ok")
        print(
            json.dumps({"source": binding.source_id, "table": binding.dataset, **result}, allow_nan=False),
            flush=True,
        )
    print(f"{len(bindings) - failed}/{len(bindings)} passed")
    return int(bool(failed))


if __name__ == "__main__":
    raise SystemExit(main())
