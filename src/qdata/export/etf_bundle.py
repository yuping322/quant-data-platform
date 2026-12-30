"""Standardized ETF / Macro / Orthogonal PIT Bundle exporter.

Consolidates transitional data scripts into ``quant-data-platform`` while producing
100% contract-compatible ``etf_data_bundle_manifest/1.0`` immutable directories for
``etf-strategy-admission`` and ``etf-strategy-lab`` with zero reverse imports.
"""
from __future__ import annotations

import hashlib
import os
import re
import shutil
import tempfile
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any
from uuid import uuid4

import numpy as np
import pandas as pd
import yaml

from qdata.providers.eastmoney import EastMoneyMarketProvider
from qdata.providers.macro import (
    MacroFreeProvider,
    expand_monthly_valuation_to_daily,
)
from qdata.providers.spi import ProviderRequest
from qdata.providers.tencent import TencentQuoteProvider
from qdata.providers.tushare_etf import TushareETFProvider
from qdata.storage._lock import FileLock
from qdata.time_utils import parse_date_series, parse_shanghai_series, shanghai_today

BUNDLE_SCHEMA_VERSION = "etf_data_bundle_manifest/1.0"
EXPORTER_RELEASE = "qdata.export.etf_bundle@1.0.0"

CORE_TABLES: tuple[str, ...] = ("instrument_master", "etf_market_daily")
OPTIONAL_TABLES: tuple[str, ...] = (
    "nav_iopv",
    "benchmark_returns",
    "tracking_benchmark_returns",
    "underlying_calendar",
    "index_market_daily",
    "etf_market_intraday",
    "regime_daily",
    "industry_membership",
    "cross_border_calendar",
    "corporate_actions",
    "macro_bond_yield",
    "index_valuation",
    "macro_fx_usdcny",
    "etf_share_flow",
    "etf_nav_premium",
    "etf_option_iv_surface",
)
CARRY_FORWARD_OPTIONAL_TABLES: tuple[str, ...] = (
    "corporate_actions",
    "macro_bond_yield",
    "index_valuation",
    "macro_fx_usdcny",
    "etf_share_flow",
    "etf_nav_premium",
    "etf_option_iv_surface",
    "industry_membership",
    "cross_border_calendar",
    "underlying_calendar",
)

DEFAULT_BENCHMARK_INDEX = "000300.SH"


def _file_sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def _frame_sha256(frame: pd.DataFrame) -> str:
    h = hashlib.sha256()
    h.update("|".join(str(c) for c in frame.columns).encode("utf-8"))
    if not frame.empty:
        hashed = pd.util.hash_pandas_object(frame, index=True).to_numpy(dtype=np.uint64)
        h.update(hashed.tobytes())
    return h.hexdigest()


def _date_bound(frame: pd.DataFrame, *, minimum: bool) -> str | None:
    if frame.empty:
        return None
    for col in ("trade_date", "ex_date", "date", "effective_from"):
        if col not in frame.columns:
            continue
        series = pd.to_datetime(frame[col], errors="coerce").dropna()
        if series.empty:
            continue
        val = series.min() if minimum else series.max()
        return pd.Timestamp(val).strftime("%Y-%m-%d")
    return None


def _write_parquet_atomic(df: pd.DataFrame, target: Path) -> None:
    from qdata.storage._parquet import write_atomic_parquet

    write_atomic_parquet(df, target)


def _write_text_atomic(text: str, target: Path) -> None:
    from qdata.storage._io import write_text_atomic

    write_text_atomic(target, text)


def _copy_file_atomic(src: Path, dst: Path) -> None:
    """Copy a file atomically via same-directory temp file + fsync + os.replace."""
    dst.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=f".{dst.name}.", suffix=".tmp", dir=str(dst.parent))
    tmp = Path(tmp_name)
    try:
        with os.fdopen(fd, "wb") as out_fh, src.open("rb") as in_fh:
            shutil.copyfileobj(in_fh, out_fh)
            out_fh.flush()
            os.fsync(out_fh.fileno())
        os.replace(tmp, dst)
    except Exception:
        tmp.unlink(missing_ok=True)
        raise


def _conservative_t1_open_known_at(dates: pd.Series) -> pd.Series:
    """Stamp conservative T+1 08:00:00+08:00 PIT availability on daily macro/orthogonal series."""
    ts = pd.to_datetime(dates, errors="coerce")
    return (ts + pd.Timedelta(days=1) + pd.Timedelta(hours=8)).dt.tz_localize(
        "Asia/Shanghai", nonexistent="shift_forward", ambiguous="NaT"
    )


def _nav_frame(source: pd.DataFrame) -> pd.DataFrame:
    days = parse_date_series(source["date"], errors="raise")
    announced = parse_date_series(source.reindex(columns=["ann_date"]).ann_date, errors="raise")
    basis = announced.where(announced.ge(days), days)
    return pd.DataFrame({
        "trade_date": days.dt.strftime("%Y-%m-%d"),
        "security_code": source["fund_code"].astype(str),
        "nav": pd.to_numeric(source["nav"], errors="coerce"),
        "iopv": pd.to_numeric(source.get("iopv"), errors="coerce"),
        "known_at": _conservative_t1_open_known_at(basis),
    })


def _nav_floor(frame: pd.DataFrame) -> pd.DataFrame:
    """Correct legacy T-close stamps without moving a later disclosure earlier."""
    floor = _conservative_t1_open_known_at(frame["trade_date"])
    if "known_at" in frame:
        original = parse_shanghai_series(frame["known_at"], errors="raise").dt.tz_localize("Asia/Shanghai")
        floor = original.where(original > floor, floor)
    return frame.assign(known_at=floor)


def _t_close_known_at(dates: pd.Series) -> pd.Series:
    """Stamp T 15:00:00+08:00 close availability on daily market bars."""
    ts = pd.to_datetime(dates, errors="coerce")
    return (ts + pd.Timedelta(hours=15)).dt.tz_localize(
        "Asia/Shanghai", nonexistent="shift_forward", ambiguous="NaT"
    )


def _table_entry(root: Path, logical_name: str, path: Path, frame: pd.DataFrame) -> dict[str, Any]:
    return {
        "logical_name": logical_name,
        "relative_path": path.relative_to(root).as_posix(),
        "row_count": len(frame),
        "columns": [str(c) for c in frame.columns],
        "file_sha256": _file_sha256(path),
        "frame_sha256": _frame_sha256(frame),
        "date_min": _date_bound(frame, minimum=True),
        "date_max": _date_bound(frame, minimum=False),
    }


def build_etf_bundle_manifest(
    root: str | Path,
    *,
    source_provider: str = "qdata",
    source_version: str = "1.0.0",
    bundle_id: str | None = None,
    exporter_release: str = EXPORTER_RELEASE,
    price_basis: str = "raw_with_adj_factor",
    extra_metadata: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Build an ``etf_data_bundle_manifest/1.0`` payload matching admission contract."""
    bundle_root = Path(root)
    tables: list[dict[str, Any]] = []
    for stem in (*CORE_TABLES, *OPTIONAL_TABLES):
        pq = bundle_root / f"{stem}.parquet"
        if not pq.exists():
            continue
        df = pd.read_parquet(pq)
        tables.append(_table_entry(bundle_root, stem, pq, df))

    payload: dict[str, Any] = {
        "schema_version": BUNDLE_SCHEMA_VERSION,
        "bundle_id": bundle_id or bundle_root.name,
        "created_at": datetime.now(timezone.utc).isoformat(),
        "source_provider": source_provider,
        "source_version": source_version,
        "exporter_release": exporter_release,
        "price_basis": price_basis,
        "tables": tables,
    }
    if extra_metadata:
        payload.update(extra_metadata)
    return payload


def write_etf_bundle_manifest(
    root: str | Path,
    *,
    output: str | Path | None = None,
    source_provider: str = "qdata",
    source_version: str = "1.0.0",
    bundle_id: str | None = None,
    exporter_release: str = EXPORTER_RELEASE,
    price_basis: str = "raw_with_adj_factor",
    extra_metadata: dict[str, Any] | None = None,
) -> Path:
    """Write ``bundle_manifest.yaml`` atomically."""
    bundle_root = Path(root)
    payload = build_etf_bundle_manifest(
        bundle_root,
        source_provider=source_provider,
        source_version=source_version,
        bundle_id=bundle_id,
        exporter_release=exporter_release,
        price_basis=price_basis,
        extra_metadata=extra_metadata,
    )
    destination = Path(output) if output is not None else bundle_root / "bundle_manifest.yaml"
    _write_text_atomic(yaml.safe_dump(payload, sort_keys=False, allow_unicode=True), destination)
    return destination


def verify_etf_bundle_manifest(
    root: str | Path,
    manifest: str | Path | None = None,
) -> dict[str, Any]:
    """Verify required tables and SHA-256 digests in ``bundle_manifest.yaml``."""
    bundle_root = Path(root)
    manifest_path = Path(manifest) if manifest is not None else bundle_root / "bundle_manifest.yaml"
    issues: list[str] = []
    if not manifest_path.exists():
        return {"ok": False, "status": "BLOCK", "issues": ["missing_bundle_manifest"]}

    try:
        data = yaml.safe_load(manifest_path.read_text(encoding="utf-8")) or {}
    except (OSError, UnicodeError, yaml.YAMLError):
        return {"ok": False, "status": "BLOCK", "issues": ["invalid_bundle_manifest"]}
    if not isinstance(data, dict) or data.get("schema_version") != BUNDLE_SCHEMA_VERSION:
        issues.append("unsupported_bundle_manifest_schema")
        data = data if isinstance(data, dict) else {}

    raw_tables = data.get("tables")
    entries: dict[str, dict[str, Any]] = {}
    if not isinstance(raw_tables, list):
        issues.append("manifest_tables_invalid")
    else:
        for item in raw_tables:
            if not isinstance(item, dict) or not isinstance(item.get("logical_name"), str):
                issues.append("invalid_table_entry")
                continue
            stem = item["logical_name"]
            if stem in entries:
                issues.append(f"duplicate_table_entry:{stem}")
            entries[stem] = item

    for core in CORE_TABLES:
        if core not in entries:
            issues.append(f"missing_core_table:{core}")

    for stem, meta in entries.items():
        rel = meta.get("relative_path")
        # Every consumer reads the flat logical name. Do not allow the
        # digest of a different file to vouch for that table.
        if not re.fullmatch(r"[a-zA-Z][a-zA-Z0-9_]*", stem) or rel != f"{stem}.parquet":
            issues.append(f"unsafe_table_path:{stem}")
            continue
        pq = bundle_root / rel
        if pq.is_symlink():
            issues.append(f"unsafe_table_path:{stem}")
            continue
        if not pq.is_file():
            issues.append(f"missing_table_file:{stem}")
            continue
        expected_sha = meta.get("file_sha256")
        if not isinstance(expected_sha, str) or not re.fullmatch("[a-fA-F0-9]{64}", expected_sha):
            issues.append(f"invalid_sha256:{stem}")
            continue
        try:
            if _file_sha256(pq) != expected_sha.lower():
                issues.append(f"sha256_mismatch:{stem}")
        except OSError:
            issues.append(f"unreadable_table_file:{stem}")
    for stem in OPTIONAL_TABLES:
        if stem not in entries and (bundle_root / f"{stem}.parquet").exists():
            issues.append(f"unlisted_table_file:{stem}")

    ok = len(issues) == 0
    return {
        "ok": ok,
        "status": "PASS" if ok else "BLOCK",
        "issues": issues,
        "table_count": len(entries),
    }


def _parse_date(val: str | date | datetime) -> date:
    if isinstance(val, datetime):
        return val.date()
    if isinstance(val, date):
        return val
    s = str(val).strip()
    if len(s) == 8 and s.isdigit():
        return date(int(s[:4]), int(s[4:6]), int(s[6:8]))
    return date.fromisoformat(s[:10])


def _load_symbols_from_catalog(catalog_path: Path) -> list[dict[str, Any]]:
    raw = yaml.safe_load(catalog_path.read_text(encoding="utf-8")) or {}
    entries: list[dict[str, Any]] = []
    items = raw.get("instruments") or raw.get("symbols") or raw.get("etfs") or []
    if isinstance(items, dict):
        for code, meta in items.items():
            rec = dict(meta) if isinstance(meta, dict) else {}
            rec.setdefault("security_code", str(code))
            entries.append(rec)
    elif isinstance(items, list):
        for item in items:
            if isinstance(item, str):
                entries.append({"security_code": item})
            elif isinstance(item, dict) and item.get("security_code"):
                entries.append(dict(item))
    return entries


def _sanitize_ohlcv(out: pd.DataFrame) -> pd.DataFrame:
    """Drop non-positive prices or negative volume/amount to satisfy strict admission contracts."""
    if out.empty:
        return out
    mask = (
        out["open"].notna()
        & (out["open"] > 0)
        & out["close"].notna()
        & (out["close"] > 0)
        & out["high"].notna()
        & (out["high"] > 0)
        & out["low"].notna()
        & (out["low"] > 0)
        & (out["high"] >= out["low"])
    )
    out = out[mask].copy()
    out["volume"] = out["volume"].where(out["volume"] >= 0)
    out["amount"] = out["amount"].where(out["amount"] >= 0)
    if "adj_factor" in out.columns:
        out["adj_factor"] = out["adj_factor"].where(out["adj_factor"] > 0)
    return out


def _fetch_etf_with_failover(
    symbols: list[str],
    start: date,
    end: date,
    *,
    price_basis: str,
    tencent: TencentQuoteProvider,
    eastmoney: EastMoneyMarketProvider,
) -> pd.DataFrame:
    adjust = "raw_with_adj_factor" if price_basis == "raw_with_adj_factor" else "qfq"
    frames: list[pd.DataFrame] = []
    for sym in symbols:
        req = ProviderRequest(
            dataset="etf_hist",
            instruments=(sym,),
            start=start,
            end=end,
            parameters={"adjust": adjust},
        )
        resp = tencent.fetch(req)
        if resp.error or resp.data is None or resp.data.empty:
            resp = eastmoney.fetch(req)
        if resp.error or resp.data is None or resp.data.empty:
            continue
        frames.append(resp.data)
    if not frames:
        return pd.DataFrame(
            columns=[
                "trade_date",
                "security_code",
                "open",
                "high",
                "low",
                "close",
                "volume",
                "amount",
                "adj_factor",
                "known_at",
            ]
        )
    df = pd.concat(frames, ignore_index=True)
    out = pd.DataFrame(
        {
            "trade_date": pd.to_datetime(df["date"]).dt.strftime("%Y-%m-%d"),
            "security_code": df["etf_code"].astype(str),
            "open": pd.to_numeric(df["open"], errors="coerce"),
            "high": pd.to_numeric(df["high"], errors="coerce"),
            "low": pd.to_numeric(df["low"], errors="coerce"),
            "close": pd.to_numeric(df["close"], errors="coerce"),
            "volume": pd.to_numeric(df["volume"], errors="coerce"),
            "amount": pd.to_numeric(df["amount"], errors="coerce"),
            "adj_factor": pd.to_numeric(df.reindex(columns=["adj_factor"]).adj_factor, errors="coerce"),
        }
    )
    out = _sanitize_ohlcv(out)
    out["known_at"] = _t_close_known_at(out["trade_date"])
    return (
        out.drop_duplicates(subset=["trade_date", "security_code"], keep="last")
        .sort_values(["trade_date", "security_code"])
        .reset_index(drop=True)
    )


def _fetch_index_with_failover(
    index_codes: list[str],
    start: date,
    end: date,
    *,
    tencent: TencentQuoteProvider,
    eastmoney: EastMoneyMarketProvider,
) -> pd.DataFrame:
    frames: list[pd.DataFrame] = []
    for code in index_codes:
        req = ProviderRequest(dataset="index_daily", instruments=(code,), start=start, end=end)
        resp = tencent.fetch(req)
        if resp.error or resp.data is None or resp.data.empty:
            resp = eastmoney.fetch(req)
        if resp.error or resp.data is None or resp.data.empty:
            continue
        frames.append(resp.data)
    if not frames:
        return pd.DataFrame(
            columns=[
                "trade_date",
                "security_code",
                "open",
                "high",
                "low",
                "close",
                "volume",
                "amount",
                "known_at",
            ]
        )
    df = pd.concat(frames, ignore_index=True)
    out = pd.DataFrame(
        {
            "trade_date": pd.to_datetime(df["date"]).dt.strftime("%Y-%m-%d"),
            "security_code": df["index_code"].astype(str),
            "open": pd.to_numeric(df["open"], errors="coerce"),
            "high": pd.to_numeric(df["high"], errors="coerce"),
            "low": pd.to_numeric(df["low"], errors="coerce"),
            "close": pd.to_numeric(df["close"], errors="coerce"),
            "volume": pd.to_numeric(df["volume"], errors="coerce"),
            "amount": pd.to_numeric(df["amount"], errors="coerce"),
        }
    )
    out = _sanitize_ohlcv(out)
    out["known_at"] = _t_close_known_at(out["trade_date"])
    return (
        out.drop_duplicates(subset=["trade_date", "security_code"], keep="last")
        .sort_values(["trade_date", "security_code"])
        .reset_index(drop=True)
    )


def _build_benchmark_returns(idx_df: pd.DataFrame) -> pd.DataFrame:
    if idx_df.empty:
        return pd.DataFrame(columns=["trade_date", "benchmark_id", "benchmark_return", "known_at"])
    bench_frames: list[pd.DataFrame] = []
    for code, grp in idx_df.groupby("security_code"):
        g = grp.sort_values("trade_date").copy()
        g["benchmark_id"] = str(code)
        g["benchmark_return"] = g["close"].pct_change(fill_method=None).fillna(0.0)
        bench_frames.append(g[["trade_date", "benchmark_id", "benchmark_return", "known_at"]])
    return (
        pd.concat(bench_frames, ignore_index=True)
        .sort_values(["trade_date", "benchmark_id"])
        .reset_index(drop=True)
    )


def export_etf_pit_bundle(
    output_dir: str | Path,
    *,
    symbols: list[str] | None = None,
    start: str | date = "2015-01-01",
    end: str | date | None = None,
    catalog_config: str | Path | None = None,
    benchmark_indexes: list[str] | None = None,
    price_basis: str = "raw_with_adj_factor",
    skip_nav: bool = False,
    tencent_provider: TencentQuoteProvider | None = None,
    eastmoney_provider: EastMoneyMarketProvider | None = None,
) -> Path:
    """Export a full immutable ETF PIT bundle directory from ``qdata`` providers."""
    out_root = Path(output_dir)
    out_root.mkdir(parents=True, exist_ok=True)
    start_d = _parse_date(start)
    end_d = _parse_date(end) if end is not None else shanghai_today()

    catalog_entries: list[dict[str, Any]] = []
    if catalog_config is not None and Path(catalog_config).exists():
        catalog_entries = _load_symbols_from_catalog(Path(catalog_config))

    sym_list = list(symbols or [e["security_code"] for e in catalog_entries])
    if not sym_list:
        raise ValueError("export_etf_pit_bundle requires non-empty symbols or catalog_config")

    tc = tencent_provider or TencentQuoteProvider()
    em = eastmoney_provider or EastMoneyMarketProvider()

    market_df = _fetch_etf_with_failover(
        sym_list, start_d, end_d, price_basis=price_basis, tencent=tc, eastmoney=em
    )
    _write_parquet_atomic(market_df, out_root / "etf_market_daily.parquet")

    first_dates = (
        market_df.groupby("security_code")["trade_date"].min().to_dict()
        if not market_df.empty
        else {}
    )
    cat_by_code = {str(e["security_code"]): e for e in catalog_entries}
    master_rows: list[dict[str, Any]] = []
    for sym in sorted(set(sym_list)):
        meta = cat_by_code.get(sym, {})
        master_rows.append(
            {
                "security_code": sym,
                "listing_date": str(
                    meta.get("listing_date") or first_dates.get(sym) or start_d.isoformat()
                ),
                "asset_type": str(meta.get("asset_type") or "etf"),
                "sleeve": str(meta.get("sleeve") or "equity"),
                "tracking_index_id": str(meta.get("tracking_index_id") or DEFAULT_BENCHMARK_INDEX),
                "clone_group_id": str(meta.get("clone_group_id") or sym),
            }
        )
    _write_parquet_atomic(pd.DataFrame(master_rows), out_root / "instrument_master.parquet")

    idx_codes = list(benchmark_indexes or [DEFAULT_BENCHMARK_INDEX])
    idx_df = _fetch_index_with_failover(idx_codes, start_d, end_d, tencent=tc, eastmoney=em)
    if not idx_df.empty:
        _write_parquet_atomic(idx_df, out_root / "index_market_daily.parquet")
        _write_parquet_atomic(_build_benchmark_returns(idx_df), out_root / "benchmark_returns.parquet")

    if not skip_nav:
        nav_resp = em.fetch(
            ProviderRequest(
                dataset="fund_nav",
                instruments=tuple(sym_list),
                start=start_d,
                end=end_d,
            )
        )
        if not nav_resp.error and nav_resp.data is not None and not nav_resp.data.empty:
            nav_out = _nav_frame(nav_resp.data)
            _write_parquet_atomic(nav_out, out_root / "nav_iopv.parquet")

    write_etf_bundle_manifest(
        out_root,
        source_provider="qdata",
        source_version="1.0.0",
        price_basis=price_basis,
    )
    return out_root


def _bundle_sort_key(bundle_dir: Path) -> str:
    m = re.search(r"(\d{4}-\d{2}-\d{2}|\d{8})", bundle_dir.name)
    if not m:
        return bundle_dir.name
    raw = m.group(1).replace("-", "")
    return f"{raw[:4]}-{raw[4:6]}-{raw[6:8]}"


def _write_pointer_no_regress(pointer: Path, candidate: Path) -> None:
    if pointer.exists():
        current_text = pointer.read_text(encoding="utf-8").strip().splitlines()
        if current_text:
            current_path = Path(current_text[0].strip())
            if _bundle_sort_key(current_path) > _bundle_sort_key(candidate):
                return
    _write_text_atomic(str(candidate) + "\n", pointer)


def _merge_preserving_known_at(
    old_df: pd.DataFrame,
    new_df: pd.DataFrame,
    *,
    keys: list[str],
) -> pd.DataFrame:
    if old_df.empty:
        return new_df.copy()
    if new_df.empty:
        return old_df.copy()
    old_c = old_df.copy()
    new_c = new_df.copy()
    if "trade_date" in old_c.columns:
        old_c["trade_date"] = pd.to_datetime(old_c["trade_date"]).dt.strftime("%Y-%m-%d")
    if "trade_date" in new_c.columns:
        new_c["trade_date"] = pd.to_datetime(new_c["trade_date"]).dt.strftime("%Y-%m-%d")
    if "known_at" in old_c.columns and "known_at" in new_c.columns:
        for frame in (old_c, new_c):
            frame["known_at"] = parse_shanghai_series(frame["known_at"], errors="raise").dt.tz_localize(
                "Asia/Shanghai"
            )
        compare_shares = "fd_share" in old_c and "fd_share" in new_c
        prior = old_c[[*keys, "known_at", *(["fd_share"] if compare_shares else [])]].drop_duplicates(
            subset=keys, keep="last"
        )
        new_c = new_c.merge(
            prior.rename(columns={"known_at": "_prior_known_at", "fd_share": "_prior_shares"}),
            on=keys, how="left"
        )
        prior_times = new_c["_prior_known_at"]
        # When a late disclosure changes the merged row, no part of that
        # observation may be timestamped earlier than the later receipt.
        use_prior = prior_times.notna() & (
            new_c["known_at"].isna() | prior_times.gt(new_c["known_at"])
        )
        if compare_shares:
            # A repeat sample is not a new first observation.
            use_prior |= prior_times.notna() & new_c["fd_share"].eq(new_c.pop("_prior_shares"))
        new_c["known_at"] = prior_times.where(use_prior, new_c["known_at"])
        new_c = new_c.drop(columns=["_prior_known_at"])
    # Partial feeds such as us_tycr only supply a subset of the yield curve.
    prior_rows = old_c.drop_duplicates(subset=keys, keep="last").set_index(keys)
    incoming = new_c.drop_duplicates(subset=keys, keep="last").set_index(keys)
    merged = incoming.combine_first(prior_rows)
    columns = list(dict.fromkeys([*old_c.columns, *new_c.columns]))
    return merged.reset_index()[columns].sort_values(keys).reset_index(drop=True)


def update_etf_pit_bundle(
    previous: str | Path,
    output_root: str | Path,
    target_date: str | date,
    *,
    pointer: str | Path | None = None,
    lookback_days: int = 10,
    backfill_start: str | date | None = None,
    price_basis: str = "raw_with_adj_factor",
    skip_nav: bool = True,
    tencent_provider: TencentQuoteProvider | None = None,
    eastmoney_provider: EastMoneyMarketProvider | None = None,
) -> Path:
    """Incrementally update an ETF PIT bundle, refreshing ETF + index/benchmark bars."""
    prev_dir = Path(previous)
    target_d = _parse_date(target_date)
    root = Path(output_root)
    root.mkdir(parents=True, exist_ok=True)
    if (prev_dir / "bundle_manifest.yaml").exists() and not verify_etf_bundle_manifest(prev_dir)["ok"]:
        raise ValueError("Invalid source ETF bundle manifest")
    with tempfile.TemporaryDirectory(prefix=".etf-", dir=root) as work:
        stage = Path(work) / "candidate"
        stage.mkdir()
        _stage_update(prev_dir, stage, target_d, lookback_days, backfill_start, price_basis,
                      skip_nav, tencent_provider, eastmoney_provider)
        # Existing directories are immutable. A same-day reissue gets a
        # distinct name, so readers never observe an absent or partial tree.
        with FileLock(root / ".etf-update.lock", allowed_base=root):
            dest = root / f"bundle_{target_d.isoformat()}"
            if dest.exists() or dest.is_symlink():
                dest = root / f"{dest.name}_{uuid4().hex}"
            write_etf_bundle_manifest(stage, bundle_id=dest.name, price_basis=price_basis)
            if not verify_etf_bundle_manifest(stage)["ok"]:
                raise ValueError("ETF candidate failed manifest verification")
            os.replace(stage, dest)
            if pointer is not None:
                try:
                    _write_pointer_no_regress(Path(pointer), dest)
                except Exception:
                    os.replace(dest, stage)
                    raise
            return dest


def _stage_update(
    prev_dir: Path,
    dest_dir: Path,
    target_d: date,
    lookback_days: int,
    backfill_start: str | date | None,
    price_basis: str,
    skip_nav: bool,
    tencent_provider: TencentQuoteProvider | None,
    eastmoney_provider: EastMoneyMarketProvider | None,
) -> None:
    old_master = pd.read_parquet(prev_dir / "instrument_master.parquet")
    old_market = pd.read_parquet(prev_dir / "etf_market_daily.parquet")
    symbols = sorted(old_master["security_code"].astype(str).unique().tolist())

    if backfill_start is not None:
        fetch_start_d = _parse_date(backfill_start)
    else:
        fetch_start_d = (pd.Timestamp(target_d) - pd.Timedelta(days=lookback_days)).date()

    tc = tencent_provider or TencentQuoteProvider()
    em = eastmoney_provider or EastMoneyMarketProvider()

    new_market = _fetch_etf_with_failover(
        symbols,
        fetch_start_d,
        target_d,
        price_basis=price_basis,
        tencent=tc,
        eastmoney=em,
    )
    merged_market = _merge_preserving_known_at(
        old_market, new_market, keys=["trade_date", "security_code"]
    )

    _write_parquet_atomic(old_master, dest_dir / "instrument_master.parquet")
    _write_parquet_atomic(merged_market, dest_dir / "etf_market_daily.parquet")

    # Refresh index_market_daily & benchmark_returns if present in previous bundle
    prev_idx_pq = prev_dir / "index_market_daily.parquet"
    if prev_idx_pq.exists():
        old_idx = pd.read_parquet(prev_idx_pq)
        idx_codes = (
            sorted(old_idx["security_code"].astype(str).unique().tolist())
            if not old_idx.empty and "security_code" in old_idx.columns
            else [DEFAULT_BENCHMARK_INDEX]
        )
        new_idx = _fetch_index_with_failover(
            idx_codes, fetch_start_d, target_d, tencent=tc, eastmoney=em
        )
        merged_idx = _merge_preserving_known_at(
            old_idx, new_idx, keys=["trade_date", "security_code"]
        )
        _write_parquet_atomic(merged_idx, dest_dir / "index_market_daily.parquet")
        _write_parquet_atomic(
            _build_benchmark_returns(merged_idx), dest_dir / "benchmark_returns.parquet"
        )

    # Carry forward all remaining optional tables from previous bundle
    for stem in OPTIONAL_TABLES:
        prev_pq = prev_dir / f"{stem}.parquet"
        dest_pq = dest_dir / f"{stem}.parquet"
        if prev_pq.exists() and not dest_pq.exists():
            if stem == "nav_iopv":
                _write_parquet_atomic(_nav_floor(pd.read_parquet(prev_pq)), dest_pq)
            else:
                _copy_file_atomic(prev_pq, dest_pq)

    if not skip_nav:
        nav_resp = em.fetch(
            ProviderRequest(
                dataset="fund_nav",
                instruments=tuple(symbols),
                start=fetch_start_d,
                end=target_d,
            )
        )
        if not nav_resp.error and nav_resp.data is not None and not nav_resp.data.empty:
            new_nav = _nav_frame(nav_resp.data)
            nav_path = dest_dir / "nav_iopv.parquet"
            if nav_path.exists():
                old_nav = pd.read_parquet(nav_path)
                new_nav = _merge_preserving_known_at(
                    old_nav, new_nav, keys=["trade_date", "security_code"]
                )
            _write_parquet_atomic(new_nav, nav_path)


def sync_macro_datasets_to_bundle(
    bundle_dir: str | Path,
    *,
    start_date: str | date = "2015-01-01",
    fx_only: bool = False,
    skip_fx: bool = False,
    fx_source: str = "auto",
    expand_daily: bool = True,
    proxy_code: str = "510300.SH",
    index_code: str = "000300.SH",
    refresh_manifest: bool = True,
    refresh_manifest_only: bool = False,
    macro_provider: MacroFreeProvider | None = None,
) -> dict[str, int]:
    """Sync Tier-2 macro/valuation/FX tables into an ETF PIT bundle directory."""
    root = Path(bundle_dir)
    root.mkdir(parents=True, exist_ok=True)
    written: dict[str, int] = {}

    if refresh_manifest_only:
        write_etf_bundle_manifest(root)
        return written

    start_d = _parse_date(start_date)
    prov = macro_provider or MacroFreeProvider()

    if not fx_only:
        by_resp = prov.fetch(ProviderRequest(dataset="bond_yield", start=start_d))
        if not by_resp.error and by_resp.data is not None and not by_resp.data.empty:
            bdf = by_resp.data
            out_by = pd.DataFrame(
                {
                    "trade_date": pd.to_datetime(bdf["date"]).dt.strftime("%Y-%m-%d"),
                    "cn_10y": pd.to_numeric(bdf.get("yield_cn_10y"), errors="coerce"),
                    "us_10y": pd.to_numeric(bdf.get("yield_us_10y"), errors="coerce"),
                    "cn_2y": pd.to_numeric(bdf.get("yield_cn_2y"), errors="coerce"),
                    "us_2y": pd.to_numeric(bdf.get("yield_us_2y"), errors="coerce"),
                }
            ).dropna(subset=["trade_date"])
            out_by["known_at"] = _conservative_t1_open_known_at(out_by["trade_date"])
            by_path = root / "macro_bond_yield.parquet"
            if by_path.exists():
                out_by = _merge_preserving_known_at(
                    pd.read_parquet(by_path), out_by, keys=["trade_date"]
                )
            _write_parquet_atomic(out_by, by_path)
            written["macro_bond_yield"] = len(out_by)

        iv_resp = prov.fetch(
            ProviderRequest(dataset="index_valuation", instruments=(index_code,), start=start_d)
        )
        if not iv_resp.error and iv_resp.data is not None and not iv_resp.data.empty:
            vdf = iv_resp.data
            out_iv = pd.DataFrame(
                {
                    "trade_date": pd.to_datetime(vdf["date"]).dt.strftime("%Y-%m-%d"),
                    "index_code": vdf["index_code"].astype(str),
                    "pe_ttm": pd.to_numeric(vdf.get("pe_ttm", vdf.get("pe")), errors="coerce"),
                }
            ).dropna(subset=["trade_date", "pe_ttm"])
            etf_pq = root / "etf_market_daily.parquet"
            if expand_daily and etf_pq.exists():
                px_df = pd.read_parquet(etf_pq)
                expanded = expand_monthly_valuation_to_daily(
                    out_iv, px_df, proxy_code=proxy_code, index_code=index_code
                )
                expanded["trade_date"] = pd.to_datetime(expanded["trade_date"]).dt.strftime(
                    "%Y-%m-%d"
                )
                out_iv = expanded
            out_iv["known_at"] = _conservative_t1_open_known_at(out_iv["trade_date"])
            iv_path = root / "index_valuation.parquet"
            if iv_path.exists():
                out_iv = _merge_preserving_known_at(
                    pd.read_parquet(iv_path), out_iv, keys=["trade_date", "index_code"]
                )
            _write_parquet_atomic(out_iv, iv_path)
            written["index_valuation"] = len(out_iv)

    if not skip_fx:
        fx_resp = prov.fetch(
            ProviderRequest(
                dataset="currency_exchange_rate",
                start=start_d,
                parameters={"fx_source": fx_source},
            )
        )
        if not fx_resp.error and fx_resp.data is not None and not fx_resp.data.empty:
            fdf = fx_resp.data
            out_fx = pd.DataFrame(
                {
                    "trade_date": pd.to_datetime(fdf["date"]).dt.strftime("%Y-%m-%d"),
                    "usdcny": pd.to_numeric(fdf["usd_cny"], errors="coerce"),
                }
            ).dropna(subset=["trade_date", "usdcny"])
            out_fx["known_at"] = _conservative_t1_open_known_at(out_fx["trade_date"])
            fx_path = root / "macro_fx_usdcny.parquet"
            if fx_path.exists():
                out_fx = _merge_preserving_known_at(
                    pd.read_parquet(fx_path), out_fx, keys=["trade_date"]
                )
            _write_parquet_atomic(out_fx, fx_path)
            written["macro_fx_usdcny"] = len(out_fx)

    if refresh_manifest and (root / "etf_market_daily.parquet").exists():
        write_etf_bundle_manifest(root)
    return written


def sync_orthogonal_datasets_to_bundle(
    bundle_dir: str | Path,
    *,
    codes: list[str] | None = None,
    start_date: str | date = "2018-01-01",
    end_date: str | date | None = None,
    token: str | None = None,
    skip_options: bool = False,
    include_macro: bool = False,
    max_option_days: int = 0,
    refresh_manifest: bool = True,
    tushare_provider: TushareETFProvider | None = None,
) -> dict[str, int]:
    """Sync Tushare orthogonal ETF datasets (share flow, nav premium, option IV) into a bundle."""
    root = Path(bundle_dir)
    root.mkdir(parents=True, exist_ok=True)
    start_d = _parse_date(start_date)
    end_d = _parse_date(end_date) if end_date is not None else shanghai_today()
    prov = tushare_provider or TushareETFProvider(token=token)

    target_codes = list(codes or [])
    if not target_codes and (root / "instrument_master.parquet").exists():
        master = pd.read_parquet(root / "instrument_master.parquet")
        target_codes = sorted(master["security_code"].astype(str).unique().tolist())

    written: dict[str, int] = {}
    existing_prices = (
        pd.read_parquet(root / "etf_market_daily.parquet")
        if (root / "etf_market_daily.parquet").exists()
        else None
    )

    if target_codes:
        sf_resp = prov.fetch(
            ProviderRequest(
                dataset="etf_share_flow",
                instruments=tuple(target_codes),
                start=start_d,
                end=end_d,
            )
        )
        if not sf_resp.error and sf_resp.data is not None and not sf_resp.data.empty:
            sdf = sf_resp.data
            out_sf = pd.DataFrame(
                {
                    "trade_date": pd.to_datetime(sdf["date"]).dt.strftime("%Y-%m-%d"),
                    "security_code": sdf["etf_code"].astype(str),
                    "fd_share": pd.to_numeric(sdf["fd_share"], errors="coerce"),
                }
            )
            available = parse_date_series(sdf.reindex(columns=["available_at"]).available_at)
            announced = parse_date_series(sdf.reindex(columns=["ann_date"]).ann_date)
            # Missing source announcement: never backdate a historical pull.
            basis = available.fillna(announced).fillna(pd.Timestamp(shanghai_today()) + pd.Timedelta(days=1))
            floor = _conservative_t1_open_known_at(out_sf["trade_date"])
            receipt = (basis + pd.Timedelta(hours=8)).dt.tz_localize("Asia/Shanghai")
            out_sf["known_at"] = receipt.where(receipt > floor, floor)
            sf_path = root / "etf_share_flow.parquet"
            if sf_path.exists():
                out_sf = _merge_preserving_known_at(
                    pd.read_parquet(sf_path), out_sf, keys=["trade_date", "security_code"]
                )
            _write_parquet_atomic(out_sf, sf_path)
            written["etf_share_flow"] = len(out_sf)

        np_resp = prov.fetch(
            ProviderRequest(
                dataset="etf_nav_premium",
                instruments=tuple(target_codes),
                start=start_d,
                end=end_d,
                parameters={"existing_prices": existing_prices},
            )
        )
        if not np_resp.error and np_resp.data is not None and not np_resp.data.empty:
            ndf = np_resp.data
            out_np = pd.DataFrame(
                {
                    "trade_date": pd.to_datetime(ndf["date"]).dt.strftime("%Y-%m-%d"),
                    "security_code": ndf["etf_code"].astype(str),
                    "unit_nav": pd.to_numeric(ndf["unit_nav"], errors="coerce"),
                    "accum_nav": pd.to_numeric(ndf.get("accum_nav"), errors="coerce"),
                    "close": pd.to_numeric(ndf.get("close"), errors="coerce"),
                    "premium_rate": pd.to_numeric(ndf.get("premium_rate"), errors="coerce"),
                    "ann_date": pd.to_datetime(ndf["ann_date"]).dt.strftime("%Y-%m-%d"),
                }
            )
            out_np["known_at"] = _conservative_t1_open_known_at(out_np["ann_date"])
            np_path = root / "etf_nav_premium.parquet"
            if np_path.exists():
                out_np = _merge_preserving_known_at(
                    pd.read_parquet(np_path), out_np, keys=["trade_date", "security_code"]
                )
            _write_parquet_atomic(out_np, np_path)
            written["etf_nav_premium"] = len(out_np)

    if not skip_options:
        opt_resp = prov.fetch(
            ProviderRequest(
                dataset="etf_option_iv_surface",
                start=start_d,
                end=end_d,
                parameters={"max_trade_dates": max_option_days},
            )
        )
        if not opt_resp.error and opt_resp.data is not None and not opt_resp.data.empty:
            odf = opt_resp.data
            out_opt = odf.rename(columns={"date": "trade_date"}).copy()
            out_opt["trade_date"] = pd.to_datetime(out_opt["trade_date"]).dt.strftime("%Y-%m-%d")
            if "_source" in out_opt.columns:
                out_opt = out_opt.drop(columns=["_source"])
            out_opt["known_at"] = _conservative_t1_open_known_at(out_opt["trade_date"])
            opt_path = root / "etf_option_iv_surface.parquet"
            if opt_path.exists():
                opt_keys = (
                    ["trade_date", "underlying_code"]
                    if "underlying_code" in out_opt.columns
                    else ["trade_date"]
                )
                out_opt = _merge_preserving_known_at(
                    pd.read_parquet(opt_path), out_opt, keys=opt_keys
                )
            _write_parquet_atomic(out_opt, opt_path)
            written["etf_option_iv_surface"] = len(out_opt)

    if include_macro:
        by_resp = prov.fetch(ProviderRequest(dataset="bond_yield", start=start_d, end=end_d))
        if not by_resp.error and by_resp.data is not None and not by_resp.data.empty:
            bdf = by_resp.data
            out_by = pd.DataFrame(
                {
                    "trade_date": pd.to_datetime(bdf["date"]).dt.strftime("%Y-%m-%d"),
                    "cn_10y": pd.to_numeric(bdf.get("yield_cn_10y"), errors="coerce"),
                    "us_10y": pd.to_numeric(bdf.get("yield_us_10y"), errors="coerce"),
                    "cn_2y": pd.to_numeric(bdf.get("yield_cn_2y"), errors="coerce"),
                    "us_2y": pd.to_numeric(bdf.get("yield_us_2y"), errors="coerce"),
                }
            ).dropna(subset=["trade_date"])
            out_by["known_at"] = _conservative_t1_open_known_at(out_by["trade_date"])
            by_path = root / "macro_bond_yield.parquet"
            if by_path.exists():
                out_by = _merge_preserving_known_at(
                    pd.read_parquet(by_path), out_by, keys=["trade_date"]
                )
            _write_parquet_atomic(out_by, by_path)
            written["macro_bond_yield"] = len(out_by)

        iv_resp = prov.fetch(
            ProviderRequest(
                dataset="index_valuation",
                instruments=(DEFAULT_BENCHMARK_INDEX,),
                start=start_d,
                end=end_d,
            )
        )
        if not iv_resp.error and iv_resp.data is not None and not iv_resp.data.empty:
            vdf = iv_resp.data
            out_iv = pd.DataFrame(
                {
                    "trade_date": pd.to_datetime(vdf["date"]).dt.strftime("%Y-%m-%d"),
                    "index_code": vdf["index_code"].astype(str),
                    "pe_ttm": pd.to_numeric(vdf.get("pe_ttm", vdf.get("pe")), errors="coerce"),
                }
            ).dropna(subset=["trade_date", "pe_ttm"])
            out_iv["known_at"] = _conservative_t1_open_known_at(out_iv["trade_date"])
            iv_path = root / "index_valuation.parquet"
            if iv_path.exists():
                out_iv = _merge_preserving_known_at(
                    pd.read_parquet(iv_path), out_iv, keys=["trade_date", "index_code"]
                )
            _write_parquet_atomic(out_iv, iv_path)
            written["index_valuation"] = len(out_iv)

    if refresh_manifest and (root / "etf_market_daily.parquet").exists():
        write_etf_bundle_manifest(root)
    return written


def build_historical_pit_bundle(source: str | Path, destination: str | Path) -> Path:
    """Build an immutable engineering-only historical publication-time PIT bundle."""
    src_dir = Path(source)
    dst_dir = Path(destination)
    if dst_dir.exists() and any(dst_dir.iterdir()):
        raise FileExistsError(
            f"Destination bundle directory already exists and is non-empty: {dst_dir}"
        )
    dst_dir.mkdir(parents=True, exist_ok=True)

    for pq in sorted(src_dir.glob("*.parquet")):
        df = pd.read_parquet(pq)
        if pq.stem == "etf_market_daily" and "trade_date" in df.columns:
            df = df.copy()
            df["known_at"] = _t_close_known_at(df["trade_date"])
        if pq.stem == "nav_iopv":
            df = _nav_floor(df)
        _write_parquet_atomic(df, dst_dir / pq.name)

    write_etf_bundle_manifest(
        dst_dir,
        source_provider="qdata_historical_pit",
        source_version="1.0.0",
        extra_metadata={"engineering_historical_pit": True},
    )
    return dst_dir
