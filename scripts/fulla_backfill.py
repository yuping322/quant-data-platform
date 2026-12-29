"""Historical backfill for FullA v2 contracts fixed in PR #3 and current industry observations.

Supports safe, idempotent, key-preserving backfill for:
- industry (current SW2021 snapshot only; interval reconstruction lives in fulla_history)
- fina_indicator (enriches missing roe_waa, dt_eps, profit_dedt, ocf_to_profit, turnover cols)
- financial_balance (enriches missing bonds_payable and contract cols)
- shareholder_changes (signed change_shares from in_de + direction + avg_price)
- equity_pledge / stock_pledge_detail (pledge_ratio, total_pledge_ratio, total_shares_pledged, release fields)
- audit_opinion (announce_date + ann_date across annual reports)
- daily_basic (opt-in missing daily cross sections, append only)
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import time
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import pandas as pd

from qdata.api import DataQuery, ResultStatus, open_client
from qdata.catalog import Catalog
from qdata.contracts import DEFAULT_CONTRACTS
from qdata.providers.tushare import _normalize_fina_indicator, _normalize_financial_balance
from qdata.storage._parquet import write_atomic_parquet
from scripts import fulla_snapshot
from scripts.fulla_coverage import files_for, read
from scripts.fulla_daily_basic import backfill_daily_basic
from scripts.routine_update import refresh_manifest

SH_TZ = ZoneInfo("Asia/Shanghai")

# Keep the original "all" workload bounded. Long daily panels are opt-in.
DEFAULT_TABLES: tuple[str, ...] = (
    "industry",
    "fina_indicator",
    "financial_balance",
    "shareholder_changes",
    "equity_pledge",
    "stock_pledge_detail",
    "audit_opinion",
)

ALL_TABLES = (*DEFAULT_TABLES, "daily_basic")

FINA_ENRICH_COLS: tuple[str, ...] = (
    "roe_waa",
    "dt_eps",
    "profit_dedt",
    "ocf_to_profit",
    "assets_turnover",
    "ar_turnover",
    "inventory_turnover",
    "netprofit_cut_yoy",
)

_PERMANENT_ERR_TERMS = ("没有访问", "权限", "无权", "token", "积分不足")


def date_chunks(start_day: date, end_day: date, chunk_days: int) -> list[tuple[str, str]]:
    """Split [start_day, end_day] into inclusive YYYYMMDD string windows."""
    if end_day < start_day:
        return []
    out: list[tuple[str, str]] = []
    cur = start_day
    step = timedelta(days=max(1, chunk_days) - 1)
    while cur <= end_day:
        stop = min(cur + step, end_day)
        out.append((cur.strftime("%Y%m%d"), stop.strftime("%Y%m%d")))
        cur = stop + timedelta(days=1)
    return out


def quarter_periods(start_year: int, end_year: int, through_date: date) -> list[str]:
    """Return quarter-end YYYYMMDD strings in [start_year, end_year] up to through_date."""
    end_str = through_date.strftime("%Y%m%d")
    out: list[str] = []
    for year in range(start_year, end_year + 1):
        for suffix in ("0331", "0630", "0930", "1231"):
            p = f"{year}{suffix}"
            if p <= end_str:
                out.append(p)
    return out


class TushareBackfillClient:
    """Rate-limited Tushare Pro wrapper with retries and strict offset pagination."""

    def __init__(
        self,
        *,
        token: str | None = None,
        pro: Any | None = None,
        min_interval_sec: float = 0.25,
        max_retries: int = 5,
    ) -> None:
        self._token = (
            token
            or os.environ.get("QDATA_TUSHARE_TOKEN")
            or os.environ.get("TUSHARE_TOKEN")
            or ""
        ).strip()
        self._pro = pro
        self._min_interval_sec = min_interval_sec
        self._max_retries = max_retries
        self._last_call = 0.0

    def _get_pro(self) -> Any:
        if self._pro is None:
            if not self._token:
                raise RuntimeError("Missing TUSHARE_TOKEN / QDATA_TUSHARE_TOKEN")
            import tushare as ts  # lazy SDK import

            self._pro = ts.pro_api(self._token)
        return self._pro

    def call(self, api: str, **kwargs: Any) -> pd.DataFrame:
        pro = self._get_pro()
        last_exc: Exception | None = None
        for attempt in range(self._max_retries):
            elapsed = time.monotonic() - self._last_call
            if elapsed < self._min_interval_sec:
                time.sleep(self._min_interval_sec - elapsed)
            self._last_call = time.monotonic()
            try:
                fn = getattr(pro, api)
                df = fn(**kwargs)
                return df if isinstance(df, pd.DataFrame) else pd.DataFrame()
            except Exception as exc:
                msg = str(exc)
                if self._token:
                    msg = msg.replace(self._token, "***")
                if any(term in msg for term in _PERMANENT_ERR_TERMS):
                    raise RuntimeError(f"{api} permanent error: {msg}") from exc
                last_exc = exc
                sleep_s = min(30.0, 1.5 * (2**attempt))
                print(
                    f"::warning::{api} attempt {attempt + 1}/{self._max_retries} failed ({msg}); "
                    f"retrying in {sleep_s:.1f}s",
                    flush=True,
                )
                time.sleep(sleep_s)
        raise RuntimeError(f"{api} failed after {self._max_retries} attempts: {last_exc}") from last_exc

    def pages(self, api: str, *, limit: int = 5000, max_pages: int = 200, **kwargs: Any) -> pd.DataFrame:
        parts: list[pd.DataFrame] = []
        seen_digests: set[str] = set()
        for page_idx in range(max_pages):
            offset = page_idx * limit
            chunk = self.call(api, limit=limit, offset=offset, **kwargs)
            if chunk.empty:
                break
            digest = hashlib.sha256(
                pd.util.hash_pandas_object(chunk, index=False).values.tobytes()
            ).hexdigest()
            if digest in seen_digests:
                raise RuntimeError(f"{api}: pagination ignored at offset={offset}")
            seen_digests.add(digest)
            parts.append(chunk)
            if len(chunk) < limit:
                break
        else:
            raise RuntimeError(f"{api}: exceeded max_pages={max_pages}")
        return pd.concat(parts, ignore_index=True) if parts else pd.DataFrame()


def _cast_to_schema(frame: pd.DataFrame, schema: dict[str, str]) -> pd.DataFrame:
    data = frame[[c for c in frame.columns if c in schema]].copy()
    for col in data.columns:
        dtype = schema[col]
        if dtype == "date":
            data[col] = pd.to_datetime(data[col].astype("string"), format="mixed", errors="coerce").dt.date
        elif dtype == "float64":
            data[col] = pd.to_numeric(data[col], errors="coerce").astype("float64")
        elif dtype == "int64":
            data[col] = pd.to_numeric(data[col], errors="coerce").astype("Int64")
        elif dtype == "string":
            data[col] = data[col].astype("string").str.strip().replace("", pd.NA)
    return data


def _non_null_pct(frame: pd.DataFrame, cols: tuple[str, ...]) -> dict[str, float]:
    n = len(frame)
    if n == 0:
        return dict.fromkeys(cols, 0.0)
    return {
        c: round(float(frame[c].notna().mean() * 100.0), 2) if c in frame.columns else 0.0
        for c in cols
    }


def _replace_table_files(
    source: Path,
    name: str,
    frames_by_name: dict[str, pd.DataFrame],
    schema: dict[str, str],
) -> tuple[list[str], str]:
    contract = DEFAULT_CONTRACTS.get(name)
    layer = str(contract.metadata["storage_layer"])
    old_files = files_for(source, name)
    if old_files:
        layer = old_files[0].relative_to(source).parts[0]
    folder = source / layer / name
    folder.mkdir(parents=True, exist_ok=True)
    # Write new files atomically before removing old ones.
    written_paths: set[Path] = set()
    for filename, df in frames_by_name.items():
        if df.empty:
            continue
        target = folder / filename
        write_atomic_parquet(df, target, schema=schema)
        written_paths.add(target.resolve())
    replaced_rel: list[str] = []
    for old_path in old_files:
        if old_path.resolve() not in written_paths:
            replaced_rel.append(old_path.relative_to(source).as_posix())
            old_path.unlink()
    return replaced_rel, f"{layer}/{name}"


def _write_by_year(
    source: Path,
    name: str,
    data: pd.DataFrame,
    date_col: str,
    schema: dict[str, str],
) -> tuple[list[str], str]:
    years = pd.to_datetime(data[date_col].astype("string"), format="mixed", errors="coerce").dt.year
    frames: dict[str, pd.DataFrame] = {}
    for year, grp in data.groupby(years, dropna=False):
        fname = "undated.parquet" if pd.isna(year) else f"{int(year)}.parquet"
        frames[fname] = grp.reset_index(drop=True)
    return _replace_table_files(source, name, frames, schema)


def _table_schema(name: str, extra: dict[str, str] | None = None) -> dict[str, str]:
    schema = {f.name: f.dtype for f in DEFAULT_CONTRACTS.get(name).fields}
    if extra:
        schema.update(extra)
    return schema


def backfill_industry(
    source: Path,
    client: Any,
    *,
    observed: date,
) -> dict[str, Any]:
    """Preserve one observation per (symbol, fetch_date). Never backdate a reconstructed interval."""
    from scripts.fulla_supplement import normalize_current_industry

    existing = read(source, "industry")
    rows_before = len(existing)
    classes = client.call("index_classify", level="L1", src="SW2021")
    if classes.empty or "index_code" not in classes.columns or classes.index_code.isna().any():
        raise ValueError("index_classify returned no SW2021 L1 codes")
    parts = []
    for code in sorted(classes.index_code.unique()):
        raw = client.pages("index_member_all", l1_code=code, is_new="Y", limit=2000)
        if raw.empty or ("l1_code" in raw and not raw.l1_code.eq(code).fillna(False).all()):
            raise ValueError(f"missing or unexpected SW membership for {code}")
        parts.append(raw)
    df = normalize_current_industry(pd.concat(parts, ignore_index=True), observed)
    schema = _table_schema("industry")
    fresh = _cast_to_schema(df.assign(_source="tushare.index_member_all"), schema)
    fields = ("in_date", "out_date", "is_new")
    current_pct = _non_null_pct(fresh, fields)
    keys = list(DEFAULT_CONTRACTS.get("industry").storage_key)
    combined = fresh
    if not existing.empty:
        old = _cast_to_schema(existing, schema)
        if old[keys].isna().any().any() or old.duplicated(keys).any() or set(existing) - set(schema):
            raise ValueError("invalid or unsupported legacy industry data")
        # A same-day retry may fill missing attributes but cannot rewrite a classification.
        old = old.set_index(keys)
        update = fresh.set_index(keys)
        overlap = old.index.intersection(update.index)
        for col in old.columns.intersection(update.columns).difference(["_source", "source"]):
            left, right = old.loc[overlap, col], update.loc[overlap, col]
            if (left.notna() & right.notna() & left.ne(right)).any():
                raise ValueError(f"conflicting industry observation for {col}")
        combined = old.combine_first(update).reset_index()
    combined = combined[[c for c in schema if c in combined]].sort_values(keys).reset_index(drop=True)
    in_pct = _non_null_pct(combined, fields)
    digest = hashlib.sha256(
        pd.util.hash_pandas_object(combined, index=False).values.tobytes()
    ).hexdigest()[:16]
    replaced, table_path = _replace_table_files(
        source, "industry", {f"backfill_{digest}.parquet": combined}, schema
    )
    return {
        "table": "industry",
        "status": "ok",
        "table_path": table_path,
        "rows_before": rows_before,
        "rows_after": len(combined),
        "added_rows": len(combined) - rows_before,
        "non_null_pct": in_pct,
        "current_non_null_pct": current_pct,
        "current_symbols": len(fresh),
        "replaced_files": replaced,
    }


def _enrich_quarterly(
    existing: pd.DataFrame,
    fetched: pd.DataFrame,
    *,
    keys: tuple[str, ...],
    enrich_cols: tuple[str, ...],
    schema: dict[str, str],
    observed: date,
) -> pd.DataFrame:
    """Fill null values on existing rows by key without overwriting non-null values or dropping revisions."""
    old = _cast_to_schema(existing, schema).reset_index(drop=True)
    for col in existing.columns.difference(old.columns):
        old[col] = existing[col].reset_index(drop=True)
    if fetched.empty:
        return old

    # A later filing is another observation, never a source for an earlier revision.
    inc = _cast_to_schema(fetched, schema).dropna(subset=list(keys)).drop_duplicates()
    inc = inc.loc[inc.pub_date.between(inc.report_date, observed)].reset_index(drop=True)
    if inc.empty:
        return old
    if old.empty:
        old = inc.iloc[:0].copy()

    def identity(frame: pd.DataFrame) -> pd.MultiIndex:
        key = frame.reindex(columns=list(keys)).astype("string")
        if "report_type" in key:
            # Numeric report types in legacy shards can be stored as 1.0 instead of 1.
            key["report_type"] = key.report_type.str.replace(r"^(\d+)\.0+$", r"\1", regex=True)
        return pd.MultiIndex.from_frame(key)

    new_keys, old_keys = identity(inc), identity(old)
    if new_keys.has_duplicates:
        raise ValueError("Ambiguous same-day financial revisions")
    lookup = inc.set_axis(new_keys).reindex(old_keys).reset_index(drop=True)
    for col in enrich_cols:
        if col in lookup:
            old[col] = old[col].fillna(lookup[col]) if col in old else lookup[col]
    additions = inc.loc[~new_keys.isin(old_keys)]
    return pd.concat([old, additions], ignore_index=True) if not additions.empty else old


def backfill_fina_indicator(
    source: Path,
    client: Any,
    *,
    start_year: int,
    end_year: int,
    observed: date,
) -> dict[str, Any]:
    existing = read(source, "fina_indicator")
    rows_before = len(existing)
    schema = _table_schema("fina_indicator")
    before_pct = _non_null_pct(existing, ("roe_waa", "dt_eps", "profit_dedt", "ocf_to_profit"))
    parts: list[pd.DataFrame] = []
    for period in quarter_periods(start_year, end_year, observed):
        raw = client.pages("fina_indicator_vip", period=period, limit=5000)
        if not raw.empty:
            parts.append(_normalize_fina_indicator(raw))
    fetched = pd.concat(parts, ignore_index=True) if parts else pd.DataFrame()
    combined = _enrich_quarterly(
        existing,
        fetched,
        keys=DEFAULT_CONTRACTS.get("fina_indicator").storage_key,
        enrich_cols=FINA_ENRICH_COLS,
        schema=schema,
        observed=observed,
    )
    if len(combined) < rows_before:
        raise ValueError(f"fina_indicator shrank: {len(combined)} < {rows_before}")
    replaced, table_path = _write_by_year(source, "fina_indicator", combined, "report_date", schema)
    return {
        "table": "fina_indicator",
        "status": "ok",
        "table_path": table_path,
        "rows_before": rows_before,
        "rows_after": len(combined),
        "added_rows": len(combined) - rows_before,
        "non_null_pct_before": before_pct,
        "non_null_pct": _non_null_pct(combined, ("roe_waa", "dt_eps", "profit_dedt", "ocf_to_profit")),
        "replaced_files": replaced,
    }


def backfill_financial_balance(
    source: Path,
    client: Any,
    *,
    start_year: int,
    end_year: int,
    observed: date,
) -> dict[str, Any]:
    existing = read(source, "financial_balance")
    rows_before = len(existing)
    schema = _table_schema("financial_balance")
    before_pct = _non_null_pct(existing, ("bonds_payable",))
    parts: list[pd.DataFrame] = []
    for period in quarter_periods(start_year, end_year, observed):
        raw = client.pages("balancesheet_vip", period=period, limit=5000)
        if not raw.empty:
            parts.append(_normalize_financial_balance(raw))
    fetched = pd.concat(parts, ignore_index=True) if parts else pd.DataFrame()
    enrich_cols = tuple(
        c for c in schema if c not in ("symbol", "report_date", "report_type", "pub_date", "_source")
    )
    combined = _enrich_quarterly(
        existing,
        fetched,
        keys=DEFAULT_CONTRACTS.get("financial_balance").storage_key,
        enrich_cols=enrich_cols,
        schema=schema,
        observed=observed,
    )
    if len(combined) < rows_before:
        raise ValueError(f"financial_balance shrank: {len(combined)} < {rows_before}")
    replaced, table_path = _write_by_year(source, "financial_balance", combined, "report_date", schema)
    return {
        "table": "financial_balance",
        "status": "ok",
        "table_path": table_path,
        "rows_before": rows_before,
        "rows_after": len(combined),
        "added_rows": len(combined) - rows_before,
        "non_null_pct_before": before_pct,
        "non_null_pct": _non_null_pct(combined, ("bonds_payable",)),
        "replaced_files": replaced,
    }


def backfill_shareholder_changes(
    source: Path,
    client: Any,
    *,
    start_year: int,
    end_year: int,
    observed: date,
) -> dict[str, Any]:
    existing = read(source, "shareholder_changes")
    rows_before = len(existing)
    schema = _table_schema("shareholder_changes")
    end_day = min(date(end_year, 12, 31), observed)
    parts: list[pd.DataFrame] = []
    for s_str, e_str in date_chunks(date(start_year, 1, 1), end_day, 90):
        raw = client.pages("stk_holdertrade", start_date=s_str, end_date=e_str, limit=3000)
        if not raw.empty:
            parts.append(raw)
    has_de = False
    if parts:
        raw_all = pd.concat(parts, ignore_index=True)
        frame = raw_all.rename(
            columns={
                "ts_code": "symbol",
                "ann_date": "announce_date",
                "holder_name": "shareholder",
                "change_vol": "change_shares",
                "after_share": "after_shares",
            }
        ).copy()
        if "in_de" in frame.columns:
            direction = frame["in_de"].astype("string").str.strip().str.upper()
            frame["direction"] = direction
            has_de = bool(direction.eq("DE").fillna(False).any())
            if "change_shares" in frame.columns:
                raw_shares = pd.to_numeric(frame["change_shares"], errors="coerce")
                is_de = direction.eq("DE").fillna(False)
                is_in = direction.eq("IN").fillna(False)
                signed = raw_shares.where(~is_de, -raw_shares.abs())
                signed = signed.where(~is_in, raw_shares.abs())
                frame["change_shares"] = signed
        frame["_source"] = "stk_holdertrade"
        fresh = _cast_to_schema(frame, schema)
        fresh = fresh.dropna(subset=["symbol", "announce_date", "shareholder"])
    else:
        fresh = pd.DataFrame(columns=list(schema))
    old = _cast_to_schema(existing, schema) if not existing.empty else pd.DataFrame(columns=list(schema))
    combined = pd.concat([old, fresh], ignore_index=True)
    combined["_score"] = (
        combined["direction"].notna().astype("int64") * 2
        + combined["avg_price"].notna().astype("int64")
    )
    combined = (
        combined.sort_values(["symbol", "announce_date", "shareholder", "_score"], kind="mergesort")
        .drop_duplicates(subset=["symbol", "announce_date", "shareholder"], keep="last")
        .drop(columns=["_score"])
        .reset_index(drop=True)
    )
    if len(combined) < rows_before:
        raise ValueError(f"shareholder_changes shrank: {len(combined)} < {rows_before}")
    if has_de and not (combined["change_shares"] < 0).any():
        raise ValueError("shareholder_changes contains DE rows but no negative change_shares")
    replaced, table_path = _write_by_year(source, "shareholder_changes", combined, "announce_date", schema)
    return {
        "table": "shareholder_changes",
        "status": "ok",
        "table_path": table_path,
        "rows_before": rows_before,
        "rows_after": len(combined),
        "added_rows": len(combined) - rows_before,
        "negative_rows": int((combined["change_shares"] < 0).sum()),
        "positive_rows": int((combined["change_shares"] > 0).sum()),
        "non_null_pct": _non_null_pct(combined, ("direction", "avg_price", "change_shares")),
        "replaced_files": replaced,
    }


def backfill_pledge(
    source: Path,
    client: Any,
    *,
    targets: tuple[str, ...],
    start_year: int,
    end_year: int,
    observed: date,
) -> list[dict[str, Any]]:
    end_day = min(date(end_year, 12, 31), observed)
    parts: list[pd.DataFrame] = []
    for s_str, e_str in date_chunks(date(start_year, 1, 1), end_day, 60):
        raw = client.pages("pledge_detail", start_date=s_str, end_date=e_str, limit=2000)
        if not raw.empty:
            parts.append(raw)
    if parts:
        raw_all = pd.concat(parts, ignore_index=True).copy()
        if "pledge_amount" in raw_all.columns:
            raw_all["pledge_shares"] = pd.to_numeric(raw_all["pledge_amount"], errors="coerce") * 10000
        if "pledged_amount" in raw_all.columns:
            raw_all["total_shares_pledged"] = (
                pd.to_numeric(raw_all["pledged_amount"], errors="coerce") * 10000
            )
        if "p_total_ratio" in raw_all.columns:
            raw_all["pledge_ratio"] = pd.to_numeric(raw_all["p_total_ratio"], errors="coerce") / 100.0
        if "h_total_ratio" in raw_all.columns:
            raw_all["total_pledge_ratio"] = pd.to_numeric(raw_all["h_total_ratio"], errors="coerce") / 100.0
        norm = raw_all.rename(
            columns={
                "ts_code": "symbol",
                "ann_date": "announce_date",
                "holder_name": "pledgor",
                "pledgor": "pledgee",
                "end_date": "release_date",
            }
        )
        norm["_source"] = "pledge_detail"
    else:
        norm = pd.DataFrame()

    results: list[dict[str, Any]] = []
    for name in targets:
        existing = read(source, name)
        rows_before = len(existing)
        schema = _table_schema(name)
        old = _cast_to_schema(existing, schema) if not existing.empty else pd.DataFrame(columns=list(schema))
        fresh = (
            _cast_to_schema(norm, schema).dropna(subset=["symbol", "announce_date", "pledgor"])
            if not norm.empty
            else pd.DataFrame(columns=list(schema))
        )
        if old.empty:
            combined = fresh.copy()
        elif fresh.empty:
            combined = old.copy()
        else:
            combined = pd.concat([old, fresh], ignore_index=True)
        score = pd.Series(0, index=combined.index, dtype="int64")
        for col in ("pledge_ratio", "total_pledge_ratio", "total_shares_pledged", "is_release"):
            if col in combined.columns:
                score = score + combined[col].notna().astype("int64")
        combined["_score"] = score
        combined = (
            combined.sort_values(["symbol", "announce_date", "pledgor", "_score"], kind="mergesort")
            .drop_duplicates(subset=["symbol", "announce_date", "pledgor"], keep="last")
            .drop(columns=["_score"])
            .reset_index(drop=True)
        )
        if len(combined) < rows_before:
            raise ValueError(f"{name} shrank: {len(combined)} < {rows_before}")
        replaced, table_path = _write_by_year(source, name, combined, "announce_date", schema)
        check_cols = (
            ("pledge_ratio", "total_pledge_ratio", "is_release", "release_date")
            if name == "equity_pledge"
            else ("pledge_ratio", "total_shares_pledged", "is_release", "release_date")
        )
        results.append(
            {
                "table": name,
                "status": "ok",
                "table_path": table_path,
                "rows_before": rows_before,
                "rows_after": len(combined),
                "added_rows": len(combined) - rows_before,
                "non_null_pct": _non_null_pct(combined, check_cols),
                "replaced_files": replaced,
            }
        )
    return results


def backfill_audit_opinion(
    source: Path,
    client: Any,
    *,
    start_year: int,
    end_year: int,
    observed: date,
    max_audit_symbols: int = 0,
) -> dict[str, Any]:
    existing = read(source, "audit_opinion")
    rows_before = len(existing)
    schema = _table_schema("audit_opinion", extra={"fetch_date": "date"})

    parts: list[pd.DataFrame] = []
    mode = "bulk_period"
    probe_year = min(end_year, observed.year) - 1 if observed.month < 5 else min(end_year, observed.year)
    probe_year = max(start_year, probe_year)
    use_bulk = False
    try:
        probe = client.pages("fina_audit", period=f"{probe_year}1231", limit=5000)
        if not probe.empty and {"ts_code", "ann_date"} <= set(probe.columns):
            use_bulk = True
            parts.append(probe)
    except Exception as exc:
        print(f"::warning::fina_audit period probe failed ({exc}); falling back to per-symbol", flush=True)

    if use_bulk:
        for y in range(start_year, end_year + 1):
            if y == probe_year:
                continue
            period = f"{y}1231"
            if period > observed.strftime("%Y%m%d"):
                continue
            chunk = client.pages("fina_audit", period=period, limit=5000)
            if not chunk.empty:
                parts.append(chunk)
    else:
        mode = "per_symbol"
        stocks = read(source, "stock_info", ["symbol"])
        codes = sorted(
            stocks.loc[
                stocks["symbol"].astype("string").str.fullmatch(r"\d{6}\.(?:SH|SZ|BJ)", na=False), "symbol"
            ]
            .astype(str)
            .unique()
        )
        if max_audit_symbols > 0:
            codes = codes[:max_audit_symbols]
        start_s = f"{start_year}0101"
        end_s = observed.strftime("%Y%m%d")
        for code in codes:
            chunk = client.pages("fina_audit", ts_code=code, start_date=start_s, end_date=end_s, limit=500)
            if not chunk.empty:
                parts.append(chunk)

    if parts:
        raw_all = pd.concat(parts, ignore_index=True).copy()
        ann_dt = pd.to_datetime(raw_all["ann_date"].astype("string"), format="mixed", errors="coerce").dt.date
        rep_dt = pd.to_datetime(raw_all["end_date"].astype("string"), format="mixed", errors="coerce").dt.date
        valid = ann_dt.notna() & rep_dt.notna() & (ann_dt <= observed) & (ann_dt >= rep_dt)
        raw_all = raw_all.loc[valid].copy()
        norm = raw_all.rename(
            columns={
                "ts_code": "symbol",
                "end_date": "report_date",
                "audit_result": "opinion_type",
                "audit_agency": "auditor",
            }
        )
        norm["announce_date"] = norm["ann_date"]
        norm["fetch_date"] = observed
        norm["_source"] = "fina_audit"
        fresh = _cast_to_schema(norm, schema).dropna(subset=["symbol", "report_date"])
    else:
        fresh = pd.DataFrame(columns=list(schema))

    if not existing.empty:
        old = _cast_to_schema(existing, schema)
        if "ann_date" in old.columns:
            old["announce_date"] = old["announce_date"].where(old["announce_date"].notna(), old["ann_date"])
    else:
        old = pd.DataFrame(columns=list(schema))
    if old.empty:
        combined = fresh.copy()
    elif fresh.empty:
        combined = old.copy()
    else:
        combined = pd.concat([old, fresh], ignore_index=True)
    combined["_has_ann"] = combined["announce_date"].notna().astype("int64")
    combined = (
        combined.sort_values(["symbol", "report_date", "_has_ann"], kind="mergesort")
        .drop_duplicates(subset=["symbol", "report_date"], keep="last")
        .drop(columns=["_has_ann"])
        .reset_index(drop=True)
    )
    if len(combined) < rows_before:
        raise ValueError(f"audit_opinion shrank: {len(combined)} < {rows_before}")
    pct = _non_null_pct(combined, ("announce_date", "ann_date", "opinion_type"))
    if not combined.empty and pct["announce_date"] < 100.0:
        raise ValueError(f"audit_opinion announce_date has nulls: {pct['announce_date']}%")
    replaced, table_path = _write_by_year(source, "audit_opinion", combined, "report_date", schema)
    return {
        "table": "audit_opinion",
        "status": "ok",
        "mode": mode,
        "table_path": table_path,
        "rows_before": rows_before,
        "rows_after": len(combined),
        "added_rows": len(combined) - rows_before,
        "non_null_pct": pct,
        "replaced_files": replaced,
    }


def _parse_tables(raw: str) -> list[str]:
    if raw.strip().lower() == "all":
        return list(DEFAULT_TABLES)
    chosen = list(dict.fromkeys(t.strip() for t in raw.split(",")))
    unknown = [t for t in chosen if t not in ALL_TABLES]
    if unknown:
        raise ValueError(f"Unsupported backfill tables: {unknown}; allowed={ALL_TABLES}")
    return chosen


def run_backfill(
    root: Path,
    client: Any,
    *,
    tables: list[str],
    start_year: int,
    end_year: int,
    observed: date,
    max_audit_symbols: int = 0,
    minimum_tables: int = 40,
) -> dict[str, Any]:
    source = root / "market_data"
    base_sid = Catalog(root, read_only=True).current_snapshot()
    if not base_sid:
        raise ValueError("Missing active baseline snapshot")

    if not tables or set(tables) - set(ALL_TABLES) or not 1 <= start_year <= end_year <= observed.year:
        raise ValueError("Invalid backfill selection or year range")
    results: list[dict[str, Any]] = []
    if "industry" in tables:
        results.append(backfill_industry(source, client, observed=observed))
    if "fina_indicator" in tables:
        results.append(
            backfill_fina_indicator(
                source, client, start_year=start_year, end_year=end_year, observed=observed
            )
        )
    if "financial_balance" in tables:
        results.append(
            backfill_financial_balance(
                source, client, start_year=start_year, end_year=end_year, observed=observed
            )
        )
    if "shareholder_changes" in tables:
        results.append(
            backfill_shareholder_changes(
                source, client, start_year=start_year, end_year=end_year, observed=observed
            )
        )
    pledge_targets = tuple(t for t in ("equity_pledge", "stock_pledge_detail") if t in tables)
    if pledge_targets:
        results.extend(
            backfill_pledge(
                source,
                client,
                targets=pledge_targets,
                start_year=start_year,
                end_year=end_year,
                observed=observed,
            )
        )
    if "audit_opinion" in tables:
        results.append(
            backfill_audit_opinion(
                source,
                client,
                start_year=start_year,
                end_year=end_year,
                observed=observed,
                max_audit_symbols=max_audit_symbols,
            )
        )

    replaced_tables = [r["table"] for r in results]
    replaced_table_paths = sorted({r["table_path"] for r in results})
    replaced_files = sorted({p for r in results for p in r.get("replaced_files", [])})

    appended_table_paths = []
    if "daily_basic" in tables:
        panel = backfill_daily_basic(
            source, client, start_year=start_year, end_year=end_year, observed=observed
        )
        results.append(panel)
        appended_table_paths.append(panel["table_path"])

    new_sid = fulla_snapshot.build(
        root, source, minimum=minimum_tables, allow_replace=set(replaced_tables)
    )
    if fulla_snapshot.build(root, source, minimum=minimum_tables) != new_sid:
        raise ValueError("Backfill snapshot build is not idempotent")
    verification = fulla_snapshot.verify(root, source, minimum=minimum_tables)

    # Readback smoke verification for each backfilled table.
    ro = open_client(root, snapshot=new_sid)
    for name in replaced_tables:
        q = ro.query(DataQuery(name, columns=(), all_revisions=True))
        if q.status != ResultStatus.COMPLETE:
            raise ValueError(f"Readback failed for {name}: {q.status}")

    if appended_table_paths:
        latest = panel["latest"]
        q = ro.query(DataQuery("daily_basic", start=latest, end=latest, columns=("date", "turnover_rate_f")))
        if (
            q.status != ResultStatus.COMPLETE
            or q.data.empty
            or not q.data.turnover_rate_f.notna().any()
            or verification["by_table"]["daily_basic"] != panel["rows_after"]
        ):
            raise ValueError("Readback failed for daily_basic")

    # Update manifest.json while preserving routine metadata and updating row counts.
    manifest_path = root / "manifest.json"
    prior_manifest: dict[str, Any] = (
        json.loads(manifest_path.read_text(encoding="utf-8")) if manifest_path.exists() else {}
    )
    refresh_manifest(source, manifest_path, snapshot_id=new_sid)
    updated_manifest: dict[str, Any] = json.loads(manifest_path.read_text(encoding="utf-8"))
    routine = dict(prior_manifest.get("routine") or {})
    if routine:
        routine["snapshot"] = new_sid
        cov = dict(routine.get("coverage") or {})
        for tname, count in verification["by_table"].items():
            entry = dict(cov.get(tname) or {})
            entry["rows"] = count
            if tname == "daily_basic" and appended_table_paths:
                entry["latest"] = panel["latest"]
                entry.setdefault("state", "cached")
            cov[tname] = entry
        routine["coverage"] = cov
        updated_manifest["routine"] = routine
        manifest_path.write_text(
            json.dumps(updated_manifest, indent=2, ensure_ascii=False, allow_nan=False) + "\n",
            encoding="utf-8",
        )

    return {
        "base_snapshot": base_sid,
        "new_snapshot": new_sid,
        "start_year": start_year,
        "end_year": end_year,
        "observed": observed.isoformat(),
        "replaced_tables": replaced_tables,
        "appended_table_paths": appended_table_paths,
        "replaced_table_paths": replaced_table_paths,
        "replaced_files": replaced_files,
        "verification": {
            "tables": verification["tables"],
            "partitions": verification["partitions"],
            "files": verification["files"],
            "rows": verification["rows"],
        },
        "results": results,
    }


def _render_markdown(report: dict[str, Any]) -> str:
    lines = [
        "### FullA Historical Backfill Summary",
        "",
        f"- **Base snapshot**: `{report['base_snapshot']}`",
        f"- **New snapshot**: `{report['new_snapshot']}`",
        f"- **Range**: `{report['start_year']}`-`{report['end_year']}` (observed `{report['observed']}`)",
        "",
        "| Table | Before | After | Delta | Non-null % |",
        "|---|---:|---:|---:|---|",
    ]
    for r in report["results"]:
        pct = ", ".join(f"{k}={v}%" for k, v in r.get("non_null_pct", {}).items())
        lines.append(
            f"| `{r['table']}` | {r['rows_before']} | {r['rows_after']} | "
            f"+{r['added_rows']} | {pct} |"
        )
    return "\n".join(lines) + "\n"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Backfill historical FullA v2 tables")
    parser.add_argument("root", type=Path)
    parser.add_argument("--tables", default="all")
    parser.add_argument("--start-year", type=int, default=2015)
    parser.add_argument("--end-year", default="")
    parser.add_argument("--max-audit-symbols", type=int, default=0)
    parser.add_argument("--report", type=Path, required=True)
    args = parser.parse_args(argv)

    observed = datetime.now(SH_TZ).date()
    end_year = int(args.end_year) if str(args.end_year).strip() else observed.year
    tables = _parse_tables(args.tables)
    client = TushareBackfillClient()
    report = run_backfill(
        args.root,
        client,
        tables=tables,
        start_year=args.start_year,
        end_year=end_year,
        observed=observed,
        max_audit_symbols=args.max_audit_symbols,
    )
    args.report.parent.mkdir(parents=True, exist_ok=True)
    args.report.write_text(
        json.dumps(report, indent=2, ensure_ascii=False, allow_nan=False) + "\n",
        encoding="utf-8",
    )
    print(_render_markdown(report), flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
