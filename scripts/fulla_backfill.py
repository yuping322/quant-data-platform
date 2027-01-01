"""Historical backfill for FullA v2 contracts fixed in PR #3 and current industry observations.

Supports safe, idempotent, key-preserving backfill for:
- industry (current SW2021 snapshot only; interval reconstruction lives in fulla_history)
- fina_indicator (enriches missing roe_waa, dt_eps, profit_dedt, ocf_to_profit, turnover cols)
- financial_balance (enriches missing bonds_payable and contract cols)
- shareholder_changes (signed change_shares from in_de + direction + avg_price)
- equity_pledge / stock_pledge_detail (pledge_ratio, total_pledge_ratio, total_shares_pledged, release fields)
- audit_opinion (announce_date across annual reports; accepts legacy ann_date)
- stock_suspend (verify archived suspension and resumption keys against paginated source)
- daily_basic (opt-in missing daily cross sections, append only)
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import time
from datetime import date, datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Lock
from typing import Any
from zoneinfo import ZoneInfo

import duckdb
import numpy as np
import pandas as pd
import requests

from qdata.api import DataQuery, ResultStatus, open_client
from qdata.catalog import Catalog
from qdata.contracts import DEFAULT_CONTRACTS
from qdata.contracts.overlay import SHAREHOLDER_DISCLOSURES
from qdata.providers.tushare import (
    FINA_FIELDS,
    _normalize_fina_indicator,
    _normalize_financial_balance,
    _normalize_financial_cashflow,
    _normalize_financial_income,
)
from qdata.storage._io import write_text_atomic
from qdata.storage._parquet import write_atomic_parquet
from qdata.time_utils import shanghai_now
from scripts import fulla_snapshot
from scripts.fulla_coverage import event_identity, files_for, max_day, read
from scripts.fulla_daily_basic import backfill_daily_basic
from scripts.fulla_gaps import PRIMARY, backfill_primary, calendar, check_reference
from scripts.fulla_maintenance import MAINTENANCE, run_maintenance
from scripts.fulla_panels import backfill_money_flow, backfill_options, backfill_shareholder
from scripts.fulla_prefetch import ordered_pages
from scripts.fulla_supplement_history import SUPPLEMENT_HISTORY, backfill_supplements
from scripts.fulla_views import OPTION_REBUILDS
from scripts.fulla_views import STATEMENTS as DERIVED_STATEMENTS
from scripts.routine_update import refresh_manifest

SH_TZ = ZoneInfo("Asia/Shanghai")

CONFIRMED_TABLES = frozenset({"fund_nav", "etf_nav_premium", *SHAREHOLDER_DISCLOSURES})
CONFIRMED_COUNTS = (
    "nav_unpriced_held",
    "nav_unannounced_held",
    "nav_announcement_recovered",
    "nav_missing_sessions",
    "holder_held_rows",
    "holder_held_filings",
    "holder_reasons",
    "holder_window_count",
    "holder_empty_windows",
    "holder_years",
)


def check_scope(tables, confirmed_only):
    if confirmed_only and (not tables or not set(tables) <= CONFIRMED_TABLES):
        raise ValueError("Confirmed-only windows require fund NAV, premium or shareholder disclosures")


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

STATEMENTS = {
    "financial_balance": ("balancesheet_vip", _normalize_financial_balance),
    "financial_income": ("income_vip", _normalize_financial_income),
    "financial_cashflow": ("cashflow_vip", _normalize_financial_cashflow),
}
EXTERNAL_TABLES = ("etf_nav_premium", "etf_share_flow", "fund_nav", "bond_yield", "currency_exchange_rate")
ALL_TABLES = (
    *DEFAULT_TABLES,
    "dragon_tiger_detail",
    *MAINTENANCE,
    *SUPPLEMENT_HISTORY,
    *DERIVED_STATEMENTS,
    *OPTION_REBUILDS,
    *PRIMARY,
    "daily_basic",
    "financial_income",
    "financial_cashflow",
    "money_flow",
    "stock_suspend",
    *sorted(SHAREHOLDER_DISCLOSURES),
    *EXTERNAL_TABLES,
    "option_list",
    "option_daily",
    "option_stats",
)

FINA_ENRICH_COLS = tuple(
    field.name
    for field in DEFAULT_CONTRACTS.get("fina_indicator").fields
    if field.name not in (*DEFAULT_CONTRACTS.get("fina_indicator").storage_key, "_source")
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
        checkpoint_dir: Path | None = None,
        observed: date | None = None,
    ) -> None:
        self._token = (
            token or os.environ.get("QDATA_TUSHARE_TOKEN") or os.environ.get("TUSHARE_TOKEN") or ""
        ).strip()
        self._pro = pro
        self._min_interval_sec = min_interval_sec
        self._max_retries = max_retries
        self._last_call = 0.0
        self._throttle = Lock()
        self.parallel_pages = True
        self.share_clock = shanghai_now if pro is None else None
        self.observed = observed or datetime.now(SH_TZ).date()
        self.checkpoint_dir = checkpoint_dir
        self.hits = self.requests = 0

    def _get_pro(self) -> Any:
        if self._pro is None:
            if not self._token:
                raise RuntimeError("Missing TUSHARE_TOKEN / QDATA_TUSHARE_TOKEN")
            import tushare as ts  # lazy SDK import

            try:
                self._pro = ts.pro_api(self._token, timeout=25)
                self._pro._DataApi__http_url = "https://api.waditu.com/dataapi"
            except Exception:
                raise RuntimeError("Tushare initialization failed") from None
        return self._pro

    def call(self, api: str, **kwargs: Any) -> pd.DataFrame:
        # Scope the directory to one private retry batch. Keys contain no credentials.
        if self.checkpoint_dir is None:
            return self._request(api, **kwargs)
        as_of = (
            self.observed.isoformat() if api in {"index_classify", "index_member_all", "opt_basic"} else None
        )
        query = json.dumps(
            [1, api, kwargs, as_of] if as_of else [1, api, kwargs],
            allow_nan=False,
            sort_keys=True,
            separators=(",", ":"),
        )
        key = hashlib.sha256(query.encode()).hexdigest()
        folder = self.checkpoint_dir / key[:2]
        folder.mkdir(parents=True, exist_ok=True)
        matches = list(folder.glob(f"{key}.*.parquet"))
        if matches:
            path = matches[0]
            if (
                len(matches) != 1
                or path.is_symlink()
                or path.name != f"{key}.{fulla_snapshot.digest(path)}.parquet"
            ):
                raise ValueError(f"{api}: corrupt checkpoint")
            frame = pd.read_parquet(path)
            with self._throttle:
                self.hits += 1
            return frame
        frame = self._request(api, **kwargs)
        if not frame.empty:
            with TemporaryDirectory(dir=folder) as tmp:
                path = Path(tmp) / "page.tmp"
                frame.to_parquet(path, index=False)
                path.replace(folder / f"{key}.{fulla_snapshot.digest(path)}.parquet")
        return frame

    def _request(self, api: str, **kwargs: Any) -> pd.DataFrame:
        for attempt in range(self._max_retries):
            # One shared request clock for all pages, sessions and retries.
            # Release it before waiting for the network.
            with self._throttle:
                pro = self._get_pro()
                elapsed = time.monotonic() - self._last_call
                if elapsed < self._min_interval_sec:
                    time.sleep(self._min_interval_sec - elapsed)
                self._last_call = time.monotonic()
                self.requests += 1
            try:
                fn = getattr(pro, api)
                df = fn(**kwargs)
                if not isinstance(df, pd.DataFrame) or len(df) > kwargs.get("limit", len(df)):
                    raise ValueError("Invalid page")
                return df
            except Exception as exc:
                msg = str(exc)
                if self._token:
                    msg = msg.replace(self._token, "***")
                if any(term in msg.lower() for term in _PERMANENT_ERR_TERMS):
                    raise PermissionError(f"{api} permanent error") from None
                if attempt + 1 == self._max_retries:
                    if api in {"cashflow_vip", "income_vip", "balancesheet_vip", "fina_indicator_vip"} and (
                        isinstance(exc, (TimeoutError, requests.Timeout)) or "timed out" in msg.lower()
                    ):
                        raise TimeoutError(f"{api} timeout after {self._max_retries} attempts") from None
                    break
                sleep_s = min(30.0, 1.5 * (2**attempt))
                print(
                    f"::warning::{api} attempt {attempt + 1}/{self._max_retries} failed; "
                    f"retrying in {sleep_s:.1f}s",
                    flush=True,
                )
                time.sleep(sleep_s)
        raise RuntimeError(f"{api} failed after {self._max_retries} attempts") from None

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
    return {c: round(float(frame[c].notna().mean() * 100.0), 2) if c in frame.columns else 0.0 for c in cols}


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
    if data.empty:
        if files_for(source, name):
            raise ValueError(f"{name}: refusing empty replacement")
        return [], f"{DEFAULT_CONTRACTS.get(name).metadata['storage_layer']}/{name}"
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
    digest = hashlib.sha256(pd.util.hash_pandas_object(combined, index=False).values.tobytes()).hexdigest()[
        :16
    ]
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


def _quarantine_conflicts(review_dir: Path, frame: pd.DataFrame) -> str | None:
    """Write conflicting rows to disclosure_review without modifying existing history."""
    if frame.empty:
        return None
    review_dir.mkdir(parents=True, exist_ok=True)
    digest = hashlib.sha256(pd.util.hash_pandas_object(frame, index=False).values.tobytes()).hexdigest()
    target = review_dir / f"{digest}.parquet"
    if not target.exists():
        write_atomic_parquet(frame, target)
    return target.name


def _enrich_quarterly(
    existing: pd.DataFrame,
    fetched: pd.DataFrame,
    *,
    keys: tuple[str, ...],
    enrich_cols: tuple[str, ...],
    schema: dict[str, str],
    observed: date,
    name: str = "",
    review_root: Path | None = None,
    client: Any = None,
) -> tuple[pd.DataFrame, dict[str, Any]]:
    """Fill null values on existing rows by key without overwriting non-null values or dropping revisions."""
    stats: dict[str, Any] = {"revisions_resolved": 0, "conflicting_rows_held": 0}
    old = _cast_to_schema(existing, schema).reset_index(drop=True)
    for col in existing.columns.difference(old.columns):
        old[col] = existing[col].reset_index(drop=True)
    if fetched.empty:
        return old, stats

    # A later filing is another observation, never a source for an earlier revision.
    rev_flag = (
        fetched["_revision_flag"].reset_index(drop=True) if "_revision_flag" in fetched.columns else None
    )
    inc = _cast_to_schema(fetched, schema).reset_index(drop=True)
    if rev_flag is not None:
        inc["_revision_flag"] = rev_flag
    inc = inc.dropna(subset=list(keys)).copy()
    if "report_type" in inc.columns:
        inc["report_type"] = (
            inc["report_type"].astype("string").str.replace(r"^(\d+)\.0+$", r"\1", regex=True)
        )
    valid = pd.to_datetime(inc.pub_date).between(pd.to_datetime(inc.report_date), pd.Timestamp(observed))
    inc = inc.loc[valid].reset_index(drop=True)
    stats["excluded_disclosure_rows"] = len(fetched) - len(inc)
    if inc.empty:
        return old, stats

    from qdata.providers._disclosures import resolve_revisions
    from scripts.fulla_filing_resolution import confirm_filings

    inc, pending, resolved = resolve_revisions(inc, list(keys))
    confirmed = inc.iloc[:0]
    if client is not None and not pending.empty:
        confirmed, remaining = confirm_filings(
            name, pending, list(keys), client.pages, observed, stats,
            parallel=getattr(client, "parallel_pages", False) is True,
        )
        if not confirmed.empty:
            if review_root is not None:
                stats["confirmed_evidence"] = _quarantine_conflicts(
                    review_root / "confirmed" / name, pending.loc[~pending.index.isin(remaining.index)]
                )
            inc = pd.concat([inc, confirmed], ignore_index=True)
            resolved += len(confirmed)
        pending = remaining
    stats["revisions_resolved"] = int(resolved)
    stats["accepted_rows"] = len(inc)
    if not pending.empty:
        stats["conflicting_rows_held"] = len(pending)
        stats["held_by_report_year"] = (
            pd.to_datetime(pending.report_date).dt.year.value_counts().sort_index().to_dict()
        )
        print(
            f"::warning::{name or 'quarterly'} held {len(pending)} conflicting disclosure rows for review",
            flush=True,
        )
        if review_root is not None:
            saved = _quarantine_conflicts(review_root / (name or "quarterly"), pending)
            if saved is not None:
                stats["review_file"] = saved
    if inc.empty:
        return old, stats
    if old.empty:
        old = inc.iloc[:0].copy()

    def identity(frame: pd.DataFrame) -> pd.MultiIndex:
        key = frame.reindex(columns=list(keys)).astype("string")
        if "report_type" in key:
            # Numeric report types in legacy shards can be stored as 1.0 instead of 1.
            key["report_type"] = key.report_type.str.replace(r"^(\d+)\.0+$", r"\1", regex=True)
        return pd.MultiIndex.from_frame(key)

    new_keys, old_keys = identity(inc), identity(old)
    if new_keys.has_duplicates or old_keys.has_duplicates:
        raise ValueError(f"{name}: ambiguous financial identity after normalization")
    lookup = inc.set_axis(new_keys).reindex(old_keys).reset_index(drop=True)
    if not confirmed.empty:
        # A company lookup can disambiguate bulk rows but cannot rewrite an
        # incompatible, previously published revision under the same PIT key.
        affected = old_keys.isin(identity(confirmed))
        changes = pd.Series(False, index=old.index)
        for col in enrich_cols:
            if col in old and col in lookup:
                changes |= old[col].notna() & lookup[col].notna() & old[col].ne(lookup[col])
        changes &= affected
        if changes.any():
            stats["existing_key_conflicts"] = int(changes.sum())
            stats["accepted_rows"] -= int(changes.sum())
            if review_root is not None:
                stats["existing_review_file"] = _quarantine_conflicts(
                    review_root / "existing_keys" / name, lookup.loc[changes]
                )
            lookup.loc[changes, [c for c in enrich_cols if c in lookup]] = np.nan
    for col in enrich_cols:
        if col in lookup:
            old[col] = old[col].fillna(lookup[col]) if col in old else lookup[col]
    additions = inc.loc[~new_keys.isin(old_keys)]
    combined = pd.concat([old, additions], ignore_index=True) if not additions.empty else old
    return combined, stats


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
    missing_periods = []
    for period in quarter_periods(start_year, end_year, observed):
        raw = client.pages("fina_indicator_vip", period=period, limit=5000, fields=FINA_FIELDS)
        if not raw.empty:
            raw = raw.loc[raw.end_date.astype("string").str.replace("-", "", regex=False).eq(period)]
        if raw.empty:
            missing_periods.append(period)
        else:
            if raw.ts_code.isna().any():
                raise ValueError("fina_indicator: missing report identity")
            norm = _normalize_fina_indicator(raw)
            if "update_flag" in raw.columns:
                norm["_revision_flag"] = raw["update_flag"].to_numpy()
            parts.append(norm)
    fetched = pd.concat(parts, ignore_index=True) if parts else pd.DataFrame()
    combined, rev_stats = _enrich_quarterly(
        existing,
        fetched,
        keys=DEFAULT_CONTRACTS.get("fina_indicator").storage_key,
        enrich_cols=FINA_ENRICH_COLS,
        schema=schema,
        observed=observed,
        name="fina_indicator",
        review_root=source.parent / "disclosure_review",
        client=client,
    )
    if len(combined) < rows_before:
        raise ValueError(f"fina_indicator shrank: {len(combined)} < {rows_before}")
    replaced, table_path = _write_by_year(source, "fina_indicator", combined, "report_date", schema)
    return {
        "table": "fina_indicator",
        "missing_periods": missing_periods,
        "status": "ok" if rev_stats.get("accepted_rows") else "empty",
        "unavailable_fields": [
            c for c in FINA_ENRICH_COLS if c not in fetched or not fetched[c].notna().any()
        ],
        "table_path": table_path,
        "rows_before": rows_before,
        "rows_after": len(combined),
        "added_rows": len(combined) - rows_before,
        "non_null_pct_before": before_pct,
        "non_null_pct": _non_null_pct(combined, ("roe_waa", "dt_eps", "profit_dedt", "ocf_to_profit")),
        "replaced_files": replaced,
        **rev_stats,
    }


def backfill_financial_balance(
    source: Path,
    client: Any,
    *,
    start_year: int,
    end_year: int,
    observed: date,
    name: str = "financial_balance",
) -> dict[str, Any]:
    api, normalize = STATEMENTS[name]
    existing = read(source, name)
    rows_before = len(existing)
    schema = _table_schema(name)
    metrics = tuple(c for c in schema if c not in (*DEFAULT_CONTRACTS.get(name).storage_key, "_source"))
    before_pct = _non_null_pct(existing, metrics)
    parts: list[pd.DataFrame] = []
    missing_periods = []
    for period in quarter_periods(start_year, end_year, observed):
        raw = client.pages(api, period=period, limit=5000)
        if not raw.empty:
            raw = raw.loc[raw.end_date.astype("string").str.replace("-", "", regex=False).eq(period)]
        if raw.empty:
            missing_periods.append(period)
        else:
            if "report_type" not in raw or raw[["report_type", "ts_code"]].isna().any().any():
                raise ValueError(f"{api}: missing report identity")
            norm = normalize(raw).assign(_source=api)
            if "update_flag" in raw.columns:
                norm["_revision_flag"] = raw["update_flag"].to_numpy()
            parts.append(norm)
    fetched = pd.concat(parts, ignore_index=True) if parts else pd.DataFrame()
    enrich_cols = tuple(
        c for c in schema if c not in ("symbol", "report_date", "report_type", "pub_date", "_source")
    )
    combined, rev_stats = _enrich_quarterly(
        existing,
        fetched,
        keys=DEFAULT_CONTRACTS.get(name).storage_key,
        enrich_cols=enrich_cols,
        schema=schema,
        observed=observed,
        name=name,
        review_root=source.parent / "disclosure_review",
        client=client,
    )
    if len(combined) < rows_before:
        raise ValueError(f"{name} shrank: {len(combined)} < {rows_before}")
    replaced, table_path = _write_by_year(source, name, combined, "report_date", schema)
    return {
        "table": name,
        "status": "ok" if rev_stats.get("accepted_rows") else "empty",
        "missing_periods": missing_periods,
        "unavailable_fields": [c for c in metrics if c not in fetched or not fetched[c].notna().any()],
        "table_path": table_path,
        "rows_before": rows_before,
        "rows_after": len(combined),
        "added_rows": len(combined) - rows_before,
        "non_null_pct_before": before_pct,
        "non_null_pct": _non_null_pct(combined, metrics),
        "replaced_files": replaced,
        **rev_stats,
    }


def _legacy_events(existing, schema):
    # Never discard provider-specific fields when enriching an older archive.
    old = _cast_to_schema(existing, schema)
    for field in existing.columns.difference(old.columns):
        old[field] = existing[field]
    return old


def _align_legacy_ranks(name, old, fresh):
    """Only use a unique, size-matched event to recover a legacy rank or trade direction."""
    if old.empty or fresh.empty:
        return old
    changes = name == "shareholder_changes"
    amount = "change_shares" if changes else "pledge_shares"
    if amount not in old or amount not in fresh:
        return old
    group = ["symbol", "announce_date", "shareholder" if changes else "pledgor"]
    old = old.copy()
    if "rank" not in old:
        old["rank"] = pd.Series(pd.NA, dtype="Int64", index=old.index)
    if changes and "direction" not in old:
        old["direction"] = pd.Series(pd.NA, dtype="string", index=old.index)
    unknown = old["rank"].isna()
    if changes:
        unknown |= old.direction.isna()
    if not unknown.any():
        return old
    rows = old.loc[unknown & old[amount].notna()].assign(_idx=lambda x: x.index)
    candidates = rows.merge(fresh, on=group, suffixes=("", "_new"), how="inner")
    matched = candidates[amount].abs().eq(candidates[amount + "_new"].abs())
    checks = (
        ["direction", "after_shares", "avg_price"] if changes else ["pledgee", "start_date", "is_release"]
    )
    for col in checks:
        if col + "_new" in candidates:
            x, y = candidates[col], candidates[col + "_new"]
            matched &= x.isna() | y.isna() | x.eq(y)
    candidates = candidates[matched]
    matches = candidates.loc[~candidates._idx.duplicated(keep=False)].set_index("_idx")
    if matches.empty:
        return old
    missing = matches.index[matches["rank"].isna()]
    old.loc[missing, "rank"] = matches.loc[missing, "rank_new"]
    if changes:
        unsigned = matches.index[matches.direction.isna() & matches.direction_new.isin(["DE", "IN"])]
        old.loc[unsigned, "direction"] = matches.loc[unsigned, "direction_new"]
        old.loc[unsigned, amount] = matches.loc[unsigned, amount + "_new"]
    return old


def _merge_events(
    name: str,
    old: pd.DataFrame,
    fresh: pd.DataFrame,
    *,
    review_root: Path | None = None,
) -> tuple[pd.DataFrame, dict[str, Any]]:
    """Quarantine ambiguous duplicate or conflicting events instead of collapsing or aborting."""
    stats: dict[str, Any] = {"conflicting_rows_held": 0, "existing_key_conflicts": 0}
    keys = list(DEFAULT_CONTRACTS.get(name).storage_key)
    fresh = fresh.drop_duplicates().reset_index(drop=True)
    if "rank" in keys:
        from scripts.fulla_event_resolution import complete_observations, legacy_alignment_inputs

        count = len(fresh)
        metrics = [c for c in fresh if c not in (*keys, "_source")]
        fresh = complete_observations(name, fresh, keys, metrics)
        if len(fresh) < count:
            stats["verified_event_projections"] = count - len(fresh)
        old, candidates = legacy_alignment_inputs(old, fresh, keys)
        old = _align_legacy_ranks(name, old, candidates)
    if not old.empty and old.duplicated(keys).any():
        raise ValueError(f"{name}: ambiguous existing event identity")
    if not fresh.empty:
        ambiguous = fresh[keys].isna().any(axis=1) | fresh.duplicated(keys, keep=False)
        if not old.empty and old[keys].isna().any().any():
            # An unresolved legacy key cannot license a second copy under a new identity.
            coarse = [k for k in keys if k not in {"direction", "rank"}]
            unknown = pd.MultiIndex.from_frame(old.loc[old[keys].isna().any(axis=1), coarse])
            ambiguous |= pd.MultiIndex.from_frame(fresh[coarse]).isin(unknown)
        if ambiguous.any():
            held_df = fresh.loc[ambiguous].copy()
            stats["conflicting_rows_held"] = len(held_df)
            if review_root is not None:
                stats["review_file"] = _quarantine_conflicts(review_root / name, held_df)
            fresh = fresh.loc[~ambiguous].copy()
    if fresh.empty or old.empty:
        return (old if fresh.empty else fresh).reset_index(drop=True), stats

    left, right = old.set_index(keys), fresh.set_index(keys)
    overlap = left.index.intersection(right.index)
    conflict_mask = pd.Series(False, index=overlap)
    for col in left.columns.intersection(right.columns).difference(["_source", "fetch_date"]):
        x, y = left.loc[overlap, col], right.loc[overlap, col]
        if pd.api.types.is_numeric_dtype(x) or pd.api.types.is_numeric_dtype(y):
            same = pd.Series(
                np.isclose(
                    pd.to_numeric(x, errors="coerce").to_numpy(float, na_value=np.nan),
                    pd.to_numeric(y, errors="coerce").to_numpy(float, na_value=np.nan),
                    atol=1e-12,
                    rtol=1e-10,
                ),
                index=overlap,
            )
        elif col.endswith("date"):
            xd = pd.to_datetime(x.astype("string"), format="mixed", errors="coerce").dt.date
            yd = pd.to_datetime(y.astype("string"), format="mixed", errors="coerce").dt.date
            same = xd.eq(yd).fillna(False)
        else:
            same = x.astype("string").str.strip().eq(y.astype("string").str.strip()).fillna(False)
        conflict_mask = conflict_mask | (x.notna() & y.notna() & ~same)
    conflict_keys = overlap[conflict_mask.fillna(False)]
    if len(conflict_keys):
        conflict_df = right.loc[conflict_keys].reset_index()
        stats["existing_key_conflicts"] = len(conflict_df)
        print(
            f"::warning::{name} held {len(conflict_df)} conflicting existing-key updates for review",
            flush=True,
        )
        if review_root is not None:
            saved = _quarantine_conflicts(review_root / "existing_keys" / name, conflict_df)
            if saved is not None:
                stats["existing_key_review_file"] = saved
        right = right.drop(index=conflict_keys)
    return left.combine_first(right).reset_index(), stats


def _event_rows(parts, first, stop):
    # Ignore overlapping window echoes, but fail on ambiguous events within a window.
    records = pd.concat(parts, ignore_index=True).drop_duplicates()
    days = pd.to_datetime(records.ann_date.astype("string"), format="mixed").dt.date
    return records.loc[days.between(first, stop)].copy()


def backfill_shareholder_changes(
    source: Path,
    client: Any,
    *,
    start_year: int,
    end_year: int,
    observed: date,
    start_date: date | None = None,
) -> dict[str, Any]:
    existing = read(source, "shareholder_changes")
    rows_before = len(existing)
    schema = _table_schema("shareholder_changes")
    end_day = min(date(end_year, 12, 31), observed)
    parts: list[pd.DataFrame] = []
    first = start_date or date(start_year, 1, 1)
    for s_str, e_str in date_chunks(first, end_day, 90):
        raw = client.pages("stk_holdertrade", start_date=s_str, end_date=e_str, limit=3000)
        if not raw.empty:
            parts.append(raw)
    if parts:
        raw_all = _event_rows(parts, first, end_day)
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
    old = _legacy_events(existing, schema) if not existing.empty else pd.DataFrame(columns=list(schema))
    if "direction" not in fresh:
        fresh["direction"] = pd.NA
    fresh = event_identity("shareholder_changes", fresh)
    combined, merge_stats = _merge_events(
        "shareholder_changes",
        old,
        fresh,
        review_root=source.parent / "disclosure_review",
    )
    if len(combined) < rows_before:
        raise ValueError(f"shareholder_changes shrank: {len(combined)} < {rows_before}")
    replaced, table_path = _write_by_year(source, "shareholder_changes", combined, "announce_date", schema)
    no_new_accepted = merge_stats["conflicting_rows_held"] + merge_stats["existing_key_conflicts"] >= len(
        fresh
    )
    return {
        "table": "shareholder_changes",
        "status": "empty" if fresh.empty or no_new_accepted else "ok",
        "table_path": table_path,
        "rows_before": rows_before,
        "rows_after": len(combined),
        "added_rows": len(combined) - rows_before,
        "negative_rows": int((combined["change_shares"] < 0).sum()) if not combined.empty else 0,
        "positive_rows": int((combined["change_shares"] > 0).sum()) if not combined.empty else 0,
        "non_null_pct": _non_null_pct(combined, ("direction", "avg_price", "change_shares")),
        "replaced_files": replaced,
        **merge_stats,
    }


def backfill_pledge(
    source: Path,
    client: Any,
    *,
    targets: tuple[str, ...],
    start_year: int,
    end_year: int,
    observed: date,
    start_date: date | None = None,
) -> list[dict[str, Any]]:
    end_day = min(date(end_year, 12, 31), observed)
    parts: list[pd.DataFrame] = []
    first = start_date or date(start_year, 1, 1)
    for s_str, e_str in date_chunks(first, end_day, 60):
        raw = client.pages("pledge_detail", start_date=s_str, end_date=e_str, limit=1000)
        if not raw.empty:
            parts.append(raw)
    if parts:
        raw_all = _event_rows(parts, first, end_day)
        from scripts.fulla_optional import normalize_pledge

        norm = normalize_pledge(raw_all)
        norm["_source"] = "pledge_detail"
    else:
        norm = pd.DataFrame()

    results: list[dict[str, Any]] = []
    for name in targets:
        existing = read(source, name)
        rows_before = len(existing)
        schema = _table_schema(name)
        old = _legacy_events(existing, schema) if not existing.empty else pd.DataFrame(columns=list(schema))
        fresh = (
            _cast_to_schema(norm, schema).dropna(subset=["symbol", "announce_date", "pledgor"])
            if not norm.empty
            else pd.DataFrame(columns=list(schema))
        )
        # The v1 detail adapter incorrectly placed h_total_ratio (the
        # holder's stake) in a company-wide pledge field. Preserve its
        # bytes for audit, never let it win a new same-key comparison.
        if name == "equity_pledge" and "total_pledge_ratio" in old:
            tags = old.reindex(columns=["holding_ratio", "_source"])
            legacy = (
                old.total_pledge_ratio.notna() & tags.holding_ratio.isna() & tags._source.eq("pledge_detail")
            )
            if legacy.any():
                backup = "legacy_unverified_total_pledge_ratio"
                old.loc[legacy, backup] = old.loc[legacy, "total_pledge_ratio"]
                old.loc[legacy, "total_pledge_ratio"] = np.nan
        fresh = event_identity(name, fresh)
        combined, merge_stats = _merge_events(
            name,
            old,
            fresh,
            review_root=source.parent / "disclosure_review",
        )
        if len(combined) < rows_before:
            raise ValueError(f"{name} shrank: {len(combined)} < {rows_before}")
        replaced, table_path = _write_by_year(source, name, combined, "announce_date", schema)
        identity = list(DEFAULT_CONTRACTS.get(name).storage_key)
        check_cols = (
            ("pledge_ratio", "holding_ratio", "total_pledge_ratio", "is_release", "release_date")
            if name == "equity_pledge"
            else ("pledge_ratio", "total_shares_pledged", "is_release", "release_date")
        )
        results.append(
            {
                "table": name,
                "status": "empty" if fresh.empty else "ok",
                "table_path": table_path,
                "rows_before": rows_before,
                "rows_after": len(combined),
                "added_rows": len(combined) - rows_before,
                "non_null_pct": _non_null_pct(combined, check_cols),
                "source_rows": len(fresh),
                "observed_announcements": int(fresh.announce_date.nunique()),
                "source_missing_keys": int(fresh[identity].isna().any(axis=1).sum()),
                "source_duplicate_keys": int(fresh.duplicated(identity, keep=False).sum()),
                "replaced_files": replaced,
                **merge_stats,
            }
        )
    return results


def backfill_stock_suspend(source: Path, client: Any, start: date, stop: date) -> dict[str, Any]:
    """Re-fetch each session. The staging export is evidence, not an authoritative replacement."""
    name = "stock_suspend"
    schema = _table_schema(name)
    keys = list(DEFAULT_CONTRACTS.get(name).storage_key)
    if "suspend_type" not in keys:
        raise ValueError("Suspension and resumption must have separate identities")
    days = calendar(source, start, stop)
    if not days:
        raise ValueError("stock_suspend: no confirmed sessions")

    def normalize(raw):
        frame = raw.rename(columns={"ts_code": "symbol", "trade_date": "date", "suspend_reason": "reason"})
        if frame.columns.duplicated().any() or not set(keys).issubset(frame):
            raise ValueError("stock_suspend: missing or duplicated identity fields")
        frame = _cast_to_schema(frame, schema)
        if (
            frame[keys].isna().any().any()
            or not frame.suspend_type.isin(["S", "R"]).all()
            or not frame.symbol.str.fullmatch(r"\d{6}\.(SH|SZ|BJ)").all()
        ):
            raise ValueError("stock_suspend: invalid event identity")
        return frame.drop_duplicates()

    parts = []
    requests = ({"trade_date": day.replace("-", "")} for day in days)
    for day, raw in zip(days, ordered_pages(client, "suspend_d", requests, limit=1000), strict=True):
        if raw.empty:
            continue
        frame = normalize(raw)
        if not frame.date.eq(date.fromisoformat(day)).all():
            raise ValueError("stock_suspend: unexpected trade date")
        parts.append(frame)
    fresh = pd.concat(parts, ignore_index=True) if parts else pd.DataFrame(columns=list(schema))
    # Never invent a reason or infer a resume date from the next quote.
    fresh = fresh.reindex(columns=list(schema))
    stage = source.parent / "_staging/backfill_20261229/stock_suspend.parquet"
    staged_rows = staged_total = recovered = 0
    staged = fresh.iloc[:0]
    evidence = []
    if stage.is_file():
        staged = normalize(pd.read_parquet(stage))
        staged_total = len(staged)
        staged = staged.loc[staged.date.between(start, stop)]
        staged_rows = len(staged)
        if staged.duplicated(keys).any():
            raise ValueError("stock_suspend: duplicate staging keys")

        def unmatched():
            known = pd.MultiIndex.from_frame(fresh[keys])
            return staged.loc[~pd.MultiIndex.from_frame(staged[keys]).isin(known), keys]

        # Empty pages can be genuine. Retry only discrepancies, with a
        # different server-side selection than the original whole-market call.
        missing = unmatched()
        for by_symbol in (False, True):
            if missing.empty:
                break
            if len(missing) > 5000 or missing.date.nunique() > 100:
                break
            print(f"Checking {len(missing)} suspension keys over {missing.date.nunique()} days", flush=True)
            confirmed = []
            for (day, kind), group in missing.groupby(["date", "suspend_type"]):
                if day.isoformat() not in days:
                    raise ValueError("stock_suspend: staging keys outside trading calendar")
                codes = sorted(group.symbol.unique())
                selections = [codes[i : i + 40] for i in range(0, len(codes), 40)] if by_symbol else [None]
                for selected in selections:
                    params = {"ts_code": ",".join(selected)} if selected else {}
                    raw = client.pages(
                        "suspend_d", trade_date=day.strftime("%Y%m%d"), suspend_type=kind,
                        limit=500, **params,
                    )
                    if raw.empty:
                        continue
                    part = normalize(raw)
                    if not part.date.eq(day).all():
                        raise ValueError("stock_suspend: unexpected retry date")
                    # A provider may ignore filters. Only use exact matching
                    # source observations, never values from the staging file.
                    part = part.loc[part.suspend_type.eq(kind) & part.symbol.isin(selected or codes)]
                    if not part.empty:
                        confirmed.append(part)
            if confirmed:
                fresh = pd.concat([fresh, *confirmed], ignore_index=True).drop_duplicates()
            remaining = unmatched()
            recovered += len(missing) - len(remaining)
            missing = remaining
        if not missing.empty:
            from scripts.fulla_resume_evidence import corroborate

            official, evidence = corroborate(source, missing, fresh)
            if not official.empty:
                fresh = pd.concat([fresh, official], ignore_index=True)
                missing = unmatched()
        if not missing.empty:
            where = _quarantine_conflicts(source.parent / "disclosure_review" / name, missing)
            raise ValueError(
                f"stock_suspend: staging keys not verified by source: {len(missing)} "
                f"over {missing.date.nunique()} sessions ({missing.date.min()} to {missing.date.max()}); "
                f"private review {where}"
            )
        # Do not import additional claims that cannot be confirmed independently.
        joined = staged.merge(fresh, on=keys, how="left", suffixes=("", "_verified"))
        for field in ("reason", "resume_date"):
            if field in staged:
                conflicts = joined[field].notna() & joined[field].ne(joined[field + "_verified"]).fillna(True)
                if conflicts.any():
                    raise ValueError(f"stock_suspend: unverified staging {field}")
    from scripts.fulla_resume_evidence import superseded_flags

    # Reconcile the source inventory first, then separate announcements
    # superseded by documented extensions. Archive the evidence unchanged.
    fresh = fresh.reset_index(drop=True)
    held = superseded_flags(source, fresh)
    staged_held = 0
    if not held.empty:
        staged_held = len(staged[keys].merge(held[keys].drop_duplicates(), on=keys))
        _quarantine_conflicts(source.parent / "disclosure_review" / name / "extended_halt", held)
        fresh = fresh.drop(index=held.index)
    old = _legacy_events(read(source, name), schema)
    if not held.empty and not old.empty and not old[keys].merge(held[keys], on=keys).empty:
        raise ValueError("stock_suspend: published resumption conflicts with an extended halt")
    combined, stats = _merge_events(name, old, fresh, review_root=source.parent / "disclosure_review")
    if len(combined) < len(old):
        raise ValueError("stock_suspend: existing events lost")
    replaced, table_path = _write_by_year(source, name, combined, "date", schema)
    return {
        "table": name,
        "status": "conflict" if any(stats.values()) else ("empty" if fresh.empty else "ok"),
        "sessions": len(days),
        "staged_rows_verified": staged_rows,
        "staged_rows_recovered": recovered,
        "staged_rows_held": staged_held,
        "staged_rows_accepted": staged_rows - staged_held,
        "superseded_resumptions": len(held),
        "documented_resumptions": evidence,
        "staged_total": staged_total,
        "table_path": table_path,
        "rows_before": len(old),
        "rows_after": len(combined),
        "added_rows": len(combined) - len(old),
        "non_null_pct": _non_null_pct(combined, ("suspend_type", "reason", "resume_date")),
        "replaced_files": replaced,
        **stats,
    }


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
    probe_year = min(end_year, observed.year - 1)
    probe_year = max(start_year, probe_year)
    use_bulk = False
    try:
        probe = client.pages("fina_audit", period=f"{probe_year}1231", limit=5000)
        if not probe.empty and {"ts_code", "ann_date"} <= set(probe.columns):
            use_bulk = True
            parts.append(probe)
    except PermissionError:
        raise
    except Exception:
        print("::warning::fina_audit period probe failed; falling back to per-symbol", flush=True)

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
        history = [str(path) for path in files_for(source, "stock_daily")]
        if history:
            with duckdb.connect() as db:
                symbols = db.execute(
                    "SELECT DISTINCT symbol FROM read_parquet(?) WHERE date::date BETWEEN ? AND ?",
                    [history, date(start_year, 1, 1), min(date(end_year, 12, 31), observed)],
                ).df()
            stocks = pd.concat([stocks, symbols], ignore_index=True)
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
        pages = ordered_pages(
            client, "fina_audit", ({"ts_code": code} for code in codes),
            start_date=start_s, end_date=end_s, limit=500,
        )
        for code, chunk in zip(codes, pages, strict=True):
            if not chunk.empty:
                if not chunk.ts_code.eq(code).fillna(False).all():
                    raise ValueError("fina_audit: unexpected symbol")
                parts.append(chunk)

    if parts:
        raw_all = pd.concat(parts, ignore_index=True).copy()
        ann_dt = pd.to_datetime(raw_all["ann_date"].astype("string"), format="mixed", errors="coerce").dt.date
        rep_dt = pd.to_datetime(raw_all["end_date"].astype("string"), format="mixed", errors="coerce").dt.date
        valid = ann_dt.notna() & rep_dt.notna() & (ann_dt <= observed) & (ann_dt >= rep_dt)
        valid &= rep_dt.between(date(start_year, 1, 1), date(end_year, 12, 31))
        valid &= pd.to_datetime(rep_dt).dt.is_year_end
        raw_all = raw_all.loc[valid].drop_duplicates()
        if max_audit_symbols > 0:
            sample = sorted(raw_all.ts_code.dropna().unique())[:max_audit_symbols]
            raw_all = raw_all.loc[raw_all.ts_code.isin(sample)]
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
        old = _legacy_events(existing, schema)
        if "ann_date" in old.columns:
            alias = pd.to_datetime(old.pop("ann_date").astype("string"), format="mixed").dt.date
            disclosed = old.get("announce_date", alias)
            if (disclosed.notna() & alias.notna() & disclosed.ne(alias)).any():
                raise ValueError("audit_opinion: conflicting announcement dates")
            old["announce_date"] = disclosed.fillna(alias)
    else:
        old = pd.DataFrame(columns=list(schema))
    # Recover an omitted announcement only when all known business facts
    # identify exactly one provider filing. Never use the report date as a proxy.
    if not old.empty:
        if "announce_date" not in old:
            old["announce_date"] = pd.Series(None, index=old.index, dtype=object)
        for index, record in old.loc[old.announce_date.isna()].iterrows():
            matches = fresh
            for field in ("symbol", "report_date", "opinion_type", "auditor"):
                if pd.notna(record.get(field)):
                    if field not in matches:
                        matches = matches.iloc[:0]
                        break
                    matches = matches.loc[matches[field].eq(record[field])]
            if len(matches) == 1 and pd.notna(record.get("opinion_type")):
                old.loc[index, "announce_date"] = matches.iloc[0].announce_date
    combined, merge_stats = _merge_events(
        "audit_opinion",
        old,
        fresh,
        review_root=source.parent / "disclosure_review",
    )
    if len(combined) < rows_before:
        raise ValueError(f"audit_opinion shrank: {len(combined)} < {rows_before}")
    pct = _non_null_pct(combined, ("announce_date", "opinion_type"))
    if not combined.empty and pct["announce_date"] < 100.0:
        raise ValueError(f"audit_opinion announce_date has nulls: {pct['announce_date']}%")
    replaced, table_path = _write_by_year(source, "audit_opinion", combined, "report_date", schema)
    return {
        "table": "audit_opinion",
        "status": "sample" if max_audit_symbols else ("empty" if fresh.empty else "ok"),
        "mode": mode,
        "table_path": table_path,
        "rows_before": rows_before,
        "rows_after": len(combined),
        "added_rows": len(combined) - rows_before,
        "non_null_pct": pct,
        "replaced_files": replaced,
        **merge_stats,
    }


def _parse_tables(raw: str) -> list[str]:
    if raw.strip().lower() == "all":
        return list(DEFAULT_TABLES)
    chosen = list(dict.fromkeys(t.strip() for t in raw.split(",")))
    unknown = [t for t in chosen if t not in ALL_TABLES]
    if unknown:
        raise ValueError(f"Unsupported backfill tables: {unknown}; allowed={ALL_TABLES}")
    return chosen


def _annual_readback(ro, snapshot: str, name: str, expected: int) -> dict[str, int] | None:
    """Reconcile all rows one year at a time without materializing a multi-year panel.

    The build already compares complete multisets. Read all daily payloads through
    the portable store, then check the final observed date of each year through
    DataClient. A bounded query across sparse days would imply a trading-calendar
    coverage claim. Quarterly disclosures can be read in full via the client.
    """
    contract = DEFAULT_CONTRACTS.get(name)
    field = contract.partition_spec
    if field not in {"date", "report_date"} or field != contract.time_semantics.business_time_field:
        return None
    parts = ro.catalog.snapshot_partitions(snapshot, name)
    if not parts or any(not re.fullmatch(r"[0-9]{4}", p["partition_value"]) for p in parts):
        return None
    counts: dict[str, int] = {}
    for partition in parts:
        year = partition["partition_value"]
        if year in counts:
            raise ValueError(f"Duplicate annual partition {name} {year}")
        if field == "report_date":
            first, last = f"{year}-01-01", f"{year}-12-31"
            result = ro.query(DataQuery(name, start=first, end=last, all_revisions=True))
            if result.status != ResultStatus.COMPLETE or result.data.empty:
                raise ValueError(f"Annual disclosure readback failed for {name} {year}")
            counts[year] = len(result.data)
            del result
            continue
        block = ro.store.read_paths([partition["path"]])
        if block.missing or block.frame.empty or field not in block.frame:
            raise ValueError(f"Missing annual payload for {name} {year}")
        days = pd.to_datetime(block.frame[field], errors="raise")
        if days.isna().any() or not days.dt.year.eq(int(year)).all():
            raise ValueError(f"Invalid session partition for {name} {year}")
        day = days.max().date().isoformat()
        last_rows = int(days.dt.normalize().eq(pd.Timestamp(day)).sum())
        counts[year] = len(block.frame)
        del block, days
        result = ro.query(DataQuery(name, start=day, end=day, all_revisions=True))
        if result.status != ResultStatus.COMPLETE or len(result.data) != last_rows:
            raise ValueError(f"Annual session readback failed for {name} {day}")
        del result
    if sum(counts.values()) != expected:
        raise ValueError(f"Annual readback row mismatch for {name}")
    return counts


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
    require_sh_sz: bool = False,
    confirmed_only: bool = False,
    option_ranges: str = "",
    start_date: date | None = None,
    end_date: date | None = None,
) -> dict[str, Any]:
    source = root / "market_data"
    base_sid = Catalog(root, read_only=True).current_snapshot()
    if not base_sid:
        raise ValueError("Missing active baseline snapshot")

    from scripts.fulla_panels import option_windows

    check_scope(tables, confirmed_only)
    if set(tables).intersection(MAINTENANCE) and len(tables) != 1:
        raise ValueError("Maintenance requires a separate verified snapshot")
    if set(tables).intersection(OPTION_REBUILDS) and set(tables).difference(OPTION_REBUILDS):
        raise ValueError("Recompute options independently of quote ingestion")
    if option_ranges and tables != ["option_stats"]:
        raise ValueError("Only option_stats supports explicit option ranges")
    if require_sh_sz and tables != ["daily_basic"]:
        raise ValueError("SH/SZ scope requires daily_basic alone")
    if max_audit_symbols < 0:
        raise ValueError("Invalid audit sample size")
    if not tables or set(tables) - set(ALL_TABLES) or not 1 <= start_year <= end_year <= observed.year:
        raise ValueError("Invalid backfill selection or year range")
    start = start_date or date(start_year, 1, 1)
    stop = end_date or min(date(end_year, 12, 31), observed)
    if not date(start_year, 1, 1) <= start <= stop <= min(observed, date(end_year, 12, 31)):
        raise ValueError("Invalid backfill date range")
    windows = option_windows(option_ranges, start, stop)
    window_names = [f"{a}/{b}" for a, b in windows]
    results: list[dict[str, Any]] = []
    if "industry" in tables:
        results.append(backfill_industry(source, client, observed=observed))
    if "fina_indicator" in tables:
        results.append(
            backfill_fina_indicator(
                source, client, start_year=start_year, end_year=end_year, observed=stop
            )
        )
    for name in STATEMENTS:
        if name in tables:
            results.append(
                backfill_financial_balance(
                    source, client, start_year=start_year, end_year=end_year, observed=stop, name=name
                )
            )
    if "dragon_tiger_detail" in tables:
        from scripts.fulla_seats import backfill_seats

        results.append(backfill_seats(source, client, start, stop))
    if "shareholder_changes" in tables:
        results.append(
            backfill_shareholder_changes(
                source, client, start_year=start_year, end_year=end_year, observed=stop, start_date=start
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
                observed=stop,
                start_date=start,
            )
        )
    if "stock_suspend" in tables:
        results.append(backfill_stock_suspend(source, client, start, stop))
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

    primary = (
        backfill_primary(source, client, start, stop, tables) if set(tables).intersection(PRIMARY) else []
    )
    reference_days = None
    if set(tables).intersection({"daily_basic", "money_flow", "option_daily", "option_stats"}) and files_for(
        source, "trading_calendar"
    ):
        reference_days = sum(check_reference(source, a, b) for a, b in windows)
    if "money_flow" in tables:
        results.append(backfill_money_flow(source, client, start, stop))
    if tables[0] in MAINTENANCE:
        if tables == ["option_iv_restate"]:
            # Restate only against the exact sealed inputs, including the
            # original sparse surface. Refuse any untracked or missing shard.
            required = {
                "trading_calendar", "stock_daily", "option_list", "option_daily",
                "option_stats", "etf_option_iv_surface",
            }
            baseline = fulla_snapshot.read_manifest(root, base_sid)["metadata"]["fulla_files"]
            expected = {
                path: sha for path, sha in baseline.items()
                if path.split("/")[1].removesuffix(".parquet") in required
            }
            if any(not files_for(source, name) for name in required) or expected != {
                path.relative_to(source).as_posix(): fulla_snapshot.digest(path)
                for name in required for path in files_for(source, name)
            }:
                raise ValueError("Restatement requires sealed IV inputs")
        results.extend(run_maintenance(source, tables[0], start, stop, client=client))
        if not results:
            raise ValueError("Nothing to maintain")
    for name in (*DERIVED_STATEMENTS, *OPTION_REBUILDS):
        if name in tables:
            from scripts.fulla_views import rebuild_view

            results.append(rebuild_view(source, name, start, stop, observed))
    if tables == ["official_indices"]:
        # Official index-days are append-only, even in an administrative replay.
        primary.extend(results)
        results = []
    replaced_tables = [r["table"] for r in results]
    replaced_table_paths = sorted({r["table_path"] for r in results})
    replaced_files = sorted({p for r in results for p in r.get("replaced_files", [])})

    appended = primary
    appended.extend(backfill_supplements(source, client, start, stop, observed, tables))
    if set(tables).intersection(EXTERNAL_TABLES):
        from scripts.fulla_cross_market import backfill_external

        appended.extend(
            backfill_external(source, client, start, stop, observed, tables, confirmed_only=confirmed_only)
        )
    for name in sorted(SHAREHOLDER_DISCLOSURES.intersection(tables)):
        appended.append(
            backfill_shareholder(source, client, start, stop, name=name, confirmed_only=confirmed_only)
        )
    if set(tables).intersection({"option_list", "option_daily", "option_stats"}):
        options = backfill_options(source, client, start, stop, observed, tables, windows=windows)
        if option_ranges:
            daily = next(r for r in options if r["table"] == "option_daily")
            if daily["sessions"] != reference_days:
                raise ValueError("Unexpected option session count")
        appended.extend(options)
    if "daily_basic" in tables:
        panel = backfill_daily_basic(
            source,
            client,
            start_year=start_year,
            end_year=end_year,
            observed=observed,
            start_date=start,
            end_date=stop,
            require_sh_sz=require_sh_sz,
        )
        appended.append(panel)
    results.extend(appended)
    appended_table_paths = [r["table_path"] for r in appended if r["added_rows"]]

    new_sid = fulla_snapshot.build(root, source, minimum=minimum_tables, allow_replace=set(replaced_tables))
    if fulla_snapshot.build(root, source, minimum=minimum_tables) != new_sid:
        raise ValueError("Backfill snapshot build is not idempotent")
    verification = fulla_snapshot.verify(root, source, minimum=minimum_tables)

    # Readback smoke verification for each backfilled table.
    ro = open_client(root, snapshot=new_sid)
    for result in results:
        name = result["table"]
        if verification["by_table"].get(name, 0) != result["rows_after"]:
            raise ValueError(f"Row count mismatch for {name}")
        if result.get("physical_counts") and result.get("maintenance") in (
            "verified_filings", "verified_quotes"
        ):
            from scripts.fulla_verified_fields import verify_payload

            verify_payload(root, ro.catalog.snapshot_partitions(new_sid, name), result)
        if result["status"] == "ok" and (
            result.get("maintenance") or name in CONFIRMED_TABLES or name == "etf_share_flow"
        ):
            annual = _annual_readback(ro, new_sid, name, result["rows_after"])
            if annual is not None:
                result["annual_rows_read"] = annual
                continue
        if result.get("maintenance"):
            # Non-temporal tables and archives containing undated keys.
            part = DEFAULT_CONTRACTS.get(name).partition_spec
            query = DataQuery(name, all_revisions=True, columns=(part,) if part else ())
            if ro.query(query).status != ResultStatus.COMPLETE:
                raise ValueError(f"Maintenance readback failed for {name}")
            continue
        if name == "money_flow":
            for year in result.get("accepted_years", {}).values():
                q = ro.query(
                    DataQuery(
                        name, columns=("date", "net_mf_volume_shares"), start=year["first"], end=year["last"]
                    )
                )
                if (
                    q.status != ResultStatus.COMPLETE
                    or q.data.dropna(subset=["net_mf_volume_shares"]).date.nunique() != year["sessions"]
                ):
                    raise ValueError(f"Money flow readback failed for {year['first']} to {year['last']}")
            continue
        if result["status"] != "ok" or name == "daily_basic":
            continue
        if name in ("option_daily", "option_stats") and option_ranges:
            for first, last in windows:
                q = ro.query(DataQuery(name, columns=("date",), all_revisions=True, start=first, end=last))
                if (
                    q.status != ResultStatus.COMPLETE
                    or q.data.empty
                    or q.data.date.nunique() != check_reference(source, first, last)
                ):
                    raise ValueError(f"Readback failed for {name} {first} to {last}: {q.status}")
            continue
        bounds = {"start": start, "end": stop} if name in ("option_daily", "option_stats") else {}
        if name in (*PRIMARY, "option_daily"):
            bounds["start"] = bounds["end"] = result["last_session"]
        q = ro.query(DataQuery(name, columns=(), all_revisions=True, **bounds))
        if q.status != ResultStatus.COMPLETE:
            raise ValueError(f"Readback failed for {name}: {q.status}")

    if "daily_basic" in tables:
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
    if routine or tables == ["option_iv_restate"]:
        routine["snapshot"] = new_sid
        cov = dict(routine.get("coverage") or {})
        for tname, count in verification["by_table"].items():
            entry = dict(cov.get(tname) or {})
            entry["rows"] = count
            if tname == "daily_basic" and "daily_basic" in tables:
                entry["latest"] = panel["latest"]
                entry.setdefault("state", "cached")
            cov[tname] = entry
        if "money_flow" in tables:
            money = next(r for r in results if r["table"] == "money_flow")
            scopes = dict(routine.get("historical_scopes") or {})
            history = dict(scopes.get("money_flow") or {})
            for window in money.get("accepted_years", {}).values():
                history[f"{window['first']}/{window['last']}"] = {**window, "snapshot": new_sid}
            scopes["money_flow"] = history
            routine["historical_scopes"] = scopes
        if tables == ["bse_aliases"]:
            scopes = dict(routine.get("historical_scopes") or {})
            alias_checks = dict(scopes.get("bse_aliases") or {})
            alias_checks[f"{start}/{stop}"] = {
                "snapshot": new_sid,
                "mapping_sha256": results[0]["mapping_sha256"],
                "mapping_valid": results[0]["mapping_valid"],
                "tables": {
                    row["table"]: {k: row[k] for k in (
                        "complete", "alias_filled", "pre_listing", "post_listing", "unmapped",
                        "unresolved_market", "listing_disputed", "free_float_unresolved",
                        "existing_alias_keys", "both_daily_codes", "queried_alias_keys",
                    ) if k in row}
                    for row in results
                },
            }
            scopes["bse_aliases"] = alias_checks
            routine["historical_scopes"] = scopes
        if tables in (["option_iv_evidence"], ["option_iv_restate"]):
            scopes = dict(routine.get("historical_scopes") or {})
            history = dict(scopes.get("option_iv_evidence") or {})
            for day, sha in results[0]["evidence_sha256"].items():
                history[day] = {"sha256": sha, "snapshot": new_sid}
            scopes["option_iv_evidence"] = history
            if tables == ["option_iv_restate"] and results[0]["restated_by_day"]:
                versions = dict(scopes.get("option_iv_restate") or {})
                for day, evidence in results[0]["restated_by_day"].items():
                    versions[day] = {**evidence, "snapshot": new_sid, "base_snapshot": base_sid}
                scopes["option_iv_restate"] = versions
            routine["historical_scopes"] = scopes
        if option_ranges:
            scopes = dict(routine.get("historical_scopes") or {})
            for dataset in ("option_daily", "option_stats"):
                periods = dict(scopes.get(dataset) or {})
                for label in window_names:
                    periods[label] = {"snapshot": new_sid}
                scopes[dataset] = periods
            routine["historical_scopes"] = scopes
        if require_sh_sz:
            scopes = dict(routine.get("historical_scopes") or {})
            history = dict(scopes.get("daily_basic") or {})
            history[f"{start}/{stop}"] = {
                "scope": panel["scope"],
                "unverified_bj_by_day": panel["unverified_bj_by_day"],
                "snapshot": new_sid,
            }
            scopes["daily_basic"] = history
            routine["historical_scopes"] = scopes
        for item in results:
            if item.get("scope") != "listed_sh_sz_share_observations":
                continue
            scopes = dict(routine.get("historical_scopes") or {})
            history = dict(scopes.get("etf_share_flow") or {})
            history[f"{start}/{stop}"] = {
                "snapshot": new_sid,
                **{key: item[key] for key in (
                    "scope", "complete", "observed_sessions", "excluded_off_exchange",
                    "missing_days", "share_identifier_exceptions", "share_identifier_reviews",
                )},
            }
            scopes["etf_share_flow"] = history
            routine["historical_scopes"] = scopes
        if confirmed_only:
            scopes = dict(routine.get("historical_scopes") or {})
            for item in results:
                periods = dict(scopes.get(item["table"]) or {})
                periods[f"{start}/{stop}"] = {
                    "scope": item.get("scope", "confirmed_only"),
                    "complete": item.get("complete", item["status"] == "ok"),
                    "snapshot": new_sid,
                    **{field: item[field] for field in CONFIRMED_COUNTS if field in item},
                }
                scopes[item["table"]] = periods
            routine["historical_scopes"] = scopes
        if tables == ["official_indices"]:
            from scripts.fulla_official_indices import record

            record(routine, results, new_sid)
            for item in results:
                if item["added_rows"]:
                    cov[item["table"]]["latest"] = str(
                        max_day(source, item["table"], "date")
                    )
        routine["coverage"] = cov
        updated_manifest["routine"] = routine
        write_text_atomic(
            manifest_path,
            json.dumps(updated_manifest, indent=2, ensure_ascii=False, allow_nan=False) + "\n",
            encoding="utf-8",
        )

    return {
        "base_snapshot": base_sid,
        "reference_sessions": reference_days,
        "confirmed_only": confirmed_only,
        "requested_ranges": window_names,
        "publishable": max_audit_symbols == 0
        and all(
            not r.get("missing_periods")
            and (
                r["status"] == "ok"
                or (tables == ["money_flow"] and r["status"] == "partial" and bool(r.get("accepted_years")))
            )
            for r in results
        )
        and (
            reference_days is not None
            or not set(tables).intersection({"daily_basic", "money_flow", "option_daily", "option_stats"})
        ),
        "start_date": start.isoformat(),
        "end_date": stop.isoformat(),
        "checkpoint_hits": getattr(client, "hits", 0),
        "requests": getattr(client, "requests", 0),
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
        f"- **Requested windows**: {report.get('requested_ranges', [])}",
        f"- **Range**: `{report['start_year']}`-`{report['end_year']}` (observed `{report['observed']}`)",
        "",
        f"- Publishable: {report['publishable']}, checkpoint hits: {report['checkpoint_hits']}",
        "",
        "| Table | Before | After | Delta | Status | Non-null % |",
        "|---|---:|---:|---:|---|---|",
    ]
    for r in report["results"]:
        pct = ", ".join(f"{k}={v}%" for k, v in r.get("non_null_pct", {}).items())
        notes = []
        if r.get("skipped_years"):
            notes.append(f"NOT published: {r['skipped_years']}")
        if r.get("revisions_resolved"):
            notes.append(f"resolved={r['revisions_resolved']}")
        if r.get("conflicting_rows_held"):
            notes.append(f"held={r['conflicting_rows_held']}")
        if r.get("existing_key_conflicts"):
            notes.append(f"existing_conflicts={r['existing_key_conflicts']}")
        if r.get("complete") is False:
            notes.append("incomplete")
        for count in ("nav_unpriced_held", "holder_held_rows", "pending_sessions", "unresolved"):
            if r.get(count):
                notes.append(f"{count}={r[count]}")
        status = r["status"] if not notes else f"{r['status']} ({', '.join(notes)})"
        lines.append(
            f"| `{r['table']}` | {r['rows_before']} | {r['rows_after']} | "
            f"+{r['added_rows']} | {status} | {pct} |"
        )
    return "\n".join(lines) + "\n"


def run_series(root, client, selection, observed, *, minimum_tables=40):
    """Run bounded explicit windows on one disposable download. Publish only the final pointer."""
    from scripts.fulla_release import sid

    scopes = []
    seen: set[str] = set()
    for group in selection.split(";"):
        tables, dates = group.strip().split("@")
        if tables.strip().lower() == "all":
            raise ValueError("List explicit tables in a series")
        selected = _parse_tables(tables)
        if seen.intersection(selected):
            raise ValueError("Select each operation only once")
        seen.update(selected)
        start, end = map(date.fromisoformat, dates.split("/"))
        if not date(2015, 1, 1) <= start <= end <= observed:
            raise ValueError("Invalid series dates")
        if set(selected).intersection(MAINTENANCE) and len(selected) != 1:
            raise ValueError("Separate maintenance from ingestion")
        if set(selected).intersection(OPTION_REBUILDS) and set(selected).difference(OPTION_REBUILDS):
            raise ValueError("Separate option recomputation from quote ingestion")
        if "daily_basic" in selected:
            raise ValueError("Select daily_basic separately with explicit coverage requirements")
        scopes.append((selected, start, end))
    if not 2 <= len(scopes) <= 8:
        raise ValueError("Select two to eight explicit windows")
    pointer = root / "snapshots/CURRENT"
    base = previous = sid(pointer.read_bytes())
    stages = []
    for names, start, end in scopes:
        result = run_backfill(
            root,
            client,
            tables=names,
            start_year=start.year,
            end_year=end.year,
            observed=observed,
            start_date=start,
            end_date=end,
            minimum_tables=minimum_tables,
        )
        if result["base_snapshot"] != previous or result["new_snapshot"] != sid(pointer.read_bytes()):
            raise ValueError("Broken candidate chain")
        stages.append(result)
        previous = result["new_snapshot"]
        print(_render_markdown(result), flush=True)
        if result["publishable"] is not True:
            break
    report = dict(stages[-1])
    report.update(
        base_snapshot=base,
        start_year=min(a.year for _, a, _ in scopes),
        end_year=max(b.year for _, _, b in scopes),
        start_date=str(min(a for _, a, _ in scopes)),
        end_date=str(max(b for _, _, b in scopes)),
        publishable=len(stages) == len(scopes) and all(s["publishable"] is True for s in stages),
        reference_sessions=None,
        requested_ranges=selection.split(";"),
        stages=[
            {
                "tables": names,
                "start": str(a),
                "end": str(b),
                "snapshot": stage["new_snapshot"],
                "publishable": stage["publishable"],
                "reference_sessions": stage["reference_sessions"],
            }
            for (names, a, b), stage in zip(scopes, stages, strict=False)
        ],
        results=[row for stage in stages for row in stage["results"]],
    )
    for field in ("replaced_tables", "replaced_files", "appended_table_paths", "replaced_table_paths"):
        report[field] = sorted({value for stage in stages for value in stage[field]})
    return report


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Backfill historical FullA v2 tables")
    parser.add_argument("root", type=Path)
    parser.add_argument("--tables", default="all")
    parser.add_argument("--require-sh-sz", action="store_true")
    parser.add_argument("--confirmed-only", action="store_true")
    parser.add_argument("--option-ranges", default=os.getenv("OPTION_RANGES") or "")
    parser.add_argument("--start-year", type=int, default=2015)
    parser.add_argument("--end-year", default="")
    parser.add_argument(
        "--start-date", type=date.fromisoformat, default=os.getenv("FULLA_START_DATE") or None
    )
    parser.add_argument("--end-date", type=date.fromisoformat, default=os.getenv("FULLA_END_DATE") or None)
    parser.add_argument("--max-audit-symbols", type=int, default=0)
    parser.add_argument("--report", type=Path, required=True)
    args = parser.parse_args(argv)

    observed = datetime.now(SH_TZ).date()
    end_year = int(args.end_year) if str(args.end_year).strip() else observed.year
    cache = os.getenv("FULLA_CHECKPOINT_DIR")
    client = TushareBackfillClient(checkpoint_dir=Path(cache) if cache else None, observed=observed)
    if "@" in args.tables:
        if (
            args.require_sh_sz
            or args.confirmed_only
            or args.option_ranges
            or args.max_audit_symbols
            or args.start_date
            or args.end_date
            or args.start_year != 2015
            or args.end_year
            or cache
        ):
            parser.error("A series must supply windows only through tables")
        report = run_series(args.root, client, args.tables, observed)
    else:
        report = run_backfill(
            args.root,
            client,
            tables=_parse_tables(args.tables),
            start_year=args.start_year,
            end_year=end_year,
            observed=observed,
            max_audit_symbols=args.max_audit_symbols,
            require_sh_sz=args.require_sh_sz,
            confirmed_only=args.confirmed_only,
            option_ranges=args.option_ranges,
            start_date=args.start_date,
            end_date=args.end_date,
        )
    args.report.parent.mkdir(parents=True, exist_ok=True)
    write_text_atomic(
        args.report,
        json.dumps(report, indent=2, ensure_ascii=False, allow_nan=False) + "\n",
        encoding="utf-8",
    )
    print(_render_markdown(report), flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
