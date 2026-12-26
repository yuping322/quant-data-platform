"""Single Source of Truth for data lake layout discovery, natural sorting, and safe date extraction.

Eliminates duplicated directory-scanning and date-parsing logic across audit, freshness,
scan, scoring_rules, inventory, coverage, recent_range, symbols, spot_check, and verify modules.
"""

from __future__ import annotations

import re
from datetime import date, datetime
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

LAKE_LAYERS: tuple[str, ...] = ("daily", "quarterly", "event", "macro", "meta")
DEFAULT_DATE_COLS: tuple[str, ...] = (
    "date",
    "trade_date",
    "report_date",
    "announce_date",
    "release_date",
    "ex_date",
    "effective_date",
    "fetch_date",
    "list_date",
)
_NUM_RE = re.compile(r"(\d+)")
_CONFLICT_COPY_RE = re.compile(r"(\s\(\d+\)|conflicted copy)", re.IGNORECASE)


def get_market_data_dir(root: Path | None = None) -> Path:
    """Resolve the active MARKET_DATA_DIR dynamically (never frozen at import time)."""
    if root is not None:
        return Path(root)
    import qdata.core.config as qcfg

    return Path(qcfg.MARKET_DATA_DIR)


def is_internal_or_backup(path: Path) -> bool:
    """Return True for rollback/lock/temp/hidden/cloud-conflict entries (e.g. _rollback*, _locks, ' (1).parquet')."""
    name = path.name
    if name.startswith("_") or name.startswith(".") or ".tmp." in name or name.endswith(".tmp"):
        return True
    if name.endswith(".parquet") and _CONFLICT_COPY_RE.search(path.stem):
        return True
    return False


def _natural_tokens(text: str) -> tuple[Any, ...]:
    parts = _NUM_RE.split(text)
    return tuple((0, int(p)) if p.isdigit() else (1, p.lower()) for p in parts)


def natural_sort_key(path: Path) -> tuple[Any, ...]:
    """Natural sort key covering both parent partition dir and filename.

    Ensures both ``2026_2.parquet < 2026_12.parquet`` AND
    ``date=2026-01-02/data.parquet < date=2026-12-18/data.parquet``.
    """
    return (_natural_tokens(path.parent.name), _natural_tokens(path.name))


def coerce_to_date(val: Any) -> date | None:
    """Safely coerce datetime/Timestamp/date/ISO-string/YYYYMMDD to datetime.date.

    Checks ``datetime`` BEFORE ``date`` because ``datetime`` is a subclass of ``date``
    in Python; otherwise ``date - Timestamp`` raises TypeError.
    """
    if val is None:
        return None
    if val != val:
        return None
    if isinstance(val, datetime):
        return val.date()
    if isinstance(val, date):
        return val
    if hasattr(val, "to_pydatetime"):
        try:
            dt = val.to_pydatetime()
            return dt.date() if isinstance(dt, datetime) else dt
        except Exception:
            return None
    s = str(val).strip()
    if not s or s.lower() in ("nat", "nan", "none"):
        return None
    if len(s) == 8 and s.isdigit():
        try:
            return date(int(s[:4]), int(s[4:6]), int(s[6:8]))
        except ValueError:
            return None
    try:
        return date.fromisoformat(s[:10])
    except ValueError:
        return None


def discover_lake_tables(
    root: Path | None = None,
    layers: tuple[str, ...] = LAKE_LAYERS,
) -> list[tuple[str, str, Path]]:
    """Discover all (layer, table_name, path) across all lake layers."""
    base = get_market_data_dir(root)
    found: list[tuple[str, str, Path]] = []
    for layer in layers:
        layer_dir = base / layer
        if not layer_dir.exists() or not layer_dir.is_dir():
            continue
        for entry in sorted(layer_dir.iterdir(), key=natural_sort_key):
            if is_internal_or_backup(entry):
                continue
            if entry.is_dir():
                found.append((layer, entry.name, entry))
            elif entry.is_file() and entry.suffix == ".parquet":
                found.append((layer, entry.stem, entry))
    return found


def list_table_parquet_files(table_path: Path) -> list[Path]:
    """Return naturally sorted Parquet files for a table directory or single Parquet file."""
    if not table_path.exists():
        return []
    if table_path.is_file():
        return (
            [table_path]
            if table_path.suffix == ".parquet" and not is_internal_or_backup(table_path)
            else []
        )

    top_level = sorted(
        (p for p in table_path.glob("*.parquet") if not is_internal_or_backup(p)),
        key=natural_sort_key,
    )
    nested = sorted(
        (
            p
            for p in table_path.glob("*/*.parquet")
            if not is_internal_or_backup(p) and not is_internal_or_backup(p.parent)
        ),
        key=natural_sort_key,
    )
    if top_level or nested:
        return top_level + nested

    return sorted(
        (
            p
            for p in table_path.rglob("*.parquet")
            if not any(
                is_internal_or_backup(Path(part))
                for part in p.relative_to(table_path).parts
            )
        ),
        key=natural_sort_key,
    )


def _extract_min_max_dates_from_file(
    ppath: Path,
    date_cols: tuple[str, ...] = DEFAULT_DATE_COLS,
) -> tuple[date | None, date | None]:
    try:
        pf = pq.ParquetFile(ppath)
    except Exception:
        return None, None
    names = set(pf.schema_arrow.names)
    for col in date_cols:
        if col not in names:
            continue
        try:
            # Read only the footer when all row groups have typed date bounds.
            dtype = pf.schema_arrow.field(col).type
            if pa.types.is_date(dtype) or pa.types.is_timestamp(dtype):
                idx = pf.schema.names.index(col)
                stats = [pf.metadata.row_group(i).column(idx).statistics for i in range(pf.num_row_groups)]
                if stats and all(stat is not None and stat.has_min_max for stat in stats):
                    lo = coerce_to_date(min(stat.min for stat in stats))
                    hi = coerce_to_date(max(stat.max for stat in stats))
                    if lo is not None and hi is not None:
                        return lo, hi
        except Exception:
            pass  # Fall back to column values for missing or unsupported statistics.
        try:
            values = pf.read(columns=[col]).column(0).to_pylist()
        except Exception:
            continue
        parsed = [d for v in values if (d := coerce_to_date(v)) is not None]
        if parsed:
            return min(parsed), max(parsed)
    return None, None


def extract_latest_date_from_file(
    ppath: Path,
    date_cols: tuple[str, ...] = DEFAULT_DATE_COLS,
) -> date | None:
    """Extract the maximum valid date from a single Parquet file without crashing on corrupt data."""
    _, latest = _extract_min_max_dates_from_file(ppath, date_cols=date_cols)
    return latest


def extract_date_range(
    table_path: Path,
    *,
    partition_key: str = "date",
    date_cols: tuple[str, ...] = DEFAULT_DATE_COLS,
) -> tuple[date | None, date | None, int]:
    """Extract (first_date, latest_date, n_partitions) for directory-sharded or single-file tables."""
    if not table_path.exists():
        return None, None, 0

    cols = (partition_key,) + tuple(c for c in date_cols if c != partition_key)
    if table_path.is_file():
        if table_path.suffix != ".parquet" or is_internal_or_backup(table_path):
            return None, None, 0
        lo, hi = _extract_min_max_dates_from_file(table_path, date_cols=cols)
        return lo, hi, 1

    hive_dates: list[date] = []
    prefix = f"{partition_key}="
    for dd in table_path.iterdir():
        if dd.is_dir() and not is_internal_or_backup(dd) and dd.name.startswith(prefix):
            raw = dd.name[len(prefix) :].strip().replace(" 00:00:00", "")
            parsed = coerce_to_date(raw)
            if parsed is not None:
                hive_dates.append(parsed)
    if hive_dates:
        return min(hive_dates), max(hive_dates), len(hive_dates)

    files = list_table_parquet_files(table_path)
    if not files:
        return None, None, 0
    first_d: date | None = None
    last_d: date | None = None
    # A quarterly file sorts after same-year daily additions. Filenames are
    # insufficient for determining coverage when several shard layouts coexist.
    for p in files:
        lo, hi = _extract_min_max_dates_from_file(p, date_cols=cols)
        if lo is not None and (first_d is None or lo < first_d):
            first_d = lo
        if hi is not None and (last_d is None or hi > last_d):
            last_d = hi
    return first_d, last_d, len(files)


def extract_latest_date(
    table_path: Path,
    *,
    partition_key: str = "date",
    date_cols: tuple[str, ...] = DEFAULT_DATE_COLS,
) -> tuple[date | None, int]:
    """Extract (latest_date, n_partitions) for directory-sharded or single-file tables."""
    _, latest, count = extract_date_range(
        table_path, partition_key=partition_key, date_cols=date_cols
    )
    return latest, count


__all__ = [
    "DEFAULT_DATE_COLS",
    "LAKE_LAYERS",
    "coerce_to_date",
    "discover_lake_tables",
    "extract_date_range",
    "extract_latest_date",
    "extract_latest_date_from_file",
    "get_market_data_dir",
    "is_internal_or_backup",
    "list_table_parquet_files",
    "natural_sort_key",
]
