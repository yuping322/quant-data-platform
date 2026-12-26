"""Partition manager and atomic parquet writer."""

from __future__ import annotations

import logging
import os
import re
import uuid
import warnings
from pathlib import Path
from typing import Literal

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from .normalize import normalize_for_storage
from .validator import SchemaValidationError, SchemaValidator

logger = logging.getLogger(__name__)


# ═══════════════════════════════════════════════════════════════
# Standalone atomic parquet writer — canonical write function
# ═══════════════════════════════════════════════════════════════


def _schema_to_arrow_type(
    type_str: str | None, col_name: str | None = None
) -> pa.DataType:
    """Map canonical qdata schema type string (or *_date heuristic) to a concrete non-null PyArrow type."""
    if not type_str:
        if col_name and (col_name == "date" or col_name.endswith("_date")):
            return pa.date32()
        return pa.string()
    t = str(type_str).lower()
    if t == "date":
        return pa.date32()
    if t == "datetime":
        return pa.timestamp("ns")
    if t in ("float", "float64", "double"):
        return pa.float64()
    if t == "float32":
        return pa.float32()
    if t in ("int", "int64", "bigint"):
        return pa.int64()
    if t == "int32":
        return pa.int32()
    if t in ("bool", "boolean"):
        return pa.bool_()
    return pa.string()


def write_atomic_parquet(
    data: pd.DataFrame,
    target_path: str | Path,
    schema: dict[str, str] | None = None,
    compression: str = "zstd",
    row_group_size: int = 100_000,
) -> Path:
    """Write a DataFrame to Parquet with atomic replace + type normalization.

    This is the canonical low-level write function for all Parquet outputs.
    It ensures:

    1. Atomic write via .tmp → os.replace (crash-safe, no partial writes)
    2. large_string → string normalization (cross-partition schema consistency)
    3. Schema-aware timestamp → date32 conversion (for "date" typed columns)
    4. Clean up .tmp on failure

    All code paths that write Parquet files to data_cache/ should go through
    this function (directly or via AtomicWriter).  Bypassing it risks the
    historic schema drift bugs.

    Args:
        data: DataFrame to write.
        target_path: Destination file path (directory will NOT be created).
        schema: Optional {column_name: type_string} for type-aware conversions.
        compression: Parquet compression codec.
        row_group_size: Target row group size.

    Returns:
        The target_path after successful write.
    """
    target_path = Path(target_path)
    # 进程/请求唯一后缀：两个进程同时写同一个 target 时，各自的 .tmp 不能是
    # 同一个文件——固定名 "<target>.tmp" 会被并发写入互相踩踏（内容交错），
    # 之后各自 os.replace 把半成品搬成正式文件。
    tmp_path = target_path.with_suffix(
        f"{target_path.suffix}.{os.getpid()}.{uuid.uuid4().hex[:8]}.tmp"
    )
    try:
        # Sanitize mixed-type object columns (e.g. datetime.date + str after coarse-bucket concat)
        # before pa.Table.from_pandas() so Arrow conversion never crashes on mixed object columns.
        sanitized = None
        for col_name in data.columns:
            ser = data[col_name]
            if ser.dtype == object:
                non_null = ser.dropna()
                if not non_null.empty:
                    types = {type(v) for v in non_null}
                    if len(types) > 1:
                        if sanitized is None:
                            sanitized = data.copy()
                        expected = schema.get(col_name) if schema else None
                        is_date_like = (
                            expected in ("date", "datetime")
                            or col_name == "date"
                            or col_name.endswith("_date")
                        )
                        if is_date_like:
                            parsed = pd.to_datetime(ser, errors="coerce")
                            if parsed.notna().sum() >= non_null.shape[0]:
                                sanitized[col_name] = parsed
                                continue
                        sanitized[col_name] = ser.map(
                            lambda v: v.strftime("%Y-%m-%d")
                            if hasattr(v, "strftime")
                            else (None if pd.isna(v) else str(v))
                        )
        table = pa.Table.from_pandas(
            sanitized if sanitized is not None else data, preserve_index=False
        )

        # Normalize large_string → string for cross-partition schema consistency
        # Also normalize null → string for columns required as string by schema
        # (all-null columns get inferred as null type by pyarrow, causing partition drift)
        for col_idx in range(table.num_columns):
            col_type = table.field(col_idx).type
            col_name = table.field(col_idx).name
            target_type = None

            # null → concrete Arrow type (eliminates Arrow null columns across ALL schemas/tables)
            if pa.types.is_null(col_type):
                target_type = _schema_to_arrow_type(
                    schema.get(col_name) if schema else None, col_name=col_name
                )

            # large_string → string (cross-partition schema consistency)
            if pa.types.is_large_string(col_type):
                target_type = pa.string()

            # dictionary<string> → string (or date32 for date columns)
            # DuckDB / pyarrow may produce dictionary<string> for string/date columns
            if pa.types.is_dictionary(col_type):
                value_type = col_type.value_type
                if pa.types.is_string(value_type) or pa.types.is_large_string(
                    value_type
                ):
                    if schema and schema.get(col_name) in ("date",):
                        target_type = pa.date32()
                    else:
                        target_type = pa.string()

            if target_type is not None:
                logger.debug(
                    "Normalizing column '%s' from %s to %s",
                    col_name,
                    col_type,
                    target_type,
                )
                table = table.set_column(
                    col_idx,
                    pa.field(col_name, target_type),
                    table.column(col_idx).cast(target_type),
                )

        # Schema-aware: coerce timestamp[*]/string/int "date" columns to canonical date32
        if schema:
            for col_idx in range(table.num_columns):
                col_name = table.field(col_idx).name
                expected_type = schema.get(col_name)
                if expected_type in ("date",):
                    col_type = table.field(col_idx).type
                    if pa.types.is_timestamp(col_type):
                        logger.debug(
                            "Converting date column '%s' from %s to date32",
                            col_name,
                            col_type,
                        )
                        table = table.set_column(
                            col_idx,
                            pa.field(col_name, pa.date32()),
                            table.column(col_idx).cast(pa.date32()),
                        )
                    elif (
                        pa.types.is_string(col_type)
                        or pa.types.is_large_string(col_type)
                        or pa.types.is_integer(col_type)
                    ):
                        raw_series = table.column(col_idx).to_pandas()
                        parsed = pd.to_datetime(raw_series, errors="coerce")
                        if parsed.notna().any() or raw_series.isna().all():
                            logger.debug(
                                "Coercing date column '%s' from %s to date32",
                                col_name,
                                col_type,
                            )
                            date_arr = pa.array(parsed.dt.date, type=pa.date32())
                            table = table.set_column(
                                col_idx,
                                pa.field(col_name, pa.date32()),
                                date_arr,
                            )

        pq.write_table(
            table,
            str(tmp_path),
            compression=compression,
            row_group_size=row_group_size,
        )
        os.replace(str(tmp_path), str(target_path))
    except OSError as e:
        if tmp_path.exists():
            tmp_path.unlink(missing_ok=True)
        raise OSError(f"Failed to write parquet file '{target_path}': {e}") from e
    except Exception:
        if tmp_path.exists():
            tmp_path.unlink(missing_ok=True)
        raise
    return target_path



_CONFLICT_COPY_RE = re.compile(r"(\s\(\d+\)|conflicted copy)", re.IGNORECASE)


def is_valid_parquet_file(path: Path) -> bool:
    """Return True if path is a genuine Parquet file (not temp or cloud-sync conflict copy)."""
    if not path.is_file():
        return False
    name = path.name
    if not name.endswith(".parquet") or name.endswith(".tmp"):
        return False
    if _CONFLICT_COPY_RE.search(path.stem):
        return False
    return True


class PartitionManager:
    """Manages Parquet partition paths for both coarse (yearly/table) and legacy daily Hive layouts."""

    @staticmethod
    def default_layout() -> Literal["coarse", "daily"]:
        raw = (
            os.environ.get("ANALYSIS_V2_STORAGE_LAYOUT")
            or os.environ.get("ANALYSIS_STORAGE_LAYOUT")
            or "coarse"
        ).strip().lower()
        return "daily" if raw == "daily" else "coarse"

    def __init__(self, base_dir: str | Path, layout: str | None = None):
        self.base_dir = Path(base_dir)
        resolved = (layout or self.default_layout()).strip().lower()
        self.layout: Literal["coarse", "daily"] = (
            "daily" if resolved == "daily" else "coarse"
        )

    @staticmethod
    def _normalize_partition_value(
        partition_by: str | None, value: str | None
    ) -> str | None:
        if value is None or partition_by is None:
            return value
        if partition_by in (
            "date",
            "report_date",
            "announce_date",
            "release_date",
            "survey_date",
            "fetch_date",
            "effective_date",
            "ex_date",
            "include_date",
        ):
            value = value.split(" ")[0]
            if len(value) == 8 and value.isdigit():
                value = f"{value[:4]}-{value[4:6]}-{value[6:8]}"
        return value

    def raw_partition_path(
        self,
        table: str,
        storage_layer: str,
        partition_by: str | None,
        partition_value: str | None = None,
    ) -> Path:

        norm_value = self._normalize_partition_value(partition_by, partition_value)
        if partition_by and norm_value:
            return (
                self.base_dir / storage_layer / table / f"{partition_by}={norm_value}"
            )
        return self.base_dir / storage_layer / table

    def aggregated_path(
        self,
        table: str,
        storage_layer: str,
        partition_by: str | None,
        partition_value: str | None = None,
    ) -> Path:

        if partition_by and partition_value:
            return (
                self.base_dir
                / "aggregated"
                / storage_layer
                / table
                / f"{partition_by}={partition_value}.parquet"
            )
        return self.base_dir / "aggregated" / "meta" / f"{table}.parquet"

    def generate_filename(self, partition_value: str | None = None) -> str:
        return "data.parquet"

    YEARLY_BUCKET_TABLES: frozenset[str] = frozenset(
        {
            "stock_daily",
            "stock_valuation",
            "daily_basic",
            "money_flow",
            "stock_money_flow",
            "stock_minute",
            "index_daily",
            "index_daily_basic",
            "index_valuation",
            "index_weight",
            "industry_daily",
            "concept_daily",
            "etf_hist",
            "fund_nav",
            "adj_factor",
            "stock_limit",
            "margin_trading",
            "stock_chip",
        }
    )

    def coarse_bucket_filename(
        self,
        storage_layer: str,
        partition_by: str | None,
        partition_value: str | None = None,
        table: str | None = None,
    ) -> str:
        """Return the coarse Parquet filename (e.g. '2026.parquet' or 'data.parquet').

        - High-volume cross-sectional panel tables (YEARLY_BUCKET_TABLES) → yearly '<YYYY>.parquet'
        - Small/long-history macro, quarterly, event, meta, snapshot tables → single 'data.parquet'
        """
        if partition_by is None or partition_value is None:
            return "data.parquet"
        if storage_layer in ("meta", "snapshot", "quarterly"):
            return "data.parquet"
        if table is not None and table not in self.YEARLY_BUCKET_TABLES:
            return "data.parquet"
        norm_val = self._normalize_partition_value(partition_by, str(partition_value))
        if norm_val and len(norm_val) >= 4 and norm_val[:4].isdigit():
            return f"{norm_val[:4]}.parquet"
        return "data.parquet"

    def coarse_bucket_path(
        self,
        table: str,
        storage_layer: str,
        partition_by: str | None,
        partition_value: str | None = None,
    ) -> Path:
        fname = self.coarse_bucket_filename(
            storage_layer, partition_by, partition_value, table=table
        )
        return self.base_dir / storage_layer / table / fname

    LAKE_FALLBACK_LAYERS: tuple[str, ...] = ("macro", "event", "meta", "quarterly", "daily")
    _YEAR_RANGE_RE = re.compile(r"^(\d{4})_(\d{4})$")
    _DAY_SHARD_RE = re.compile(r"^(\d{4})_(\d{2})_(\d{2})(?:_.*)?$")

    def resolve_table_location(
        self, table: str, storage_layer: str
    ) -> tuple[str, Path | None, bool]:
        """Resolve actual on-disk table location across storage_layer and fallback layers.

        Returns ``(resolved_layer, path, is_flat_file)``. Checks directory ``layer/table``
        (with parquet files or subdirs) and flat file ``layer/table.parquet`` in order.
        """
        candidate_layers = [storage_layer] + [
            layer for layer in self.LAKE_FALLBACK_LAYERS if layer != storage_layer
        ]
        for layer in candidate_layers:
            table_dir = self.base_dir / layer / table
            if table_dir.is_dir():
                if any(is_valid_parquet_file(f) for f in table_dir.glob("*.parquet")):
                    return layer, table_dir, False
                if any(d.is_dir() and "=" in d.name for d in table_dir.iterdir()):
                    return layer, table_dir, False
            flat_file = self.base_dir / layer / f"{table}.parquet"
            if flat_file.is_file() and is_valid_parquet_file(flat_file):
                return layer, flat_file, True
        return storage_layer, None, False

    @classmethod
    def coarse_file_covers_partition(
        cls, stem: str, norm_pv: str | None, *, table: str | None = None
    ) -> bool:
        """Return True if a coarse Parquet file stem covers ``norm_pv``.

        Supports monolithic (``data``, ``<table>``), yearly (``YYYY``), year-range
        (``YYYY_YYYY``), quarterly (``YYYY_Qn``), and monthly (``YYYY_MM``) shards.
        """
        if stem == "data" or (table is not None and stem == table):
            return True
        if not norm_pv or len(norm_pv) < 4 or not norm_pv[:4].isdigit():
            return False
        year = norm_pv[:4]
        if stem == year:
            return True
        m_range = cls._YEAR_RANGE_RE.match(stem)
        if m_range:
            y_int = int(year)
            return int(m_range.group(1)) <= y_int <= int(m_range.group(2))
        m_day = cls._DAY_SHARD_RE.match(stem)
        if m_day:
            sy, sm, sd = m_day.group(1), m_day.group(2), m_day.group(3)
            if 1 <= int(sm) <= 12 and 1 <= int(sd) <= 31:
                if len(norm_pv) >= 10:
                    return norm_pv[:10] == f"{sy}-{sm}-{sd}"
                if len(norm_pv) == 7:
                    return norm_pv[:7] == f"{sy}-{sm}"
                return False
        if len(norm_pv) < 7:
            return False
        try:
            month = int(norm_pv[5:7])
        except ValueError:
            return False
        if not (1 <= month <= 12):
            return False
        half = 1 if month <= 6 else 2
        quarter = (month - 1) // 3 + 1
        q_prefix = f"{year}_Q{quarter}"
        m_prefix = f"{year}_{month:02d}"
        h_prefix = f"{year}_H{half}"
        return (
            stem in (q_prefix, m_prefix, h_prefix)
            or stem.startswith(f"{q_prefix}_")
            or stem.startswith(f"{m_prefix}_")
            or stem.startswith(f"{h_prefix}_")
            or stem.startswith(f"{year}_p")
        )

    @classmethod
    def is_sub_bucket_match(cls, stem: str, norm_pv: str) -> bool:
        """Return True if a quarterly (YYYY_Qn), monthly (YYYY_MM), or daily (YYYY_MM_DD) shard covers norm_pv."""
        if not norm_pv or len(norm_pv) < 7 or not norm_pv[:4].isdigit():
            return False
        m_day = cls._DAY_SHARD_RE.match(stem)
        if m_day:
            sy, sm, sd = m_day.group(1), m_day.group(2), m_day.group(3)
            if 1 <= int(sm) <= 12 and 1 <= int(sd) <= 31:
                if len(norm_pv) >= 10:
                    return norm_pv[:10] == f"{sy}-{sm}-{sd}"
                return norm_pv[:7] == f"{sy}-{sm}"
        year = norm_pv[:4]
        try:
            month = int(norm_pv[5:7])
        except ValueError:
            return False
        if not (1 <= month <= 12):
            return False
        quarter = (month - 1) // 3 + 1
        return stem in (f"{year}_Q{quarter}", f"{year}_{month:02d}")

    def has_coarse_layout(self, table: str, storage_layer: str) -> bool:
        """Return True if table uses coarse layout (default layout or existing coarse shards)."""
        return self.layout == "coarse" or bool(self.list_coarse_files(table, storage_layer))

    def list_coarse_files(self, table: str, storage_layer: str) -> list[Path]:
        _, loc, is_flat = self.resolve_table_location(table, storage_layer)
        if loc is None:
            return []
        if is_flat:
            return [loc]
        return sorted(
            f for f in loc.glob("*.parquet") if is_valid_parquet_file(f)
        )

    def list_coarse_partition_files(
        self,
        table: str,
        storage_layer: str,
        partition_by: str | None,
        partition_value: str | None = None,
    ) -> list[Path]:
        """Return all valid coarse Parquet files that may contain `partition_value`.

        Matches monolithic (`data.parquet`, `<table>.parquet`), yearly (`<YYYY>.parquet`),
        year-range (`<YYYY>_<YYYY>.parquet`), and sub-year splits (`<YYYY>_Q<1-4>.parquet`,
        `<YYYY>_<MM>.parquet`) across fallback layers and flat files.
        """
        if partition_by is None or partition_value is None:
            return self.list_coarse_files(table, storage_layer)
        resolved_layer, loc, is_flat = self.resolve_table_location(table, storage_layer)
        if loc is None:
            return []
        if is_flat:
            return [loc]
        norm_val = self._normalize_partition_value(partition_by, str(partition_value))
        matched: list[Path] = []
        bucket = self.coarse_bucket_path(
            table, resolved_layer, partition_by, partition_value
        )
        if is_valid_parquet_file(bucket):
            matched.append(bucket)
        for cand in sorted(loc.glob("*.parquet")):
            if cand in matched or not is_valid_parquet_file(cand):
                continue
            if self.coarse_file_covers_partition(cand.stem, norm_val, table=table):
                matched.append(cand)
        return sorted(matched)

    def resolve_coarse_bucket_path(
        self,
        table: str,
        storage_layer: str,
        partition_by: str | None,
        partition_value: str | None = None,
    ) -> Path:
        """Resolve the target coarse Parquet file for writing `partition_value`.

        If an existing shard (`YYYY.parquet`, `YYYY_Qn.parquet`, `YYYY_MM.parquet`,
        `YYYY_YYYY.parquet`, `<table>.parquet`, or flat file) already covers
        `partition_value`, write back into it to prevent spawning duplicate shards.
        """
        resolved_layer, loc, is_flat = self.resolve_table_location(table, storage_layer)
        if is_flat and loc is not None:
            return loc
        default_bucket = self.coarse_bucket_path(
            table, resolved_layer, partition_by, partition_value
        )
        if partition_by is None or partition_value is None:
            return default_bucket
        if loc is not None and not default_bucket.exists():
            norm_val = self._normalize_partition_value(partition_by, str(partition_value))
            for cand in sorted(loc.glob("*.parquet")):
                if is_valid_parquet_file(cand) and self.coarse_file_covers_partition(
                    cand.stem, norm_val, table=table
                ):
                    return cand
        return default_bucket

    def list_partition_files(
        self,
        table: str,
        storage_layer: str,
        partition_by: str | None,
        partition_value: str | None = None,
    ) -> list[Path]:
        files: list[Path] = []
        resolved_layer, loc, is_flat = self.resolve_table_location(table, storage_layer)
        if partition_value is None:
            if loc is None:
                return []
            if is_flat:
                return [loc] if is_valid_parquet_file(loc) else []
            return sorted(
                f for f in loc.rglob("*.parquet") if is_valid_parquet_file(f)
            )
        path = self.raw_partition_path(
            table, resolved_layer, partition_by, partition_value
        )
        if path.exists():
            files.extend(
                f for f in path.glob("*.parquet") if is_valid_parquet_file(f)
            )
        if partition_by is not None:
            for cf in self.list_coarse_partition_files(
                table, storage_layer, partition_by, partition_value
            ):
                if cf not in files:
                    files.append(cf)
        elif not files:
            files.extend(self.list_coarse_files(table, storage_layer))
        return sorted(files)

    def list_all_partitions(
        self, table: str, storage_layer: str, partition_by: str | None
    ) -> list[str]:
        if partition_by is None:
            return [""]
        _, loc, is_flat = self.resolve_table_location(table, storage_layer)
        if loc is None:
            return []
        partitions: set[str] = set()
        if not is_flat:
            for d in loc.iterdir():
                if d.is_dir() and d.name.startswith(f"{partition_by}="):
                    partitions.add(d.name.split("=", 1)[1])
        # Also inspect coarse bucket files (<table_dir>/*.parquet or flat file)
        coarse_files = [loc] if is_flat else self.list_coarse_files(table, storage_layer)
        if coarse_files:
            for cf in coarse_files:
                try:
                    pf = pq.ParquetFile(cf)
                    if partition_by not in pf.schema_arrow.names:
                        continue
                    col_tbl = pf.read(columns=[partition_by])
                    vals = col_tbl.column(0).to_pandas().dropna().unique()
                    for v in vals:
                        if hasattr(v, "strftime"):
                            s = v.strftime("%Y-%m-%d")
                        else:
                            s = str(v)
                        norm = self._normalize_partition_value(partition_by, s)
                        if norm:
                            partitions.add(norm)
                except Exception as exc:
                    logger.warning(
                        "Failed to inspect coarse partition values in %s: %s", cf, exc
                    )
        return sorted(partitions)

    def list_all_glob_paths(
        self,
        table: str,
        storage_layer: str,
        partition_by: str | None,
        layer: str = "raw",
    ) -> str:
        if layer == "raw":
            _, loc, is_flat = self.resolve_table_location(table, storage_layer)
            if is_flat and loc is not None:
                return str(loc)
            base = loc if loc is not None else (self.base_dir / storage_layer / table)
        else:
            base = self.base_dir / "aggregated" / storage_layer / table

        if partition_by is None:
            return str(base / "*.parquet")
        if layer == "raw":
            return str(base / "**/*.parquet")
        return str(base / "*.parquet")

    def ensure_dir(self, path: Path) -> Path:
        path.mkdir(parents=True, exist_ok=True)
        return path

    def file_count(
        self,
        table: str,
        storage_layer: str,
        partition_by: str | None,
        partition_value: str | None = None,
    ) -> int:
        return len(
            self.list_partition_files(
                table, storage_layer, partition_by, partition_value
            )
        )

    def total_size_bytes(
        self,
        table: str,
        storage_layer: str,
        partition_by: str | None,
        partition_value: str | None = None,
    ) -> int:
        files = self.list_partition_files(
            table, storage_layer, partition_by, partition_value
        )
        return sum(f.stat().st_size for f in files)

    def lock_path(self, name: str) -> Path:
        return self.base_dir / "_locks" / f"{name}.lock"

    def partition_modified_time(
        self,
        table: str,
        storage_layer: str,
        partition_by: str | None,
        partition_value: str | None = None,
    ) -> float | None:
        files = self.list_partition_files(
            table, storage_layer, partition_by, partition_value
        )
        if not files:
            return None
        return max(f.stat().st_mtime for f in files)

    def remove_file(self, path: Path) -> bool:
        try:
            path.unlink()
            return True
        except FileNotFoundError:
            return False

    def remove_dir(self, path: Path) -> bool:
        try:
            import shutil

            shutil.rmtree(path)
            return True
        except FileNotFoundError:
            return False


class AtomicWriter:
    def __init__(
        self,
        base_dir: str | Path,
        compression: str = "zstd",
        row_group_size: int = 100_000,
        strict_level: Literal["none", "warn", "error"] = "error",
        **kwargs,
    ):
        if "strict_schema" in kwargs:
            _legacy = kwargs.pop("strict_schema")
            if isinstance(_legacy, bool):
                warnings.warn(
                    "strict_schema bool is deprecated, use strict_level='error'/'warn'/'none'",
                    DeprecationWarning,
                    stacklevel=2,
                )
                strict_level = "error" if _legacy else "warn"
        self.base_dir = Path(base_dir)
        self.compression = compression
        self.row_group_size = row_group_size
        self.strict_level = strict_level
        self.partition_manager = PartitionManager(self.base_dir)

    def write(
        self,
        table: str,
        storage_layer: str,
        data: pd.DataFrame,
        partition_by: str | None = None,
        partition_value: str | None = None,
        schema: dict[str, str] | None = None,
        primary_key: list[str] | None = None,
        skip_validation: bool = False,
        strict_level: Literal["none", "warn", "error"] | None = None,
        preserve_extra: bool = False,
        keep_partition_col: bool = False,
        target_filename: str | None = None,
    ) -> Path:

        # Keep the partition key in the physical file (required by qdata contracts
        # and coarse buckets). For single-partition writes, normalize it to the
        # committed partition_value so a malformed frame cannot write null dates.
        if partition_by and partition_value and not keep_partition_col and target_filename is None:
            data = data.copy()
            data[partition_by] = partition_value

        if target_filename is not None:
            partition_path = self.base_dir / storage_layer / table
        else:
            partition_path = self.partition_manager.raw_partition_path(
                table, storage_layer, partition_by, partition_value
            )
        self.partition_manager.ensure_dir(partition_path)

        effective_strict = (
            strict_level if strict_level is not None else self.strict_level
        )
        prepared_data = self._validate_and_prepare(
            table,
            data,
            schema,
            primary_key,
            storage_layer=storage_layer,
            skip_validation=skip_validation,
            strict_level=effective_strict,
            preserve_extra=preserve_extra,
        )

        filename = (
            target_filename
            if target_filename is not None
            else self.partition_manager.generate_filename(partition_value)
        )
        target_path = partition_path / filename

        # 清理同分区遗留的旧文件（仅限传统单分区子目录，粗粒度目录含多个年份文件不可误删）
        if target_filename is None:
            for stale in partition_path.glob("*.parquet"):
                if stale.name != filename and not stale.name.endswith(".tmp"):
                    stale.unlink(missing_ok=True)

        return self._write_atomic(prepared_data, target_path, schema=schema)

    def write_meta(
        self,
        table: str,
        data: pd.DataFrame,
        schema: dict[str, str] | None = None,
        primary_key: list[str] | None = None,
        storage_layer: str = "meta",
    ) -> Path:

        out_dir = self.base_dir / storage_layer / table
        self.partition_manager.ensure_dir(out_dir)
        prepared_data = self._validate_and_prepare(
            table,
            data,
            schema,
            primary_key,
            storage_layer=storage_layer,
            skip_validation=True,
            strict_level=self.strict_level,
        )
        target_path = out_dir / "data.parquet"
        return self._write_atomic(prepared_data, target_path, schema=schema)

    def _validate_and_prepare(
        self,
        table: str,
        data: pd.DataFrame,
        schema: dict[str, str] | None,
        primary_key: list[str] | None,
        storage_layer: str = "raw",
        skip_validation: bool = False,
        strict_level: str = "error",
        preserve_extra: bool = False,
    ) -> pd.DataFrame:
        prepared = normalize_for_storage(
            data, schema=schema, primary_key=primary_key, preserve_extra=preserve_extra
        )
        if prepared.empty:
            return prepared

        # Normalize all datetime64 variants to datetime64[us] for consistent Parquet storage
        for col in prepared.columns:
            dtype = prepared[col].dtype
            if str(dtype).startswith("datetime64") and dtype != "datetime64[us]":
                prepared[col] = prepared[col].astype("datetime64[us]")

        if skip_validation or schema is None:
            return prepared

        validator = SchemaValidator(table, schema)
        errors = validator.validate(prepared)
        if errors:
            if strict_level == "none":
                pass
            elif strict_level == "warn":
                logger.warning(
                    "Schema validation warnings for table=%s: %s",
                    table,
                    "; ".join(errors),
                )
            else:
                raise SchemaValidationError(table, errors)

        return prepared

    def _write_atomic(
        self,
        data: pd.DataFrame,
        target_path: Path,
        schema: dict[str, str] | None = None,
    ) -> Path:

        return write_atomic_parquet(
            data,
            target_path,
            schema=schema,
            compression=self.compression,
            row_group_size=self.row_group_size,
        )


__all__ = ["AtomicWriter", "PartitionManager", "write_atomic_parquet"]
