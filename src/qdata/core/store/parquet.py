"""Partition manager and atomic parquet writer."""

from __future__ import annotations

import logging
import os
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


def write_atomic_parquet(
    data: pd.DataFrame,
    target_path: str | Path,
    schema: dict[str, str] | None = None,
    compression: str = "snappy",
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
        table = pa.Table.from_pandas(data, preserve_index=False)

        # Normalize large_string → string for cross-partition schema consistency
        # Also normalize null → string for columns required as string by schema
        # (all-null columns get inferred as null type by pyarrow, causing partition drift)
        for col_idx in range(table.num_columns):
            col_type = table.field(col_idx).type
            col_name = table.field(col_idx).name
            target_type = None

            # null → string: schema says string but pyarrow inferred null for all-null column
            if pa.types.is_null(col_type) and schema and schema.get(col_name) == "string":
                target_type = pa.string()

            # large_string → string (cross-partition schema consistency)
            if pa.types.is_large_string(col_type):
                target_type = pa.string()

            # dictionary<string> → string (or date32 for date columns)
            # DuckDB / pyarrow may produce dictionary<string> for string/date columns
            if pa.types.is_dictionary(col_type):
                value_type = col_type.value_type
                if pa.types.is_string(value_type) or pa.types.is_large_string(value_type):
                    if schema and schema.get(col_name) in ("date",):
                        target_type = pa.date32()
                    else:
                        target_type = pa.string()

            if target_type is not None:
                logger.debug(
                    "Normalizing column '%s' from %s to %s",
                    col_name, col_type, target_type,
                )
                table = table.set_column(
                    col_idx, pa.field(col_name, target_type),
                    table.column(col_idx).cast(target_type),
                )

        # Schema-aware: convert timestamp[*] to date32 for "date" columns
        if schema:
            for col_idx in range(table.num_columns):
                col_name = table.field(col_idx).name
                expected_type = schema.get(col_name)
                if expected_type in ("date",):
                    col_type = table.field(col_idx).type
                    if pa.types.is_timestamp(col_type):
                        logger.debug(
                            "Converting date column '%s' from %s to date32",
                            col_name, col_type,
                        )
                        table = table.set_column(
                            col_idx,
                            pa.field(col_name, pa.date32()),
                            table.column(col_idx).cast(pa.date32()),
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
    return target_path




class PartitionManager:
    def __init__(self, base_dir: str | Path):
        self.base_dir = Path(base_dir)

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

    def list_partition_files(
        self,
        table: str,
        storage_layer: str,
        partition_by: str | None,
        partition_value: str | None = None,
    ) -> list[Path]:
        path = self.raw_partition_path(
            table, storage_layer, partition_by, partition_value
        )
        if not path.exists():
            return []
        return [f for f in path.glob("*.parquet") if not f.name.endswith(".tmp")]

    def list_all_partitions(
        self, table: str, storage_layer: str, partition_by: str | None
    ) -> list[str]:
        if partition_by is None:
            return [""]
        path = self.base_dir / storage_layer / table
        if not path.exists():
            return []
        partitions = []
        for d in path.iterdir():
            if d.is_dir() and d.name.startswith(f"{partition_by}="):
                partitions.append(d.name.split("=", 1)[1])
        return sorted(partitions)

    def list_all_glob_paths(
        self,
        table: str,
        storage_layer: str,
        partition_by: str | None,
        layer: str = "raw",
    ) -> str:
        if layer == "raw":
            base = self.base_dir / storage_layer / table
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
        compression: str = "snappy",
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
    ) -> Path:

        # Keep the partition key in the physical file.  The directory name is
        # not enough: callers reading a single Parquet file, DuckDB scans, and
        # integrity checks all rely on the canonical time column being present.
        # Normalize it to the committed partition value so a partially malformed
        # upstream frame cannot write a null or mismatched date into the file.
        if partition_by and partition_value:
            data = data.copy()
            data[partition_by] = partition_value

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

        filename = self.partition_manager.generate_filename(partition_value)
        target_path = partition_path / filename

        # 清理同分区遗留的旧文件（防止 dual-write 碎片累积）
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
            data, schema=schema, primary_key=primary_key,
            preserve_extra=preserve_extra
        )
        if prepared.empty:
            return prepared

        # Normalize all datetime64 variants to datetime64[us] for consistent Parquet storage
        for col in prepared.columns:
            dtype = prepared[col].dtype
            if str(dtype).startswith('datetime64') and dtype != 'datetime64[us]':
                prepared[col] = prepared[col].astype('datetime64[us]')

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


__all__ = ["write_atomic_parquet", "AtomicWriter", "PartitionManager"]
