"""Self-contained atomic Parquet writer and validation helpers."""

from __future__ import annotations

import logging
import os
import re
import uuid
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

logger = logging.getLogger(__name__)

_CONFLICT_COPY_RE = re.compile(r"(\s\(\d+\)|conflicted copy)", re.IGNORECASE)


def _parse_date_series_safe(series: pd.Series) -> pd.Series:
    """Parse date Series safely without treating YYYYMMDD integers as epoch nanoseconds."""
    if pd.api.types.is_integer_dtype(series) or pd.api.types.is_float_dtype(series):
        non_na = series.dropna()
        if (
            not non_na.empty
            and (non_na % 1 == 0).all()
            and ((non_na >= 19000101) & (non_na <= 21991231)).all()
        ):
            str_ser = series.map(lambda v: f"{int(v)}" if pd.notna(v) else None).astype("string")
            return pd.to_datetime(str_ser, format="%Y%m%d", errors="coerce")
    elif series.dtype == object:
        has_int_ymd = any(
            isinstance(v, (int, float))
            and not isinstance(v, bool)
            and pd.notna(v)
            and float(v).is_integer()
            and 19000101 <= int(v) <= 21991231
            for v in series.dropna()
        )
        if has_int_ymd:
            def _fmt_ymd(v: object) -> object:
                if (
                    isinstance(v, (int, float))
                    and not isinstance(v, bool)
                    and pd.notna(v)
                    and float(v).is_integer()
                    and 19000101 <= int(v) <= 21991231
                ):
                    iv = int(v)
                    return f"{iv // 10000:04d}-{(iv // 100) % 100:02d}-{iv % 100:02d}"
                return v

            normalized = series.map(_fmt_ymd)
            return pd.to_datetime(normalized, errors="coerce")
    return pd.to_datetime(series, errors="coerce")


def _schema_to_arrow_type(type_str: str | None, col_name: str | None = None) -> pa.DataType:
    """Map canonical qdata schema type string (or ``*_date`` heuristic) to a concrete PyArrow type."""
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
    """Write a DataFrame to Parquet atomically with Arrow type normalization.

    Ensures:
    1. Atomic write via unique ``.<pid>.<uuid>.tmp`` -> ``os.replace``.
    2. Mixed-type object column sanitization before ``pa.Table.from_pandas``.
    3. ``large_string`` -> ``string``, ``null`` -> concrete type, ``dictionary<string>`` -> ``string``.
    4. Schema-aware ``timestamp``/``string``/``int`` -> ``date32`` coercion for ``"date"`` columns.
    """
    target_path = Path(target_path)
    target_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = target_path.with_suffix(
        f"{target_path.suffix}.{os.getpid()}.{uuid.uuid4().hex[:8]}.tmp"
    )
    try:
        sanitized: pd.DataFrame | None = None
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
                            parsed = _parse_date_series_safe(ser)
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

        for col_idx in range(table.num_columns):
            col_type = table.field(col_idx).type
            col_name = table.field(col_idx).name
            target_type: pa.DataType | None = None

            if pa.types.is_null(col_type):
                target_type = _schema_to_arrow_type(
                    schema.get(col_name) if schema else None, col_name=col_name
                )
            elif pa.types.is_large_string(col_type):
                target_type = pa.string()
            elif pa.types.is_dictionary(col_type):
                value_type = col_type.value_type
                if pa.types.is_string(value_type) or pa.types.is_large_string(value_type):
                    target_type = pa.date32() if schema and schema.get(col_name) == "date" else pa.string()

            if target_type is not None:
                logger.debug("Normalizing column '%s' from %s to %s", col_name, col_type, target_type)
                table = table.set_column(
                    col_idx,
                    pa.field(col_name, target_type),
                    table.column(col_idx).cast(target_type),
                )

        if schema:
            for col_idx in range(table.num_columns):
                col_name = table.field(col_idx).name
                if schema.get(col_name) == "date":
                    col_type = table.field(col_idx).type
                    if pa.types.is_timestamp(col_type):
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
                        parsed = _parse_date_series_safe(raw_series)
                        if parsed.notna().any() or raw_series.isna().all():
                            date_arr = pa.array(parsed.dt.date, type=pa.date32())
                            table = table.set_column(
                                col_idx,
                                pa.field(col_name, pa.date32()),
                                date_arr,
                            )

        with open(tmp_path, "wb") as fh:
            pq.write_table(
                table,
                fh,
                compression=compression,
                row_group_size=row_group_size,
            )
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(str(tmp_path), str(target_path))
    except OSError as exc:
        if tmp_path.exists():
            tmp_path.unlink(missing_ok=True)
        raise OSError(f"Failed to write parquet file '{target_path}': {exc}") from exc
    except Exception:
        if tmp_path.exists():
            tmp_path.unlink(missing_ok=True)
        raise
    return target_path


def is_valid_parquet_file(path: Path) -> bool:
    """Return True if path is a genuine, readable Parquet file (not temp or conflict copy)."""
    if not path.is_file():
        return False
    name = path.name
    if not name.endswith(".parquet") or name.endswith(".tmp"):
        return False
    if _CONFLICT_COPY_RE.search(path.stem):
        return False
    try:
        if path.stat().st_size < 12:
            return False
        with path.open("rb") as fh:
            if fh.read(4) != b"PAR1":
                return False
            fh.seek(-4, os.SEEK_END)
            if fh.read(4) != b"PAR1":
                return False
        pq.read_metadata(path)
    except (OSError, pa.ArrowException, ValueError):
        return False
    return True


__all__ = ["is_valid_parquet_file", "write_atomic_parquet"]
