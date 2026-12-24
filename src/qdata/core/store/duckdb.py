"""DuckDB query engine for reading Parquet files."""

from __future__ import annotations

import atexit
import logging
import os
import re
import threading
import time as _time
from concurrent.futures import ThreadPoolExecutor
from concurrent.futures import TimeoutError as _FuturesTimeoutError
from pathlib import Path
from typing import Any, ClassVar

import duckdb
import pandas as pd

from .normalize import compat_after_read
from .parquet import PartitionManager, is_valid_parquet_file

logger = logging.getLogger(__name__)

# Shared executor for DuckDB queries with timeout.
# Avoids creating a new ThreadPoolExecutor per query, which is wasteful and
# can fail with "cannot schedule new futures after interpreter shutdown" when
# the DuckDB engine is closed while queries are still in-flight.
_QUERY_EXECUTOR = ThreadPoolExecutor(max_workers=4, thread_name_prefix="duckdb_query")


def _shutdown_query_executor() -> None:
    _QUERY_EXECUTOR.shutdown(wait=False)


atexit.register(_shutdown_query_executor)


def _NORMALIZE_DATE(d: str | None) -> str | None:
    if d is None:
        return d
    s = str(d)
    if re.match(r"^\d{8}$", s) and 1900 <= int(s[:4]) <= 2099:
        return f"{s[:4]}-{s[4:6]}-{s[6:8]}"
    return s


def _resolve_table_schema(table: str) -> dict[str, str] | None:
    """根据表名查找注册 schema（未注册返回 None）。

    用于 compat_after_read 的读侧 schema 防御：分区缺失列时，dict 读取
    后通过 schema 回填列（pd.NA），避免下游列错位/KeyError。
    """
    from qdata.schemas import get_table_schema

    reg = get_table_schema(table)
    return reg.schema if reg is not None else None


def _infer_schema_from_path(path: "Path") -> dict[str, str] | None:
    """从 parquet 文件路径推断所属表并查找 schema。

    路径约定：``<base>/<table>/date=YYYY-MM-DD/data.parquet``，表名是
    第一段的子目录名。回退返回 None，不强求。
    """
    try:
        # Flat file layout: .../<layer>/<table>.parquet → stem = <table>
        if path.stem and path.stem != "data":
            flat_schema = _resolve_table_schema(path.stem)
            if flat_schema is not None:
                return flat_schema
        # Coarse layout: .../<layer>/<table>/2025.parquet → parent.name = <table>
        direct = path.parent.name
        if direct and "=" not in direct:
            schema = _resolve_table_schema(direct)
            if schema is not None:
                return schema
        # Legacy Hive layout: .../<layer>/<table>/date=YYYY-MM-DD/data.parquet → parent.parent.name = <table>
        table = path.parent.parent.name
    except AttributeError:
        return None
    if not table or table.startswith("="):
        return None
    return _resolve_table_schema(table)


def build_parquet_from_clause(
    paths: list[Path | str],
    *,
    hive_partitioning: bool = True,
    union_by_name: bool = True,
    resolve_fn=None,
) -> str:
    """Build a DuckDB FROM clause safe for coarse, Hive, or mixed dual-layout path lists.

    DuckDB raises ``BinderException: Hive partition mismatch`` when a single
    ``read_parquet([...], hive_partitioning=true)`` mixes top-level coarse shards
    (e.g. ``2025.parquet``) with Hive-partitioned files (e.g. ``date=2026-01-05/data.parquet``).
    Splitting mixed lists into ``UNION ALL BY NAME`` prevents crashes platform-wide.
    """
    ub = "true" if union_by_name else "false"
    path_objs = [Path(p) for p in paths]

    def _fmt(ps: list[Path]) -> str:
        out = []
        for x in ps:
            s = resolve_fn(x) if resolve_fn is not None else str(x.resolve())
            out.append("'" + s.replace("'", "''") + "'")
        return ", ".join(out)

    if not hive_partitioning:
        return f"read_parquet([{_fmt(path_objs)}], hive_partitioning=false, union_by_name={ub})"

    hive_paths = [p for p in path_objs if "=" in p.parent.name]
    coarse_paths = [p for p in path_objs if "=" not in p.parent.name]
    if hive_paths and coarse_paths:
        return (
            f"(SELECT * FROM read_parquet([{_fmt(coarse_paths)}], hive_partitioning=false, union_by_name={ub}) "
            f"UNION ALL BY NAME "
            f"SELECT * FROM read_parquet([{_fmt(hive_paths)}], hive_partitioning=true, union_by_name={ub}))"
        )
    if hive_paths:
        return f"read_parquet([{_fmt(hive_paths)}], hive_partitioning=true, union_by_name={ub})"
    return f"read_parquet([{_fmt(coarse_paths)}], hive_partitioning=false, union_by_name={ub})"


class DuckDBEngine:
    _path_cache: ClassVar[dict[str, str]] = {}
    _path_cache_lock = threading.Lock()

    def __init__(
        self,
        base_dir: str | Path,
        threads: int = 4,
        memory_limit: str = "128MB",
    ):
        self.base_dir = Path(base_dir)
        self.threads = threads
        self.memory_limit = memory_limit
        self._local = threading.local()
        self._partition = PartitionManager(self.base_dir)

    @staticmethod
    def _resolve_cached(p: Path) -> str:
        key = str(p)
        with DuckDBEngine._path_cache_lock:
            cached = DuckDBEngine._path_cache.get(key)
            if cached is not None:
                return cached
            resolved = str(p.resolve())
            DuckDBEngine._path_cache[key] = resolved
            return resolved

    @staticmethod
    def _clear_path_cache() -> None:
        with DuckDBEngine._path_cache_lock:
            DuckDBEngine._path_cache.clear()

    def query(
        self,
        table: str,
        storage_layer: str,
        partition_by: str | None = None,
        partition_value: str | None = None,
        where: dict[str, Any] | None = None,
        columns: list[str] | None = None,
        order_by: list[str] | None = None,
        limit: int | None = None,
        prefer_aggregated: bool = False,
    ) -> pd.DataFrame:
        if prefer_aggregated:
            agg_base = self.base_dir / "aggregated" / storage_layer / table
            if partition_by is not None and partition_value is not None:
                agg_dir = agg_base / f"{partition_by}={partition_value}"
                agg_paths = (
                    sorted(agg_dir.glob("*.parquet")) if agg_dir.exists() else []
                )
            else:
                agg_paths = (
                    sorted(agg_base.rglob("*.parquet")) if agg_base.exists() else []
                )
            agg_paths = [p for p in agg_paths if is_valid_parquet_file(p)]
            if agg_paths:
                result = self.query_by_paths(agg_paths, where, columns, order_by, limit)
                if result is not None and len(result) > 0:
                    return result

        resolved_layer, resolved_loc, is_flat = self._partition.resolve_table_location(
            table, storage_layer
        )
        if resolved_loc is None:
            return pd.DataFrame()
        effective_where = dict(where) if where else None
        if is_flat:
            if partition_by is not None and partition_value is not None:
                norm_val = self._partition._normalize_partition_value(
                    partition_by, str(partition_value)
                )
                if effective_where is None:
                    effective_where = {}
                if partition_by not in effective_where:
                    effective_where[partition_by] = norm_val
            return self.query_by_paths(
                [resolved_loc], effective_where, columns, order_by, limit
            )
        raw_base = resolved_loc
        if partition_by is not None and partition_value is not None:
            norm_val = self._partition._normalize_partition_value(
                partition_by, str(partition_value)
            )
            raw_dir = self._partition.raw_partition_path(
                table, resolved_layer, partition_by, partition_value
            )
            legacy_paths = sorted(raw_dir.glob("*.parquet")) if raw_dir.exists() else []
            coarse_paths = self._partition.list_coarse_partition_files(
                table, resolved_layer, partition_by, partition_value
            )
            raw_paths = legacy_paths + coarse_paths
            if coarse_paths:
                if effective_where is None:
                    effective_where = {}
                if partition_by not in effective_where:
                    effective_where[partition_by] = norm_val
        elif partition_by is not None:
            # Dual-layout: read both coarse (<raw_base>/*.parquet) and legacy Hive (<raw_base>/<k>=*/*.parquet)
            raw_paths = sorted(raw_base.rglob("*.parquet"))
        else:
            raw_paths = sorted(raw_base.glob("*.parquet"))
        raw_paths = [p for p in raw_paths if is_valid_parquet_file(p)]
        if raw_paths:
            return self.query_by_paths(
                raw_paths, effective_where, columns, order_by, limit
            )

        return pd.DataFrame()

    def _resolve_rel_table(self, table: str) -> tuple[Path | None, bool]:
        """Resolve a ``'layer/table'`` or bare table path with fallback-layer & flat-file support."""
        direct = self.base_dir / table
        if direct.exists():
            return direct, direct.is_file()
        if "/" in table:
            layer, tname = table.split("/", 1)
            _, loc, is_flat = self._partition.resolve_table_location(tname, layer)
            if loc is not None:
                return loc, is_flat
        else:
            _, loc, is_flat = self._partition.resolve_table_location(table, "daily")
            if loc is not None:
                return loc, is_flat
        return None, False

    def query_simple(
        self,
        table: str,
        symbol: str | None = None,
        start: str | None = None,
        end: str | None = None,
        columns: list[str] | None = None,
        order_by: str | None = "date",
        limit: int | None = None,
    ) -> pd.DataFrame:
        base, is_flat = self._resolve_rel_table(table)
        if base is None:
            return pd.DataFrame()

        parquet_files = (
            [base]
            if is_flat and is_valid_parquet_file(base)
            else sorted(f for f in base.rglob("*.parquet") if is_valid_parquet_file(f))
        )
        if not parquet_files:
            return pd.DataFrame()

        cols = ", ".join(columns) if columns else "*"
        from_clause = self._build_from_clause(
            parquet_files, hive_partitioning=True, union_by_name=True
        )
        sql = f"SELECT {cols} FROM {from_clause}"

        conditions = []
        if symbol:
            conditions.append("symbol = '" + str(symbol).replace("'", "''") + "'")
        if start:
            conditions.append(
                "date >= '" + _NORMALIZE_DATE(start).replace("'", "''") + "'"
            )
        if end:
            conditions.append(
                "date <= '" + _NORMALIZE_DATE(end).replace("'", "''") + "'"
            )
        if conditions:
            sql += " WHERE " + " AND ".join(conditions)
        if order_by:
            sql += f" ORDER BY {order_by}"
        if limit:
            sql += f" LIMIT {limit}"
        table_key = table.split("/", 1)[-1] if "/" in table else table
        schema = _resolve_table_schema(table_key)
        if schema is not None and columns:
            col_set = set(columns)
            schema = {k: v for k, v in schema.items() if k in col_set}
        return compat_after_read(self._execute(sql), schema=schema)

    def _build_from_clause(
        self,
        paths: list[Path],
        *,
        hive_partitioning: bool = True,
        union_by_name: bool = True,
    ) -> str:
        return build_parquet_from_clause(
            paths,
            hive_partitioning=hive_partitioning,
            union_by_name=union_by_name,
            resolve_fn=self._resolve_cached,
        )

    def query_by_paths(
        self,
        paths: list[Path],
        where: dict[str, Any] | None = None,
        columns: list[str] | None = None,
        order_by: list[str] | None = None,
        limit: int | None = None,
    ) -> pd.DataFrame:
        if not paths:
            return pd.DataFrame()

        # Validate parquet files: skip corrupted ones to avoid single-file
        # corruption crashing the entire batch query.
        valid_paths = []
        conn = self._get_connection()
        for p in paths:
            try:
                resolved = self._resolve_cached(p)
                conn.execute(f"SELECT 1 FROM read_parquet('{resolved.replace(chr(39), chr(39) + chr(39))}') LIMIT 1")
                valid_paths.append(p)
            except (duckdb.IOException, duckdb.InvalidInputException):
                logger.warning("Corrupted parquet file, skipping: %s", p)
            except Exception:
                logger.warning("Failed to read parquet file, skipping: %s", p)
        paths = valid_paths
        if not paths:
            return pd.DataFrame()

        where_clause = self._build_where_clause(where) if where else ""
        from_clause = self._build_from_clause(
            paths, hive_partitioning=True, union_by_name=True
        )

        def _build_sql(select_cols: list[str] | None) -> str:
            q = f"SELECT {', '.join(select_cols) if select_cols else '*'} FROM {from_clause}"
            if where_clause:
                q += f" WHERE {where_clause}"
            if order_by:
                q += f" ORDER BY {', '.join(order_by)}"
            if limit is not None:
                q += f" LIMIT {limit}"
            return q

        sql = _build_sql(columns)
        try:
            df = self._execute(sql)
        except duckdb.BinderException as exc:
            if not columns or "not found in FROM clause" not in str(exc):
                raise
            # Intersect requested plain column names with columns actually present on disk
            avail_df = self._execute(f"DESCRIBE SELECT * FROM {from_clause}")
            avail_cols = set(avail_df["column_name"].tolist()) if not avail_df.empty else set()
            filtered_cols = [c for c in columns if c in avail_cols]
            if not filtered_cols:
                return pd.DataFrame()
            df = self._execute(_build_sql(filtered_cols))

        schema = _infer_schema_from_path(paths[0])
        if schema is not None and columns:
            col_set = set(columns)
            schema = {k: v for k, v in schema.items() if k in col_set}
        return compat_after_read(df, schema=schema)

    def exists(
        self,
        table: str,
        storage_layer: str,
        partition_by: str | None = None,
        where: dict[str, Any] | None = None,
    ) -> bool:
        result = self.query(
            table,
            storage_layer,
            partition_by=partition_by,
            where=where,
            columns=["1"],
            limit=1,
        )
        return result is not None and len(result) > 0

    def count(
        self,
        table: str,
        storage_layer: str,
        partition_by: str | None = None,
        where: dict[str, Any] | None = None,
    ) -> int:
        result = self.query(
            table,
            storage_layer,
            partition_by=partition_by,
            where=where,
            columns=["COUNT(*) as cnt"],
        )
        if result is not None and not result.empty:
            return int(result["cnt"].iloc[0])
        return 0

    def distinct(
        self,
        table: str,
        storage_layer: str,
        column: str,
        partition_by: str | None = None,
        partition_value: str | None = None,
    ) -> list[str]:
        """获取某列的去重值列表（用于校验 symbol 完整性）。"""
        result = self.query(
            table,
            storage_layer,
            partition_by=partition_by,
            partition_value=partition_value,
            columns=[f"DISTINCT {column} AS {column}"],
        )
        if result is not None and not result.empty and column in result.columns:
            return sorted(result[column].dropna().unique().tolist())
        return []

    def _execute(self, sql: str, timeout: int = 300) -> pd.DataFrame:
        conn = self._get_connection()
        try:
            return self._execute_with_timeout(conn, sql, timeout=timeout)
        except duckdb.IOException as e:
            logger.error("DuckDB I/O error (likely corrupted parquet file): %s", e)
            raise
        except duckdb.InvalidInputException as e:
            logger.error("DuckDB invalid input (likely corrupted parquet file): %s", e)
            raise
        except Exception as e:
            msg = str(e)
            if "No files found that match the pattern" in msg:
                logger.debug("No parquet files for query (expected): %s", sql[:200])
                return pd.DataFrame()
            logger.error("Query failed: %s\nSQL: %s", e, sql[:300])
            raise

    def _get_connection(self) -> duckdb.DuckDBPyConnection:
        if not hasattr(self._local, "conn") or self._local.conn is None:
            self._local.conn = duckdb.connect(database=":memory:")
            self._local.conn.execute(f"SET threads={self.threads}")
            self._local.conn.execute(f"SET memory_limit='{self.memory_limit}'")
        return self._local.conn

    def _glob_path(
        self,
        table: str,
        storage_layer: str,
        partition_by: str | None,
        partition_value: str | None = None,
        layer: str = "raw",
    ) -> str:
        if layer == "raw":
            base = self.base_dir / storage_layer / table
        elif layer == "aggregated":
            base = self.base_dir / "aggregated" / storage_layer / table
        else:
            base = self.base_dir / storage_layer / table

        norm_value = self._partition._normalize_partition_value(
            partition_by, partition_value
        )
        if partition_by is not None and norm_value is not None:
            if layer == "raw":
                return str(base / f"{partition_by}={norm_value}" / "*.parquet")
            return str(base / f"{partition_by}={norm_value}.parquet")
        if partition_by is None:
            return str(base / "*.parquet")
        if layer == "raw":
            return str(base / "**/*.parquet")
        return str(base / "*.parquet")

    def _build_where_clause(self, where: dict[str, Any]) -> str:
        conditions = []
        for key, value in where.items():
            if value is None:
                continue
            if (
                isinstance(value, (list, tuple))
                and len(value) == 2
                and not isinstance(value, str)
            ):
                if value[0] is None and value[1] is not None:
                    conditions.append(f"{key} <= {self._fmt(value[1])}")
                elif value[1] is None and value[0] is not None:
                    conditions.append(f"{key} >= {self._fmt(value[0])}")
                elif (
                    all(isinstance(v, (int, float)) for v in value)
                    or all(hasattr(v, "strftime") for v in value)
                    or all(
                        isinstance(v, str) and self._looks_like_date(v) for v in value
                    )
                ):
                    conditions.append(
                        f"{key} >= {self._fmt(value[0])} AND {key} <= {self._fmt(value[1])}"
                    )
                elif value[0] is None and value[1] is None:
                    continue
                else:
                    formatted_values = ", ".join(
                        self._fmt(v) for v in value if v is not None
                    )
                    conditions.append(
                        f"{key} IN ({formatted_values})" if formatted_values else "1 = 0"
                    )
            elif isinstance(value, (list, tuple, set)):
                formatted_values = ", ".join(
                    self._fmt(v) for v in value if v is not None
                )
                conditions.append(
                    f"{key} IN ({formatted_values})" if formatted_values else "1 = 0"
                )
            else:
                conditions.append(f"{key} = {self._fmt(value)}")
        return " AND ".join(conditions)

    def _looks_like_date(self, value: str) -> bool:
        return bool(
            re.match(
                r"^(?:\d{4}-\d{2}-\d{2}|\d{8})(?:[ T]\d{2}:\d{2}(?::\d{2})?)?$", value
            )
        )

    def _fmt(self, value: Any) -> str:
        if value is None:
            return "NULL"
        if isinstance(value, bool):
            return "TRUE" if value else "FALSE"
        if isinstance(value, str):
            if self._looks_like_date(value):
                value = _NORMALIZE_DATE(value)
            return f"'{value.replace(chr(39), chr(39) + chr(39))}'"
        if isinstance(value, (int, float)):
            return str(value)
        if hasattr(value, "strftime"):
            return f"'{value.strftime('%Y-%m-%d')}'"
        return str(value)

    def _discover_files(
        self,
        table_path: Path,
        partition_col: str,
        date_start: str,
        date_end: str,
        freq: str = "D",
        skip_recent_seconds: float = 0.0,
    ) -> list[Path]:
        parts: list[Path] = []
        now = _time.time()
        for d in pd.date_range(
            pd.Timestamp(date_start), pd.Timestamp(date_end), freq=freq
        ):
            dkey = f"{partition_col}={d.strftime('%Y-%m-%d')}"
            dp = table_path / dkey
            if dp.is_dir():
                files = sorted(dp.glob("*.parquet"))
                for f in files:
                    if not is_valid_parquet_file(f):
                        continue
                    if "part_remaining" in f.name:
                        continue
                    if "part_final" in f.name:
                        continue
                    if "data_0." in f.name:
                        continue
                    if skip_recent_seconds > 0:
                        try:
                            if now - os.path.getmtime(str(f)) < skip_recent_seconds:
                                continue
                        except OSError:
                            pass
                    parts.append(f)
        # Include top-level coarse shards alongside any Hive partitions (dual-layout safe)
        if table_path.is_dir():
            for cf in sorted(table_path.glob("*.parquet")):
                if not is_valid_parquet_file(cf) or "part_remaining" in cf.name:
                    continue
                if skip_recent_seconds > 0:
                    try:
                        if now - os.path.getmtime(str(cf)) < skip_recent_seconds:
                            continue
                    except OSError:
                        pass
                if cf not in parts:
                    parts.append(cf)
        if not parts:
            fallback = sorted(
                p for p in table_path.rglob("*.parquet") if is_valid_parquet_file(p)
            )
            if fallback:
                logger.warning(
                    "_discover_files found 0 Hive/coarse partitions, "
                    "falling back to rglob: %d files in %s",
                    len(fallback), table_path,
                )
                parts = fallback
        return sorted(parts)

    def _execute_with_retry(
        self, sql: str, max_retries: int = 1, delay: float = 1.0, timeout: int = 300
    ) -> pd.DataFrame:
        last_err = None
        for attempt in range(max_retries):
            conn = self._get_connection()
            try:
                conn.execute(f"SET threads={self.threads}")
                conn.execute(f"SET memory_limit='{self.memory_limit}'")
                return self._execute_with_timeout(conn, sql, timeout=timeout)
            except Exception as e:
                last_err = e
                if isinstance(e, TimeoutError):
                    self._local.conn = None
                # Fatal: DuckDB interpreter has been shut down, retrying is pointless
                if "interpreter shutdown" in str(e).lower():
                    logger.error(
                        "DuckDB interpreter shutdown on attempt %d/%d, aborting",
                        attempt + 1,
                        max_retries,
                    )
                    raise
                logger.warning(
                    "Query attempt %d/%d failed: %s", attempt + 1, max_retries, e
                )
                if attempt < max_retries - 1:
                    _time.sleep(delay * (attempt + 1))
        if last_err is not None:
            raise last_err
        raise RuntimeError(
            "DuckDB query failed with no captured error (max_retries may be 0)"
        )

    @staticmethod
    def _execute_with_timeout(
        conn: duckdb.DuckDBPyConnection,
        sql: str,
        timeout: int = 300,
    ) -> pd.DataFrame:
        future = _QUERY_EXECUTOR.submit(lambda: conn.execute(sql).fetchdf())
        try:
            return future.result(timeout=timeout)
        except _FuturesTimeoutError:
            conn.interrupt()
            raise TimeoutError(f"DuckDB query timed out after {timeout}s:\n{sql[:300]}")

    def batch_load(
        self,
        table: str,
        symbols: list[str],
        date_col: str = "date",
        date_start: str | None = None,
        date_end: str | None = None,
        columns: list[str] | None = None,
        extra_where: str = "",
        hive_partitioning: bool = True,
        union_by_name: bool = True,
        skip_recent_seconds: float = 30.0,
        max_retries: int = 1,
        freq: str = "D",
        flat_file: bool = False,
        symbol_col: str = "symbol",
        expand_symbol: bool = False,
        timeout: int = 300,
    ) -> pd.DataFrame:
        resolved_loc, is_flat_loc = self._resolve_rel_table(table)
        if resolved_loc is None:
            logger.debug("Table path not found: %s", self.base_dir / table)
            return pd.DataFrame()

        if is_flat_loc:
            paths = [resolved_loc] if is_valid_parquet_file(resolved_loc) else []
        elif flat_file:
            candidate = resolved_loc / "data.parquet"
            if candidate.exists() and is_valid_parquet_file(candidate):
                paths = [candidate]
            else:
                paths = sorted(
                    p
                    for p in resolved_loc.rglob("*.parquet")
                    if is_valid_parquet_file(p) and "part_remaining" not in p.name
                )
        else:
            if date_start is None or date_end is None:
                paths = sorted(
                    p
                    for p in resolved_loc.rglob("*.parquet")
                    if is_valid_parquet_file(p) and "part_remaining" not in p.name
                )
            else:
                paths = self._discover_files(
                    resolved_loc,
                    partition_col=date_col,
                    date_start=date_start,
                    date_end=date_end,
                    freq=freq,
                    skip_recent_seconds=skip_recent_seconds,
                )

        if not paths:
            logger.debug("No parquet files found for table=%s", table)
            return pd.DataFrame()

        if expand_symbol and symbols:
            # Expand to all possible symbol formats (bare code, with suffix, etc.)
            expanded = set()
            if len(symbols) > 500:
                # Large symbol sets: UPPER() avoids 5x IN clause expansion
                # that would create 55000+ entries and hang DuckDB.
                for s in symbols:
                    if s is None:
                        continue
                    expanded.add(s.upper())
            else:
                for s in symbols:
                    if s is None:
                        continue
                    expanded.add(s)
                    if "." in s:
                        code, suffix = s.split(".", maxsplit=1)
                        expanded.add(code)
                        expanded.add(f"sz{code}")
                        expanded.add(f"sh{code}")
                        expanded.add(f"{code}.{suffix.upper()}")
                        expanded.add(f"{code}.{suffix.lower()}")
                    elif len(s) <= 6:
                        expanded.add(s.lower())
                        expanded.add(f"sz{s}")
                        expanded.add(f"sh{s}")
                        expanded.add(f"{s}.sz")
                        expanded.add(f"{s}.sh")
            sym_list = ", ".join(self._fmt(x) for x in sorted(expanded, key=str))
        else:
            sym_list = (
                ", ".join(self._fmt(s) for s in symbols if s is not None)
                if symbols
                else ""
            )
        cols = ", ".join(columns) if columns else "*"

        from_clause = self._build_from_clause(
            paths,
            hive_partitioning=hive_partitioning,
            union_by_name=union_by_name,
        )
        sql = f"SELECT {cols} FROM {from_clause}"
        conditions = []
        # ── Partition-filtered paths: skip redundant date_col WHERE ──
        # When all parquet files live under hive partition directories
        # (date_col=YYYY-MM-DD/), the date_col is a partition column
        # and adding it to WHERE will fail if hive_partitioning=False.
        # Partition filtering already narrows the paths, so the WHERE
        # clause is unnecessary (and would crash) — skip it.
        _paths_from_partition = (
            date_col
            and len(paths) > 0
            and all(p.parent.name.startswith(f"{date_col}=") for p in paths)
        )
        if _paths_from_partition:
            pass
        elif date_start and date_end:
            conditions.append(
                f"{date_col} >= {self._fmt(date_start)} AND {date_col} <= {self._fmt(date_end)}"
            )
        elif date_start:
            conditions.append(f"{date_col} >= {self._fmt(date_start)}")
        elif date_end:
            conditions.append(f"{date_col} <= {self._fmt(date_end)}")
        if symbols:
            if sym_list:
                lhs = (
                    f"UPPER({symbol_col})"
                    if (expand_symbol and len(symbols) > 500)
                    else symbol_col
                )
                conditions.append(f"{lhs} IN ({sym_list})")
            else:
                conditions.append("1 = 0")
        if extra_where:
            conditions.append(extra_where.strip())
        if conditions:
            sql += " WHERE " + " AND ".join(conditions)
        sql += f" ORDER BY {symbol_col}, {date_col}"

        table_key = table.split("/", 1)[-1] if "/" in table else table
        schema = _resolve_table_schema(table_key)
        if schema is not None and columns:
            col_set = set(columns)
            schema = {k: v for k, v in schema.items() if k in col_set}
        return compat_after_read(
            self._execute_with_retry(sql, max_retries=max_retries, timeout=timeout),
            schema=schema,
        )

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()
        return False

    def close(self):
        if hasattr(self._local, "conn") and self._local.conn is not None:
            self._local.conn.close()
            self._local.conn = None


__all__ = ["DuckDBEngine", "build_parquet_from_clause"]
