"""StoreManager - simplified orchestration layer for Parquet storage."""

from __future__ import annotations

import hashlib
import json
import logging
import os
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

from ..cache.memory import DataCache
from ..config import FILE_LOCK_TIMEOUT, TEMP_STAGING_DIR
from ..lock import FileLock
from .duckdb import DuckDBEngine
from .parquet import AtomicWriter, PartitionManager
from .quality_gate import enforce_quality_gate, enforce_row_count_guard

logger = logging.getLogger(__name__)

CACHE_KEY_VERSION = "sv2"



_DTYPE_MAP: dict[str, type | str] = {
    "string": str,
    "float64": np.float64,
    "int64": np.int64,
    "date": "datetime64[ns]",
    "bool": bool,
}


def _coalesce_merge(
    existing: pd.DataFrame, data: pd.DataFrame, pk_cols: list[str]
) -> pd.DataFrame:
    """按主键做列级 coalesce 合并：新值非空才覆盖旧值，新值为空则保留旧值。

    与整行覆盖（concat + drop_duplicates(keep="last")）的区别：整行覆盖会把
    调用方没传的列/本次为 NaN 的列一并写成 NaN，静默清空已有数据——这是
    "补充部分字段" 场景（如只回补一个财务字段）最危险的地方：行数不变，
    但该行其余列全部被置空，审计也发现不了。这里逐列判断，只有新数据
    真正提供了非空值的列才会覆盖旧值。

    调用前 existing/data 需已按 pk_cols 去重（保证 outer merge 基数为
    1:1，避免同 key 重复行导致的笛卡尔积膨胀），本函数内部也会做一次
    防御性去重。
    """
    existing = existing.drop_duplicates(subset=pk_cols, keep="last")
    data = data.drop_duplicates(subset=pk_cols, keep="last")

    overlap_cols = [
        c for c in data.columns if c in existing.columns and c not in pk_cols
    ]
    merged = existing.merge(data, on=pk_cols, how="outer", suffixes=("", "__cw_new"))

    for col in overlap_cols:
        new_col = f"{col}__cw_new"
        if new_col not in merged.columns:
            continue
        new_notna = merged[new_col].notna()
        if new_notna.any():
            # 调用方缺列时上游会用 `col = None` 填充（object dtype），merge 后
            # new_col 也是 object；空/全 NaN 选区赋值给 float64 列在这种
            # dtype 不匹配下会被 pandas 判定为需要类型强转而报错，即便逻辑上
            # 是 no-op。跳过空选区可同时避免这个坑并省一次无意义赋值。
            merged.loc[new_notna, col] = merged.loc[new_notna, new_col]
        merged = merged.drop(columns=[new_col])

    return merged.reset_index(drop=True)


def _cast_column(series: pd.Series, dtype_str: str) -> pd.Series:
    """按注册 schema 的 dtype 字符串强转列类型。"""
    target = _DTYPE_MAP.get(dtype_str)
    if target is None:
        return series
    if target is str:
        return series.astype(str)
    if target == "datetime64[ns]":
        return pd.to_datetime(series, errors="coerce")
    return series.astype(target, errors="ignore")


class StoreManager:
    def __init__(self, base_dir: str | Path, table_registry=None):
        self.base_dir = Path(base_dir)
        self._table_registry = table_registry
        self._partition = PartitionManager(self.base_dir)
        self._writer = AtomicWriter(self.base_dir, strict_level="error")
        self._engine = DuckDBEngine(self.base_dir)
        self._cache = DataCache(max_items=200, ttl_seconds=300)

    # ====== Write ======

    def write(
        self, table: str, data: pd.DataFrame, partition_value: str | None = None
    ) -> Path | None:
        if data.empty:
            logger.debug("Empty DataFrame for table=%s, skipping write", table)
            return None

        schema_def = self._get_table_meta(table)
        if schema_def is None:
            raise ValueError(f"Unknown table: {table}")

        enforce_quality_gate(
            data,
            table,
            schema=schema_def.schema,
            primary_key=schema_def.primary_key,
            partition=partition_value,
        )

        lock_key = f"{table}_{partition_value or 'all'}"
        lock_path = self._partition.lock_path(lock_key)
        with FileLock(lock_path, timeout=FILE_LOCK_TIMEOUT, allowed_base=self.base_dir):
            file_path = self._staging_commit(
                table, data, schema_def,
                partition_value=partition_value,
            )

        # Post-write validation
        if file_path:
            if not file_path.exists():
                raise RuntimeError(f"Write failed: file {file_path} does not exist")
            if file_path.stat().st_size == 0:
                raise RuntimeError(f"Write failed: file {file_path} is empty (0 bytes)")
            # Validate PK columns have no nulls
            pk = schema_def.primary_key
            if pk is not None:
                pk_cols = [pk] if isinstance(pk, str) else list(pk)
                present_pk = [c for c in pk_cols if c in data.columns]
                for col in present_pk:
                    null_count = data[col].isna().sum()
                    if null_count > 0:
                        logger.error(
                            "Post-write: PK column '%s' has %d nulls in table=%s partition=%s",
                            col, null_count, table, partition_value,
                        )

        self._invalidate_cache(table)
        logger.info(
            "Wrote %d rows to table=%s partition=%s", len(data), table, partition_value
        )
        return file_path

    def write_meta(self, table: str, data: pd.DataFrame) -> Path:
        schema_def = self._get_table_meta(table)
        lock_key = f"{table}_meta"
        lock_path = self._partition.lock_path(lock_key)
        with FileLock(lock_path, timeout=FILE_LOCK_TIMEOUT, allowed_base=self.base_dir):
            if schema_def is None:
                file_path = self._writer.write_meta(
                    table=table,
                    data=data,
                    schema=None,
                    primary_key=None,
                    storage_layer="meta",
                )
            else:
                file_path = self._staging_commit(
                    table, data, schema_def, is_meta=True,
                )
        self._invalidate_cache(table)
        return file_path

    def upsert_write(
        self,
        table: str,
        data: pd.DataFrame,
        partition_value: str,
        merge_policy: str = "column_coalesce",
    ) -> int:
        """原子 upsert：读已有分区 → 拼新数据 → 去重 → 写回。全流程在锁内。

        Args:
            merge_policy: "column_coalesce"（默认）按主键逐列 coalesce——
                新数据某列为 NaN 时保留旧值，只有非空新值才覆盖，防止
                部分字段回写把已有行的其余列静默清空。"row_replace" 是
                旧语义（整行覆盖，keep="last"），仅在明确需要"新数据整行
                替换旧数据"的场景下显式传入。

        Returns:
            写入的行数
        """
        if data is None or data.empty:
            return 0
        if merge_policy not in ("column_coalesce", "row_replace"):
            raise ValueError(
                f"Unknown merge_policy={merge_policy!r}; "
                "use 'column_coalesce' or 'row_replace'"
            )
        schema_def = self._get_table_meta(table)
        partition_col = schema_def.partition_by
        if partition_col is None:
            return self._upsert_write_meta(table, data)

        enforce_quality_gate(
            data,
            table,
            schema=schema_def.schema,
            primary_key=schema_def.primary_key,
            partition=partition_value,
        )

        for col in schema_def.schema:
            if col not in data.columns:
                data[col] = None

        lock_key = f"{table}_{partition_value}"
        lock_path = self._partition.lock_path(lock_key)
        total = 0
        with FileLock(lock_path, timeout=FILE_LOCK_TIMEOUT, allowed_base=self.base_dir):
            existing = self.read(
                table, where={partition_col: partition_value}, partition_value=partition_value
            )
            for col in schema_def.schema:
                if col not in existing.columns:
                    existing[col] = None

            # 丢弃新数据中 PK 列为空的行（无效数据）
            pk = schema_def.primary_key
            if pk is not None:
                pk_cols = [pk] if isinstance(pk, str) else list(pk)
                data_pk_cols = [c for c in pk_cols if c in data.columns]
                if data_pk_cols:
                    before = len(data)
                    data = data.dropna(subset=data_pk_cols)
                    if len(data) < before:
                        logger.warning(
                            "Dropped %d rows with null PK in table=%s partition=%s",
                            before - len(data),
                            table,
                            partition_value,
                        )

            # 检测额外列：schema 外列不再静默丢弃，保留后写入
            schema_cols = set(schema_def.schema.keys())
            extra_cols_new = [c for c in data.columns if c not in schema_cols]
            if extra_cols_new:
                logger.warning(
                    "Table %s partition %s: data has %d extra column(s) not in schema: %s",
                    table, partition_value, len(extra_cols_new), extra_cols_new[:10],
                )
            extra_cols_existing = [c for c in existing.columns if c not in schema_cols]
            if extra_cols_existing:
                logger.info(
                    "Table %s partition %s: existing data has %d extra column(s) not in schema: %s",
                    table, partition_value, len(extra_cols_existing), extra_cols_existing[:10],
                )
            # 不裁剪到 schema 列，保留所有列进行 merge，由 normalize_for_storage(preserve_extra=True) 处理

            # Fix: align date column type before concat to prevent parquet schema corruption
            if "date" in existing.columns and "date" in data.columns:
                if existing["date"].dtype != data["date"].dtype:
                    if pd.api.types.is_string_dtype(data["date"].dtype):
                        data["date"] = pd.to_datetime(data["date"])
                    elif pd.api.types.is_string_dtype(existing["date"].dtype):
                        existing["date"] = pd.to_datetime(existing["date"])

            use_coalesce = (
                merge_policy == "column_coalesce" and pk is not None and not existing.empty
            )
            if use_coalesce:
                pk_cols = [pk] if isinstance(pk, str) else list(pk)
                pk_cols_present = [
                    c for c in pk_cols if c in existing.columns and c in data.columns
                ]
                if pk_cols_present:
                    for frame in (existing, data):
                        for col in pk_cols_present:
                            frame[col] = frame[col].replace("__NULL__", pd.NA)
                    existing = existing.dropna(subset=pk_cols_present)
                    data = data.dropna(subset=pk_cols_present)
                    merged = _coalesce_merge(existing, data, pk_cols_present)
                else:
                    use_coalesce = False

            if not use_coalesce:
                merged = pd.concat([existing, data], ignore_index=True)

                # 去重前：兼容旧的 __NULL__ 哨兵并清理 NaN PK
                if pk is not None:
                    pk_cols = [pk] if isinstance(pk, str) else list(pk)
                    pk_cols_present = [c for c in pk_cols if c in merged.columns]
                    if pk_cols_present:
                        for col in pk_cols_present:
                            merged[col] = merged[col].replace("__NULL__", pd.NA)
                        merged = merged.dropna(subset=pk_cols_present)
                    merged = merged.drop_duplicates(subset=pk_cols_present, keep="last")

            # 行数护栏：对比的是本次写入后的最终行数（merge 完成后），不是
            # 本次新到的增量行数——单 symbol/小范围的合法增量更新 merge 后
            # 该分区仍是全量，不会误报；只有"这个分区本该有整片数据、却只
            # 拿到一小部分"（2026-07-25 事故模式）才会命中。
            #
            # 基线路径相对 self.base_dir 派生（不是硬编码全局 TEMP_AUDIT_DIR）：
            # 生产环境 base_dir=data_cache/market_data，派生结果与
            # TEMP_AUDIT_DIR 重合；测试用 StoreManager(tmp_path, ...) 时会
            # 自然落在 tmp_path 的兄弟目录下，不会写脏真实仓库的 data_cache/
            # 也不会污染真实表（如 stock_daily）的行数基线。
            enforce_row_count_guard(
                len(merged),
                table,
                partition=partition_value,
                baseline_path=self.base_dir.parent / "temp" / "audit" / "row_count_baselines.json",
            )

            self._staging_commit(
                table, merged, schema_def,
                partition_value=partition_value,
            )
            total = len(merged)

        # Post-write validation for upsert
        if total > 0:
            schema_def2 = self._get_table_meta(table)
            pk2 = schema_def2.primary_key

            # 1. PK column null check
            if pk2 is not None:
                pk_cols2 = [pk2] if isinstance(pk2, str) else list(pk2)
                for col in pk_cols2:
                    if col in merged.columns and merged[col].isna().sum() > 0:
                        logger.error(
                            "Post-upsert: PK column '%s' has %d nulls in table=%s partition=%s",
                            col, merged[col].isna().sum(), table, partition_value,
                        )

            # 2. Symbol count vs expected (warn if <50% of all symbols)
            if "symbol" in merged.columns and schema_def2 is not None:
                schema_freq = getattr(schema_def2, "frequency", "daily")
                if schema_freq == "daily":
                    actual_count = merged["symbol"].nunique() if "symbol" in merged.columns else total
                    try:
                        from qdata.core.config import ALL_SYMBOLS_FILE
                        if ALL_SYMBOLS_FILE.exists():
                            expected = len(ALL_SYMBOLS_FILE.read_text().strip().splitlines())
                            if actual_count < expected * 0.5:
                                logger.warning(
                                    "Post-upsert: table=%s partition=%s has %d unique symbols "
                                    "(expected ~%d, only %.0f%% coverage)",
                                    table, partition_value, actual_count, expected,
                                    actual_count / expected * 100,
                                )
                    except Exception:
                        pass

            # 3. Critical column null ratio check
            _CRITICAL_COLS = {"close", "volume", "amount", "pe_ratio", "pb_ratio", "turnover_rate", "market_cap"}
            for col in _CRITICAL_COLS:
                if col in merged.columns:
                    null_ratio = merged[col].isna().sum() / max(len(merged), 1)
                    if null_ratio > 0.8:
                        logger.warning(
                            "Post-upsert: column '%s' is %.0f%% null in table=%s partition=%s "
                            "(threshold: 80%%)",
                            col, null_ratio * 100, table, partition_value,
                        )

            # 4. Date consistency check for daily tables
            if partition_value and schema_def2 is not None:
                schema_freq = getattr(schema_def2, "frequency", "daily")
                if schema_freq == "daily" and "date" in merged.columns:
                    dates_in_data = merged["date"].dropna().unique()
                    if len(dates_in_data) > 0:
                        try:
                            date_strs = {
                                pd.Timestamp(d).strftime("%Y-%m-%d")
                                for d in dates_in_data
                            }
                            stray = date_strs - {str(partition_value)}
                            if stray:
                                logger.warning(
                                    "Post-upsert: table=%s partition=%s contains rows "
                                    "with mismatched dates: %s",
                                    table, partition_value, sorted(stray)[:5],
                                )
                        except (ValueError, TypeError):
                            pass  # non-coercible date values; skip check

        self._invalidate_cache(table)
        logger.info(
            "Upsert %d rows to table=%s partition=%s", total, table, partition_value
        )
        return total

    def upsert_write_meta(self, table: str, data: pd.DataFrame) -> int:
        """原子 upsert 非分区表：读全表 → 拼新数据 → 去重 → 写回。全流程在锁内。

        Returns:
            写入的行数
        """
        return self._upsert_write_meta(table, data)

    def _upsert_write_meta(self, table: str, data: pd.DataFrame) -> int:
        if data is None or data.empty:
            return 0
        schema_def = self._get_table_meta(table)

        enforce_quality_gate(
            data,
            table,
            schema=schema_def.schema,
            primary_key=schema_def.primary_key,
        )

        lock_key = f"{table}_meta"
        lock_path = self._partition.lock_path(lock_key)
        with FileLock(lock_path, timeout=FILE_LOCK_TIMEOUT, allowed_base=self.base_dir):
            existing = self.read(table)
            for col in schema_def.schema:
                if col not in data.columns:
                    data[col] = None
                if col not in existing.columns:
                    existing[col] = None

            # 检测额外列并保留
            schema_cols = set(schema_def.schema.keys())
            extra_cols_new = [c for c in data.columns if c not in schema_cols]
            if extra_cols_new:
                logger.warning(
                    "Table %s: data has %d extra column(s) not in schema: %s",
                    table, len(extra_cols_new), extra_cols_new[:10],
                )
            extra_cols_existing = [c for c in existing.columns if c not in schema_cols]
            if extra_cols_existing:
                logger.info(
                    "Table %s: existing data has %d extra column(s) not in schema: %s",
                    table, len(extra_cols_existing), extra_cols_existing[:10],
                )
            # 不裁剪到 schema 列，保留所有列进行 merge

            # 丢弃新数据中 PK 列为空的行（无效数据）
            pk = schema_def.primary_key
            if pk is not None:
                pk_cols = [pk] if isinstance(pk, str) else list(pk)
                data_pk_cols = [c for c in pk_cols if c in data.columns]
                if data_pk_cols:
                    before = len(data)
                    data = data.dropna(subset=data_pk_cols)
                    if len(data) < before:
                        logger.warning(
                            "Dropped %d rows with null PK in table=%s",
                            before - len(data),
                            table,
                        )

            merged = pd.concat([existing, data], ignore_index=True)

            # 去重前：兼容旧的 __NULL__ 哨兵并清理 NaN PK
            if pk is not None:
                pk_cols = [pk] if isinstance(pk, str) else list(pk)
                pk_cols_present = [c for c in pk_cols if c in merged.columns]
                if pk_cols_present:
                    for col in pk_cols_present:
                        merged[col] = merged[col].replace("__NULL__", pd.NA)
                    merged = merged.dropna(subset=pk_cols_present)
                merged = merged.drop_duplicates(subset=pk_cols_present, keep="last")

            self._staging_commit(
                table, merged, schema_def,
                is_meta=True,
            )
            total = len(merged)

        self._invalidate_cache(table)
        logger.info("Upsert meta %d rows to table=%s", total, table)
        return total

    def _staging_commit(
        self,
        table: str,
        data: pd.DataFrame,
        schema_def,
        partition_value: str | None = None,
        is_meta: bool = False,
    ) -> Path:
        """Write data to staging temp dir → validate → atomic commit to final dir.

        实现"先下载到临时目录，校验通过再复制到正式目录"的模式。
        旧正式数据仅在验证通过后才会被替换。

        Args:
            table: 表名.
            data: 待写入的 DataFrame（已合并/去重）.
            schema_def: 注册的 TableSchema.
            partition_value: 分区值，如 "2026-07-28"，meta 表传 None.
            is_meta: True 表示 meta 表（非分区表）.

        Returns:
            最终写入路径.

        Raises:
            RuntimeError: 暂存文件损坏不可读.
            DataQualityError: 严格模式下存在 CRITICAL 质量问题.
        """
        if schema_def is None:
            raise ValueError(f"Unknown table: {table}")

        # 1. Write to staging temp directory
        staging_writer = AtomicWriter(TEMP_STAGING_DIR, strict_level="none")
        if is_meta:
            staging_path = staging_writer.write_meta(
                table=table,
                data=data,
                schema=schema_def.schema,
                primary_key=schema_def.primary_key,
                storage_layer=schema_def.storage_layer,
            )
        else:
            staging_path = staging_writer.write(
                table=table,
                storage_layer=schema_def.storage_layer,
                data=data,
                partition_by=schema_def.partition_by,
                partition_value=partition_value,
                schema=schema_def.schema,
                primary_key=schema_def.primary_key,
                preserve_extra=True,
            )

        # 2. Read back and validate the staged file
        try:
            staged_df = pd.read_parquet(staging_path)
        except Exception as e:
            staging_path.unlink(missing_ok=True)
            raise RuntimeError(
                f"Staged file for table={table} partition={partition_value} "
                f"is corrupt/unreadable: {e}"
            ) from e

        enforce_quality_gate(
            staged_df,
            table,
            schema=schema_def.schema,
            primary_key=schema_def.primary_key,
            partition=partition_value,
        )

        # 3. Commit to final location: clean old files → atomic rename
        if is_meta:
            final_dir = self.base_dir / (schema_def.storage_layer or "meta") / table
        else:
            final_dir = self._partition.raw_partition_path(
                table,
                schema_def.storage_layer,
                schema_def.partition_by,
                partition_value,
            )

        self._partition.ensure_dir(final_dir)

        # Remove old .parquet files in final directory (preserve other files)
        for old_file in final_dir.glob("*.parquet"):
            old_file.unlink(missing_ok=True)

        # Atomic rename: staging → final (same filesystem, rename is atomic)
        final_path = final_dir / "data.parquet"
        os.replace(str(staging_path), str(final_path))
        logger.debug(
            "Committed staging → final: table=%s partition=%s meta=%s",
            table, partition_value, is_meta,
        )

        return final_path

    # ====== Read ======

    def read(
        self,
        table: str,
        where: dict[str, Any] | None = None,
        columns: list[str] | None = None,
        order_by: list[str] | None = None,
        limit: int | None = None,
        partition_value: str | None = None,
    ) -> pd.DataFrame:
        schema_def = self._get_table_meta(table)
        if schema_def is None:
            raise ValueError(f"Unknown table: {table}")

        cache_key = self._make_cache_key(table, where, columns, order_by, limit)
        cached = self._cache.get(cache_key)
        if cached is not None:
            logger.debug("Cache hit for table=%s", table)
            return (
                cached.copy()
                if isinstance(cached, pd.DataFrame)
                else pd.DataFrame(cached)
            )

        df = self._engine.query(
            table=table,
            storage_layer=schema_def.storage_layer,
            partition_by=schema_def.partition_by,
            partition_value=partition_value,
            where=where,
            columns=columns,
            order_by=order_by,
            limit=limit,
        )

        # 读侧 schema 对齐：补分区键列 + 类型强转
        df = self._align_read_schema(df, schema_def, where)

        if df is not None and not df.empty:
            self._cache.put(cache_key, df.copy())
        return df if df is not None else pd.DataFrame()

    def query(
        self,
        table: str,
        where: dict[str, Any] | None = None,
        columns: list[str] | None = None,
        order_by: list[str] | None = None,
        limit: int | None = None,
    ) -> pd.DataFrame:
        return self.read(
            table, where=where, columns=columns, order_by=order_by, limit=limit
        )

    def distinct(
        self, table: str, column: str, partition_value: str | None = None
    ) -> list[str]:
        """获取表中某列的去重值列表（用于校验 symbol 完整性）。"""
        schema_def = self._get_table_meta(table)
        if schema_def is None:
            raise ValueError(f"Unknown table: {table}")
        return self._engine.distinct(
            table=table,
            storage_layer=schema_def.storage_layer,
            column=column,
            partition_by=schema_def.partition_by,
            partition_value=partition_value,
        )

    # ====== Existence ======

    def has_partition(self, table: str, partition_value: str) -> bool:
        schema_def = self._get_table_meta(table)
        if schema_def is None:
            return False
        files = self._partition.list_partition_files(
            table, schema_def.storage_layer, schema_def.partition_by, partition_value
        )
        return len(files) > 0

    def exists(self, table: str, where: dict[str, Any] | None = None) -> bool:
        schema_def = self._get_table_meta(table)
        if schema_def is None:
            return False
        return self._engine.exists(
            table,
            schema_def.storage_layer,
            partition_by=schema_def.partition_by,
            where=where,
        )

    # ====== Metadata & TTL ======

    def latest_partition_value(self, table: str) -> str | None:
        schema_def = self._get_table_meta(table)
        values = self._partition.list_all_partitions(
            table, schema_def.storage_layer, schema_def.partition_by
        )
        return values[-1] if values else None

    def list_partition_values(self, table: str) -> list[str]:
        """列出表的所有分区值。"""
        schema_def = self._get_table_meta(table)
        if schema_def is None or not schema_def.partition_by:
            return []
        return self._partition.list_all_partitions(
            table, schema_def.storage_layer, schema_def.partition_by
        )

    def last_modified(self, table: str) -> float | None:
        schema_def = self._get_table_meta(table)
        files = self._partition.list_partition_files(
            table, schema_def.storage_layer, None
        )
        if not files:
            return None
        return max(f.stat().st_mtime for f in files)

    def partition_modified_time(self, table: str, partition_value: str) -> float | None:
        schema_def = self._get_table_meta(table)
        return self._partition.partition_modified_time(
            table,
            schema_def.storage_layer,
            schema_def.partition_by,
            partition_value,
        )

    # ====== Stats ======

    def table_info(self, table: str) -> dict:
        schema_def = self._get_table_meta(table)
        if schema_def is None:
            return {"name": table, "error": "unknown_table"}
        partitions = self._partition.list_all_partitions(
            table, schema_def.storage_layer, schema_def.partition_by
        )
        total_files = 0
        total_size = 0
        for pv in partitions:
            files = self._partition.list_partition_files(
                table, schema_def.storage_layer, schema_def.partition_by, pv
            )
            total_files += len(files)
            total_size += sum(f.stat().st_size for f in files)
        return {
            "name": table,
            "partitions": len(partitions),
            "files": total_files,
            "size_bytes": total_size,
            "size_mb": round(total_size / (1024 * 1024), 2),
        }

    def list_partitions(self, table: str) -> list[str]:
        """Return all partition values for a partitioned table."""
        schema_def = self._get_table_meta(table)
        if schema_def is None or schema_def.partition_by is None:
            return []
        return self._partition.list_all_partitions(
            table, schema_def.storage_layer, schema_def.partition_by
        )

    def ensure_schema(self, table: str, dry_run: bool = False) -> dict:
        """Ensure all partitions of a table have the full schema.

        Scans each partition, detects missing schema columns,
        and adds them (as NA) to normalize the data.

        Args:
            table: Table name registered in the schema registry.
            dry_run: If True, only reports what would be fixed.

        Returns:
            dict with keys: table, total_partitions, fixed_partitions,
            skipped_partitions, details, dry_run
        """
        import pyarrow.parquet as pq

        schema_def = self._get_table_meta(table)
        partition_by = schema_def.partition_by

        if partition_by is None:
            return {
                "table": table,
                "total_partitions": 0,
                "fixed_partitions": 0,
                "skipped_partitions": 0,
                "error": "non-partitioned table; use upsert_write_meta to normalize",
                "dry_run": dry_run,
            }

        partition_values = self._partition.list_all_partitions(
            table, schema_def.storage_layer, partition_by
        )

        fixed = []
        skipped = 0

        for pv in partition_values:
            files = self._partition.list_partition_files(
                table, schema_def.storage_layer, partition_by, pv
            )
            if not files:
                continue

            pf = pq.ParquetFile(files[0])
            col_set = set(pf.schema_arrow.names)

            missing = [c for c in schema_def.schema if c not in col_set]
            if not missing:
                skipped += 1
                continue

            fixed.append({"partition": pv, "missing_columns": missing})

            if not dry_run:
                df = self.read(table, where={partition_by: pv}, partition_value=pv)
                for col in missing:
                    df[col] = pd.NA
                self._writer.write(
                    table=table,
                    storage_layer=schema_def.storage_layer,
                    data=df,
                    partition_by=partition_by,
                    partition_value=pv,
                    schema=schema_def.schema,
                    primary_key=schema_def.primary_key,
                    skip_validation=True,
                    preserve_extra=True,
                )
                self._invalidate_cache(table)

        return {
            "table": table,
            "total_partitions": len(partition_values),
            "fixed_partitions": len(fixed),
            "skipped_partitions": skipped,
            "details": fixed,
            "dry_run": dry_run,
        }

    def list_tables(self) -> list[str]:
        if self._table_registry:
            return sorted(self._table_registry.list_all().keys())
        return []

    # ====== Cache ======

    def _make_cache_key(
        self,
        table: str,
        where: dict | None,
        columns: list[str] | None,
        order_by: list[str] | None,
        limit: int | None,
    ) -> str:
        raw = json.dumps(
            {
                "table": table,
                "where": where,
                "columns": columns,
                "order_by": order_by,
                "limit": limit,
            },
            sort_keys=True,
            default=str,
        )
        h = hashlib.md5(raw.encode()).hexdigest()[:16]
        return f"{CACHE_KEY_VERSION}:{table}:{h}"

    def _invalidate_cache(self, table: str):
        prefix = f"{CACHE_KEY_VERSION}:{table}:"
        count = self._cache.invalidate_prefix(prefix)
        logger.debug("Invalidated %d memory cache entries for table=%s", count, table)

    def clear_cache(self):
        self._cache.invalidate()
        logger.info("Cleared all memory cache")


    def _align_read_schema(
        self,
        df: pd.DataFrame,
        schema_def,
        where: dict[str, Any] | None = None,
    ) -> pd.DataFrame:
        """读侧 schema 对齐：补缺失的分区键列 + 按注册类型强转。

        修复 23 张表跨分区 schema 不一致导致的 KeyError / NaN 扩散 /
        dtype 隐式转换问题。
        """
        if df is None or df.empty:
            return df if df is not None else pd.DataFrame()

        schema = schema_def.schema
        partition_by = schema_def.partition_by

        # 注入缺失的分区键列
        if partition_by and where and partition_by not in df.columns:
            val = where.get(partition_by)
            if isinstance(val, str):
                df[partition_by] = val

        # 注入注册 schema 中磁盘缺失的列；缺失时先尝试读侧别名（MC-021，
        # 如 stock_valuation.pb_ratio 可从磁盘上的 pb 列恢复）
        from ..field_mapping import VALUATION_FIELD_ALIASES

        for col in schema:
            if col not in df.columns and col != partition_by:
                alias_hit = next(
                    (a for a in VALUATION_FIELD_ALIASES.get(col, ()) if a in df.columns),
                    None,
                )
                df[col] = df[alias_hit] if alias_hit is not None else np.nan

        # 类型强转
        for col, dtype_str in schema.items():
            if col in df.columns:
                try:
                    df[col] = _cast_column(df[col], dtype_str)
                except Exception:
                    logger.debug(
                        "Schema cast failed: table=%s col=%s dtype=%s",
                        schema_def.name, col, dtype_str,
                    )

        return df

    def _get_table_meta(self, table):
        if self._table_registry:
            meta = self._table_registry.get_or_none(table)
            if meta:
                return meta
        raise ValueError(
            f"Unknown table: {table}. Provide table_registry to StoreManager."
        )


__all__ = ["StoreManager"]
