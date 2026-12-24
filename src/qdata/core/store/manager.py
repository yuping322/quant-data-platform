"""StoreManager - simplified orchestration layer for Parquet storage."""

from __future__ import annotations

import errno
import hashlib
import json
import logging
import os
import shutil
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
from .validator import deduplicate_by_key

logger = logging.getLogger(__name__)

CACHE_KEY_VERSION = "sv2"


_DTYPE_MAP: dict[str, type | str] = {
    "string": str,
    "float64": np.float64,
    "int64": np.int64,
    "date": "datetime64[ns]",
    "bool": bool,
}


def _align_pk_dtypes(
    existing: pd.DataFrame,
    data: pd.DataFrame,
    pk: str | list[str] | None,
    schema: dict[str, str],
) -> None:
    """就地对齐主键列在 existing / data 两侧的 dtype。

    merge 要求连接键两侧类型一致。fetcher 普遍把日期列写成
    `.strftime("%Y-%m-%d")` 字符串，而从 parquet 读回来是 datetime64——
    第二次往同一分区写就会
    ``ValueError: You are trying to merge on datetime64[us] and str columns``。

    schema 里声明为 date 的列统一转 datetime，其余统一转 str。
    """
    if pk is None:
        return
    pk_cols = [pk] if isinstance(pk, str) else list(pk)
    for col in pk_cols:
        if col not in existing.columns or col not in data.columns:
            continue
        if existing[col].dtype == data[col].dtype:
            continue
        if _DTYPE_MAP.get(schema.get(col, "")) == "datetime64[ns]":
            existing[col] = pd.to_datetime(existing[col], errors="coerce")
            data[col] = pd.to_datetime(data[col], errors="coerce")
        else:
            existing[col] = existing[col].astype(str)
            data[col] = data[col].astype(str)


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
    ex_null_mask = existing[pk_cols].isna().any(axis=1)
    dt_null_mask = data[pk_cols].isna().any(axis=1)
    ex_valid = existing.loc[~ex_null_mask].drop_duplicates(subset=pk_cols, keep="last")
    dt_valid = data.loc[~dt_null_mask].drop_duplicates(subset=pk_cols, keep="last")

    overlap_cols = [
        c for c in data.columns if c in existing.columns and c not in pk_cols
    ]
    merged = ex_valid.merge(dt_valid, on=pk_cols, how="outer", suffixes=("", "__cw_new"))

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

    if ex_null_mask.any() or dt_null_mask.any():
        null_parts = [
            f for f in (existing.loc[ex_null_mask], data.loc[dt_null_mask]) if not f.empty
        ]
        if null_parts:
            null_merged = pd.concat(null_parts, ignore_index=True).drop_duplicates(
                keep="last"
            )
            merged = pd.concat([merged, null_merged], ignore_index=True)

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
    def __init__(
        self,
        base_dir: str | Path,
        table_registry=None,
        layout: str | None = None,
    ):
        self.base_dir = Path(base_dir)
        self._table_registry = table_registry
        self._partition = PartitionManager(self.base_dir, layout=layout)
        self._layout = self._partition.layout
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

        if (
            self._layout == "coarse"
            and schema_def.partition_by is not None
            and partition_value is not None
        ):
            bucket_path = self._partition.resolve_coarse_bucket_path(
                table,
                schema_def.storage_layer,
                schema_def.partition_by,
                partition_value,
            )
            lock_key = f"{table}_{bucket_path.stem}"
        else:
            lock_key = f"{table}_{partition_value or 'all'}"
        with self._lock_for(lock_key):
            file_path = self._staging_commit(
                table,
                data,
                schema_def,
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
                            col,
                            null_count,
                            table,
                            partition_value,
                        )

        self._invalidate_cache(table)
        logger.info(
            "Wrote %d rows to table=%s partition=%s", len(data), table, partition_value
        )
        return file_path

    def write_meta(self, table: str, data: pd.DataFrame) -> Path:
        schema_def = self._get_table_meta(table)
        lock_key = f"{table}_meta"
        with self._lock_for(lock_key):
            if schema_def is None:
                enforce_quality_gate(data, table)
                file_path = self._writer.write_meta(
                    table=table,
                    data=data,
                    schema=None,
                    primary_key=None,
                    storage_layer="meta",
                )
            else:
                file_path = self._staging_commit(
                    table,
                    data,
                    schema_def,
                    is_meta=True,
                )
        self._invalidate_cache(table)
        return file_path


    def _is_external_mount(self) -> bool:
        """Return True if base_dir is an externally mounted MARKET_DATA_DIR outside CACHE_DIR."""
        try:
            from qdata.core.config import CACHE_DIR, get_env

            override = (
                os.getenv("QDATA_MARKET_DATA_DIR", "").strip()
                or os.getenv("ANALYSIS_V2_MARKET_DATA_DIR", "").strip()
                or str(get_env("MARKET_DATA_DIR", "")).strip()
            )
            if not override:
                return False
            base_res = self.base_dir.resolve()
            if base_res != Path(override).expanduser().resolve():
                return False
            try:
                base_res.relative_to(CACHE_DIR.resolve())
                return False
            except ValueError:
                return True
        except Exception:
            return False

    def _runtime_lock_base(self) -> Path:
        """Keep file locks on local filesystem when base_dir points to an external/cloud mount."""
        if self._is_external_mount():
            from qdata.core.config import CACHE_DIR

            return CACHE_DIR / "temp"
        return self.base_dir

    def _lock_for(self, lock_key: str) -> FileLock:
        lock_base = self._runtime_lock_base()
        lock_path = lock_base / "_locks" / f"{lock_key}.lock"
        return FileLock(lock_path, timeout=FILE_LOCK_TIMEOUT, allowed_base=lock_base)

    def _runtime_audit_dir(self) -> Path:
        """Keep audit baselines on local filesystem when base_dir points to an external/cloud mount."""
        if self._is_external_mount():
            from qdata.core.config import CACHE_DIR

            return CACHE_DIR / "temp" / "audit"
        return self.base_dir.parent / "temp" / "audit"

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

        if self._layout == "coarse" and partition_col is not None:
            bucket_path = self._partition.resolve_coarse_bucket_path(
                table,
                schema_def.storage_layer,
                partition_col,
                partition_value,
            )
            lock_key = f"{table}_{bucket_path.stem}"
        else:
            lock_key = f"{table}_{partition_value}"
        total = 0
        with self._lock_for(lock_key):
            existing = self.read(
                table,
                where={partition_col: partition_value},
                partition_value=partition_value,
            )
            for col in schema_def.schema:
                if col not in existing.columns:
                    existing[col] = None

            # 丢弃新数据中非可空 PK 列为空的行（无效数据；声明在 nullable_pk_cols 的列允许为空，如 dividend.ex_date）
            pk = schema_def.primary_key
            nullable_pk = set(getattr(schema_def, "nullable_pk_cols", ()) or ())
            if pk is not None:
                pk_cols = [pk] if isinstance(pk, str) else list(pk)
                data_pk_cols = [
                    c for c in pk_cols if c in data.columns and c not in nullable_pk
                ]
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
                    table,
                    partition_value,
                    len(extra_cols_new),
                    extra_cols_new[:10],
                )
            extra_cols_existing = [c for c in existing.columns if c not in schema_cols]
            if extra_cols_existing:
                logger.info(
                    "Table %s partition %s: existing data has %d extra column(s) not in schema: %s",
                    table,
                    partition_value,
                    len(extra_cols_existing),
                    extra_cols_existing[:10],
                )
            # 不裁剪到 schema 列，保留所有列进行 merge，由 normalize_for_storage(preserve_extra=True) 处理

            # 对齐**每一个主键列**的 dtype，不只是名叫 "date" 的那一列。
            #
            # 这里原来只特判了 `date`（注释写的是 "prevent parquet schema
            # corruption"），但同一类问题对任何 date 型主键列都成立：fetcher
            # 普遍用 `.strftime("%Y-%m-%d")` 写字符串，落盘之后读回来是
            # datetime64，第二次往同一分区写就炸在 merge 上。
            #
            # 实测（2026-08-14）：`trading_calendar` 主键是
            # ["date", "fetch_date"]，同一天重跑一次 sync ——
            #   ValueError: You are trying to merge on datetime64[us] and str
            #   columns for key 'fetch_date'
            # `date` 被上面那行救了，`fetch_date` 没人管。**同一天重复同步任何
            # 以 date 型列做分区键的表都会踩到**，不是日历独有。
            _align_pk_dtypes(existing, data, pk, schema_def.schema)

            use_coalesce = (
                merge_policy == "column_coalesce"
                and pk is not None
                and not existing.empty
            )
            if use_coalesce:
                pk_cols = [pk] if isinstance(pk, str) else list(pk)
                pk_cols_present = [
                    c for c in pk_cols if c in existing.columns and c in data.columns
                ]
                if pk_cols_present:
                    for frame in (existing, data):
                        for col in pk_cols_present:
                            if pd.api.types.is_string_dtype(frame[col].dtype) or frame[col].dtype == object:
                                frame[col] = frame[col].replace("__NULL__", pd.NA)
                    req_pk = [c for c in pk_cols_present if c not in nullable_pk]
                    if req_pk:
                        existing = existing.dropna(subset=req_pk)
                        data = data.dropna(subset=req_pk)
                    merged = _coalesce_merge(existing, data, pk_cols_present)
                else:
                    use_coalesce = False

            if not use_coalesce:
                # Align date column dtype before concat to prevent parquet schema drift
                if "date" in existing.columns and "date" in data.columns:
                    if existing["date"].dtype != data["date"].dtype:
                        if pd.api.types.is_string_dtype(data["date"].dtype):
                            data = data.copy()
                            data["date"] = pd.to_datetime(data["date"])
                        elif pd.api.types.is_string_dtype(existing["date"].dtype):
                            existing = existing.copy()
                            existing["date"] = pd.to_datetime(existing["date"])
                if existing.empty:
                    merged = data.copy()
                elif data.empty:
                    merged = existing.copy()
                else:
                    merged = pd.concat([existing, data], ignore_index=True)

                # 去重前：兼容旧的 __NULL__ 哨兵并清理 NaN PK
                if pk is not None:
                    pk_cols = [pk] if isinstance(pk, str) else list(pk)
                    pk_cols_present = [c for c in pk_cols if c in merged.columns]
                    if pk_cols_present:
                        for col in pk_cols_present:
                            if pd.api.types.is_string_dtype(merged[col].dtype) or merged[col].dtype == object:
                                merged[col] = merged[col].replace("__NULL__", pd.NA)
                        req_pk = [c for c in pk_cols_present if c not in nullable_pk]
                        if req_pk:
                            merged = merged.dropna(subset=req_pk)
                    merged = deduplicate_by_key(merged, pk_cols_present, keep="last")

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
                baseline_path=self._runtime_audit_dir() / "row_count_baselines.json",
            )

            self._staging_commit(
                table,
                merged,
                schema_def,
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
                            col,
                            merged[col].isna().sum(),
                            table,
                            partition_value,
                        )

            # 2. Symbol count vs expected (warn if <50% of all symbols)
            if "symbol" in merged.columns and schema_def2 is not None:
                schema_freq = getattr(schema_def2, "frequency", "daily")
                if schema_freq == "daily":
                    actual_count = (
                        merged["symbol"].nunique()
                        if "symbol" in merged.columns
                        else total
                    )
                    try:
                        from qdata.core.config import ALL_SYMBOLS_FILE

                        if ALL_SYMBOLS_FILE.exists():
                            expected = len(
                                ALL_SYMBOLS_FILE.read_text().strip().splitlines()
                            )
                            if actual_count < expected * 0.5:
                                logger.warning(
                                    "Post-upsert: table=%s partition=%s has %d unique symbols "
                                    "(expected ~%d, only %.0f%% coverage)",
                                    table,
                                    partition_value,
                                    actual_count,
                                    expected,
                                    actual_count / expected * 100,
                                )
                    except Exception:
                        pass

            # 3. Critical column null ratio check
            _CRITICAL_COLS = {
                "close",
                "volume",
                "amount",
                "pe_ratio",
                "pb_ratio",
                "turnover_rate",
                "market_cap",
            }
            for col in _CRITICAL_COLS:
                if col in merged.columns:
                    null_ratio = merged[col].isna().sum() / max(len(merged), 1)
                    if null_ratio > 0.8:
                        logger.warning(
                            "Post-upsert: column '%s' is %.0f%% null in table=%s partition=%s "
                            "(threshold: 80%%)",
                            col,
                            null_ratio * 100,
                            table,
                            partition_value,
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
                                    table,
                                    partition_value,
                                    sorted(stray)[:5],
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

        data = data.copy()
        lock_key = f"{table}_meta"
        with self._lock_for(lock_key):
            existing = self._engine.query(
                table=table,
                storage_layer=schema_def.storage_layer,
                partition_by=schema_def.partition_by,
            )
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
                    table,
                    len(extra_cols_new),
                    extra_cols_new[:10],
                )
            extra_cols_existing = [c for c in existing.columns if c not in schema_cols]
            if extra_cols_existing:
                logger.info(
                    "Table %s: existing data has %d extra column(s) not in schema: %s",
                    table,
                    len(extra_cols_existing),
                    extra_cols_existing[:10],
                )
            # 不裁剪到 schema 列，保留所有列进行 merge

            # 丢弃新数据中非可空 PK 列为空的行（无效数据；声明在 nullable_pk_cols 的列允许为空，如 dividend.ex_date）
            pk = schema_def.primary_key
            nullable_pk = set(getattr(schema_def, "nullable_pk_cols", ()) or ())
            if pk is not None:
                pk_cols = [pk] if isinstance(pk, str) else list(pk)
                data_pk_cols = [
                    c for c in pk_cols if c in data.columns and c not in nullable_pk
                ]
                if data_pk_cols:
                    before = len(data)
                    data = data.dropna(subset=data_pk_cols)
                    if len(data) < before:
                        logger.warning(
                            "Dropped %d rows with null PK in table=%s",
                            before - len(data),
                            table,
                        )

            if not existing.empty and not data.empty:
                _align_pk_dtypes(existing, data, pk, schema_def.schema)
            if existing.empty:
                merged = data.copy()
            elif data.empty:
                merged = existing.copy()
            else:
                merged = pd.concat([existing, data], ignore_index=True)

            # 去重前：兼容旧的 __NULL__ 哨兵并清理 NaN PK
            if pk is not None:
                pk_cols = [pk] if isinstance(pk, str) else list(pk)
                pk_cols_present = [c for c in pk_cols if c in merged.columns]
                if pk_cols_present:
                    for col in pk_cols_present:
                        if pd.api.types.is_string_dtype(merged[col].dtype) or merged[col].dtype == object:
                            merged[col] = merged[col].replace("__NULL__", pd.NA)
                    req_pk = [c for c in pk_cols_present if c not in nullable_pk]
                    if req_pk:
                        merged = merged.dropna(subset=req_pk)
                merged = deduplicate_by_key(merged, pk_cols_present, keep="last")

            self._staging_commit(
                table,
                merged,
                schema_def,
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

        use_coarse = (
            not is_meta
            and self._layout == "coarse"
            and schema_def.partition_by is not None
            and partition_value is not None
        )
        partition_col = schema_def.partition_by
        norm_pv = (
            self._partition._normalize_partition_value(
                partition_col, str(partition_value)
            )
            if use_coarse
            else partition_value
        )

        resolved_layer, resolved_loc, is_flat = self._partition.resolve_table_location(
            table, schema_def.storage_layer
        )
        commit_df = data
        bucket_filename = "data.parquet"
        resolved_bucket: Path | None = None
        if use_coarse:
            resolved_bucket = self._partition.resolve_coarse_bucket_path(
                table, schema_def.storage_layer, partition_col, norm_pv
            )
            bucket_filename = resolved_bucket.name
            commit_df = data.copy()
            # Ensure partition column is embedded with normalized value
            col_dtype = (schema_def.schema or {}).get(partition_col, "")
            if col_dtype in ("date", "datetime", "timestamp"):
                commit_df[partition_col] = pd.to_datetime(norm_pv)
            else:
                commit_df[partition_col] = str(norm_pv)

            # Merge with other dates already stored in the same coarse/flat/fallback bucket file
            existing_bucket = resolved_bucket
            if existing_bucket.exists():
                try:
                    prev_df = pd.read_parquet(existing_bucket)
                    if not prev_df.empty and partition_col in prev_df.columns:
                        prev_vals = prev_df[partition_col].map(
                            lambda v: (
                                v.strftime("%Y-%m-%d")
                                if hasattr(v, "strftime")
                                else self._partition._normalize_partition_value(
                                    partition_col, str(v)
                                )
                            )
                            if pd.notna(v)
                            else None
                        )
                        keep_prev = prev_df[prev_vals != norm_pv]
                        if not keep_prev.empty:
                            # Align partition_col dtype before concat
                            if pd.api.types.is_datetime64_any_dtype(
                                keep_prev[partition_col]
                            ) and not pd.api.types.is_datetime64_any_dtype(
                                commit_df[partition_col]
                            ):
                                commit_df[partition_col] = pd.to_datetime(
                                    commit_df[partition_col], errors="coerce"
                                )
                            elif not pd.api.types.is_datetime64_any_dtype(
                                keep_prev[partition_col]
                            ) and pd.api.types.is_datetime64_any_dtype(
                                commit_df[partition_col]
                            ):
                                keep_prev = keep_prev.copy()
                                keep_prev[partition_col] = pd.to_datetime(
                                    keep_prev[partition_col], errors="coerce"
                                )
                            # Drop all-NA columns from empty frames to avoid pandas concat FutureWarning
                            frames_to_cat = [
                                f for f in (keep_prev, commit_df) if not f.empty
                            ]
                            commit_df = pd.concat(frames_to_cat, ignore_index=True)
                except Exception as exc:
                    logger.warning(
                        "Failed to read existing coarse bucket %s; overwriting bucket: %s",
                        existing_bucket,
                        exc,
                    )

        # 1. Write to staging temp directory
        staging_writer = AtomicWriter(TEMP_STAGING_DIR, strict_level="none")
        if is_meta:
            staging_path = staging_writer.write_meta(
                table=table,
                data=commit_df,
                schema=schema_def.schema,
                primary_key=schema_def.primary_key,
                storage_layer=schema_def.storage_layer,
            )
        elif use_coarse:
            staging_path = staging_writer.write(
                table=table,
                storage_layer=schema_def.storage_layer,
                data=commit_df,
                partition_by=partition_col,
                partition_value=norm_pv,
                schema=schema_def.schema,
                primary_key=schema_def.primary_key,
                preserve_extra=True,
                keep_partition_col=True,
                target_filename=f".stage_{os.getpid()}_{bucket_filename}",
            )
        else:
            staging_path = staging_writer.write(
                table=table,
                storage_layer=schema_def.storage_layer,
                data=commit_df,
                partition_by=partition_col,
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

        staged_pk = schema_def.primary_key
        if staged_pk is not None and partition_col and not use_coarse:
            _pk_cols = [staged_pk] if isinstance(staged_pk, str) else list(staged_pk)
            _kept = [c for c in _pk_cols if c != partition_col]
            staged_pk = _kept or None

        enforce_quality_gate(
            staged_df,
            table,
            schema=schema_def.schema,
            primary_key=staged_pk,
            partition=partition_value,
        )

        # 3. Commit to final location: atomic rename
        if is_meta:
            if is_flat and resolved_loc is not None:
                final_dir = resolved_loc.parent
                final_name = resolved_loc.name
            elif resolved_loc is not None:
                from .parquet import is_valid_parquet_file

                existing_files = sorted(
                    f for f in resolved_loc.glob("*.parquet") if is_valid_parquet_file(f)
                )
                final_dir = resolved_loc
                final_name = (
                    existing_files[0].name if len(existing_files) == 1 else "data.parquet"
                )
            else:
                final_dir = self.base_dir / (schema_def.storage_layer or "meta") / table
                final_name = "data.parquet"
        elif use_coarse:
            assert resolved_bucket is not None
            final_dir = resolved_bucket.parent
            final_name = resolved_bucket.name
        else:
            final_dir = self._partition.raw_partition_path(
                table,
                resolved_layer,
                partition_col,
                partition_value,
            )
            final_name = "data.parquet"

        self._partition.ensure_dir(final_dir)

        # Remove old .parquet files in final directory ONLY for dedicated non-coarse table/partition dirs
        # (never unlink sibling flat files inside a shared layer directory such as macro/)
        if not use_coarse and not is_flat:
            for old_file in final_dir.glob("*.parquet"):
                if old_file.name != final_name:
                    old_file.unlink(missing_ok=True)

        # Atomic rename: staging → final (fallback to same-dir temp copy on EXDEV)
        final_path = final_dir / final_name
        try:
            os.replace(str(staging_path), str(final_path))
        except OSError as exc:
            if exc.errno != errno.EXDEV:
                raise
            tmp_final = final_dir / f".tmp.{os.getpid()}.{final_name}"
            shutil.copy2(str(staging_path), str(tmp_final))
            os.replace(str(tmp_final), str(final_path))
            staging_path.unlink(missing_ok=True)

        # Clean up legacy Hive directory for the same partition_value if we wrote coarse
        if use_coarse and not is_flat:
            legacy_dir = self._partition.raw_partition_path(
                table, resolved_layer, partition_col, norm_pv
            )
            if legacy_dir.exists() and legacy_dir != final_dir:
                self._partition.remove_dir(legacy_dir)

        logger.debug(
            "Committed staging → final: table=%s partition=%s meta=%s coarse=%s",
            table,
            partition_value,
            is_meta,
            use_coarse,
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

        cache_where = dict(where) if where else {}
        if partition_value is not None and schema_def.partition_by:
            cache_where.setdefault(schema_def.partition_by, str(partition_value))
        cache_key = self._make_cache_key(
            table, cache_where or None, columns, order_by, limit
        )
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
        df = self._align_read_schema(df, schema_def, where, columns=columns)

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
        # Fast path: legacy Hive directory (in primary or fallback layer)
        resolved_layer, _, _ = self._partition.resolve_table_location(
            table, schema_def.storage_layer
        )
        legacy_dir = self._partition.raw_partition_path(
            table, resolved_layer, schema_def.partition_by, partition_value
        )
        from .parquet import is_valid_parquet_file

        if legacy_dir.exists() and any(
            is_valid_parquet_file(f) for f in legacy_dir.glob("*.parquet")
        ):
            return True
        if schema_def.partition_by is None:
            return False
        # Coarse path: resolve candidate coarse/flat/fallback files and verify partition_value exists inside
        coarse_files = self._partition.list_coarse_partition_files(
            table, schema_def.storage_layer, schema_def.partition_by, partition_value
        )
        if not coarse_files:
            return False
        norm_val = self._partition._normalize_partition_value(
            schema_def.partition_by, str(partition_value)
        )
        return self._engine.exists(
            table,
            schema_def.storage_layer,
            partition_by=schema_def.partition_by,
            where={schema_def.partition_by: norm_val},
        )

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
        if schema_def is None:
            return None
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
        if schema_def is None:
            return None
        files = self._partition.list_partition_files(
            table, schema_def.storage_layer, schema_def.partition_by, None
        )
        if not files:
            return None
        return max(f.stat().st_mtime for f in files)

    def partition_modified_time(self, table: str, partition_value: str) -> float | None:
        schema_def = self._get_table_meta(table)
        if schema_def is None:
            return None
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
        unique_files: dict[Path, int] = {}
        for pv in partitions:
            files = self._partition.list_partition_files(
                table, schema_def.storage_layer, schema_def.partition_by, pv
            )
            for f in files:
                if f not in unique_files and f.exists():
                    unique_files[f] = f.stat().st_size
        if not unique_files:
            for f in self._partition.list_partition_files(
                table, schema_def.storage_layer, None
            ):
                if f not in unique_files and f.exists():
                    unique_files[f] = f.stat().st_size
        total_files = len(unique_files)
        total_size = sum(unique_files.values())
        return {
            "name": table,
            "partitions": len(partitions),
            "files": total_files,
            "size_bytes": total_size,
            "size_mb": round(total_size / (1024 * 1024), 2),
        }

    def compact_table(
        self,
        table: str,
        *,
        compression: str = "zstd",
        remove_legacy: bool = True,
    ) -> dict[str, Any]:
        """Compact legacy Hive daily/event/quarterly/meta partitions into coarse Parquet files.

        Reads all existing rows (legacy + coarse), writes coarse yearly/table Parquet files
        atomically with `compression`, verifies exact row-count parity, and only then removes
        legacy `partition_by=*` subdirectories.
        """
        schema_def = self._get_table_meta(table)
        if schema_def is None:
            raise ValueError(f"Unknown table: {table}")

        resolved_layer, resolved_loc, is_flat = self._partition.resolve_table_location(
            table, schema_def.storage_layer
        )
        if resolved_loc is None:
            return {"table": table, "skipped": True, "reason": "not_found"}
        if is_flat:
            return {
                "table": table,
                "storage_layer": resolved_layer,
                "before_files": 1,
                "after_files": 1,
                "skipped": True,
                "reason": "flat_file",
            }
        table_dir = resolved_loc

        from .parquet import is_valid_parquet_file

        before_files = [
            f for f in table_dir.rglob("*.parquet") if is_valid_parquet_file(f)
        ]
        if not before_files:
            return {"table": table, "skipped": True, "reason": "empty"}

        before_bytes = sum(f.stat().st_size for f in before_files)
        partition_col = schema_def.partition_by

        legacy_dirs = (
            [
                d
                for d in table_dir.iterdir()
                if d.is_dir() and d.name.startswith(f"{partition_col}=")
            ]
            if partition_col
            else []
        )

        # Read full table via DuckDB (merges legacy Hive + any existing coarse files)
        df = self.read(table)
        rows_before = len(df)
        if rows_before == 0:
            return {
                "table": table,
                "before_files": len(before_files),
                "after_files": len(before_files),
                "rows_before": 0,
                "rows_after": 0,
                "skipped": True,
                "reason": "zero_rows",
            }

        # Group into coarse buckets
        if partition_col and partition_col in df.columns:
            bucket_keys = df[partition_col].map(
                lambda v: self._partition.coarse_bucket_filename(
                    schema_def.storage_layer,
                    partition_col,
                    v.strftime("%Y-%m-%d") if hasattr(v, "strftime") else str(v),
                    table=table,
                )
                if pd.notna(v)
                else "data.parquet"
            )
        else:
            bucket_keys = pd.Series("data.parquet", index=df.index)

        written_paths: list[Path] = []
        for bucket_fname, grp in df.groupby(bucket_keys, sort=True):
            target_path = table_dir / str(bucket_fname)
            from .parquet import write_atomic_parquet

            write_atomic_parquet(
                grp.reset_index(drop=True),
                target_path,
                schema=schema_def.schema,
                compression=compression,
            )
            written_paths.append(target_path)

        # Verify written coarse files sum to exact rows_before BEFORE removing old files
        import pyarrow.parquet as pq

        rows_written = sum(pq.ParquetFile(p).metadata.num_rows for p in written_paths)
        if rows_written != rows_before:
            raise RuntimeError(
                f"Compaction row-count mismatch for {table}: "
                f"before={rows_before}, written={rows_written}"
            )

        if remove_legacy:
            for d in legacy_dirs:
                self._partition.remove_dir(d)
            written_set = {p.resolve() for p in written_paths}
            for old_cf in table_dir.glob("*.parquet"):
                if old_cf.resolve() not in written_set and not old_cf.name.endswith(".tmp"):
                    old_cf.unlink(missing_ok=True)

        self._invalidate_cache(table)
        self._engine._clear_path_cache()

        after_files = [
            f for f in table_dir.rglob("*.parquet") if is_valid_parquet_file(f)
        ]
        after_bytes = sum(f.stat().st_size for f in after_files)
        return {
            "table": table,
            "storage_layer": schema_def.storage_layer,
            "before_files": len(before_files),
            "after_files": len(after_files),
            "before_bytes": before_bytes,
            "after_bytes": after_bytes,
            "rows_before": rows_before,
            "rows_after": rows_written,
            "verified": True,
        }

    def compact_all(
        self,
        tables: list[str] | None = None,
        *,
        compression: str = "zstd",
        remove_legacy: bool = True,
    ) -> list[dict[str, Any]]:
        """Compact all registered (or specified) tables into coarse Parquet layout."""
        if tables is not None:
            target_tables = list(tables)
        elif hasattr(self._table_registry, "list_tables"):
            target_tables = sorted(self._table_registry.list_tables())
        elif hasattr(self._table_registry, "keys"):
            target_tables = sorted(self._table_registry.keys())
        else:
            target_tables = sorted(getattr(self._table_registry, "_tables", {}).keys())
        results = []
        for tbl in target_tables:
            results.append(
                self.compact_table(
                    tbl, compression=compression, remove_legacy=remove_legacy
                )
            )
        return results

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
                if self._layout == "coarse":
                    bucket_path = self._partition.resolve_coarse_bucket_path(
                        table, schema_def.storage_layer, partition_by, pv
                    )
                    lock_key = f"{table}_{bucket_path.stem}"
                else:
                    lock_key = f"{table}_{pv}"
                with self._lock_for(lock_key):
                    self._staging_commit(
                        table,
                        df,
                        schema_def,
                        partition_value=pv,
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
        self._engine._clear_path_cache()
        logger.debug("Invalidated %d memory cache entries for table=%s", count, table)

    def clear_cache(self):
        self._cache.invalidate()
        logger.info("Cleared all memory cache")

    def _align_read_schema(
        self,
        df: pd.DataFrame,
        schema_def,
        where: dict[str, Any] | None = None,
        columns: list[str] | None = None,
    ) -> pd.DataFrame:
        """读侧 schema 对齐：补缺失的分区键列 + 按注册类型强转。

        修复 23 张表跨分区 schema 不一致导致的 KeyError / NaN 扩散 /
        dtype 隐式转换问题。当调用方显式指定 ``columns`` 投影时，只对齐
        请求列，不把未请求的 schema 列回填为 NaN。
        """
        if df is None or df.empty:
            return df if df is not None else pd.DataFrame()

        schema = schema_def.schema
        partition_by = schema_def.partition_by
        col_filter = set(columns) if columns is not None else None

        # 注入缺失的分区键列
        if (
            partition_by
            and where
            and partition_by not in df.columns
            and (col_filter is None or partition_by in col_filter)
        ):
            val = where.get(partition_by)
            if isinstance(val, str):
                df[partition_by] = val

        # 注入注册 schema 中磁盘缺失的列；缺失时先尝试读侧别名（MC-021，
        # 如 stock_valuation.pb_ratio 可从磁盘上的 pb 列恢复）
        from ..field_mapping import VALUATION_FIELD_ALIASES

        target_cols = [c for c in schema if col_filter is None or c in col_filter]
        for col in target_cols:
            if col not in df.columns and col != partition_by:
                alias_hit = next(
                    (
                        a
                        for a in VALUATION_FIELD_ALIASES.get(col, ())
                        if a in df.columns
                    ),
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
                        schema_def.name,
                        col,
                        dtype_str,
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
