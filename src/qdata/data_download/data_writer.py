"""统一数据写入网关。

所有数据写入都通过此模块，确保经过 normalize_for_storage() 的规范化处理。
这是脚本和数据管道的唯一推荐写入入口。

用法:
    from qdata.data_download.data_writer import write_aligned
    
    # 写入已分区表（日频）
    write_aligned("stock_valuation", df, partition_value="2024-01-01")
    

    # 写入非分区表（meta 表）
    write_aligned("stock_info", df)
"""

from __future__ import annotations

import logging

import pandas as pd

from qdata.core.config import MARKET_DATA_DIR
from qdata.schemas import TABLES, get_table_schema, list_tables
from qdata.core.store.manager import StoreManager
from qdata.core.store.normalize import normalize_for_storage

logger = logging.getLogger(__name__)

# 全局单例 StoreManager，懒加载
_manager: StoreManager | None = None


def _get_manager(base_dir: str | None = None) -> StoreManager:
    if base_dir is not None:
        return StoreManager(base_dir, table_registry=TABLES)
    global _manager
    if _manager is None:
        # 使用 DataFetcher 相同的数据目录
        _manager = StoreManager(MARKET_DATA_DIR, table_registry=TABLES)
    return _manager


def write_aligned(
    table_name: str,
    data: pd.DataFrame,
    partition_value: str | None = None,
    caller: str | None = None,
    base_dir: str | None = None,
) -> int:
    """统一数据写入网关。

    将 DataFrame 写入指定的表，经过 normalize_for_storage() 归一化处理。
    适用于所有脚本（包括补数据脚本）作为写入入口。

    Args:
        table_name: 表名（需在 TableRegistry 中注册，见 schemas/）
        data: 待写入的 DataFrame
        partition_value: 分区值（如 "2024-01-01"），仅日频分区表需要。
                        None 表示写入非分区表（meta 表）。
        caller: 调用方标识（自动从调用栈检测，可显式传入脚本名）。

    Returns:
        写入的行数

    Raises:
        ValueError: 表名未注册

    用法示例:
        >>> from qdata.data_download.data_writer import write_aligned
        >>> import pandas as pd
        >>> df = pd.DataFrame({"symbol": ["000001"], "date": ["2024-01-01"], "pe": [10.5]})
        >>> write_aligned("stock_valuation", df, "2024-01-01")
        1
    """
    if data is None or data.empty:
        logger.debug("Empty data for table=%s, skipping", table_name)
        return 0

    # Auto-detect caller if not provided
    if caller is None:
        import inspect
        try:
            frame = inspect.currentframe()
            if frame is not None and frame.f_back is not None:
                caller = frame.f_back.f_globals.get("__name__", "unknown")
        except Exception:
            caller = "unknown"

    logger.info(
        "write_aligned called by %s for table=%s, partition=%s, %d rows",
        caller, table_name, partition_value, len(data) if data is not None else 0,
    )

    manager = _get_manager(base_dir=base_dir)

    schema = get_table_schema(table_name)
    if schema is None:
        raise ValueError(
            f"Table '{table_name}' not registered. "
            f"Available tables: {', '.join(list_tables())}"
        )

    partition_col = schema.partition_by
    has_partition = partition_col is not None

    # 如果 partition_value 没传但数据中有分区列，自动提取
    if partition_value is None and has_partition and partition_col in data.columns:
        pv_series = data[partition_col].dropna().unique()
        if len(pv_series) == 1:
            pv = pv_series[0]
            if isinstance(pv, pd.Timestamp):
                partition_value = pv.strftime("%Y-%m-%d")
            else:
                partition_value = str(pv)

    if partition_value is not None:
        # 分区写入 → 去重合并
        written_path = manager.upsert_write(table_name, data, partition_value=str(partition_value))
    elif has_partition:
        # 多分区写入 → 按分区拆分后逐个 upsert 写
        total = 0
        if partition_col in data.columns:
            for pv, grp in data.groupby(partition_col, sort=False):
                if pd.isna(pv):
                    continue
                str_pv = pv.strftime("%Y-%m-%d") if isinstance(pv, pd.Timestamp) else str(pv)
                manager.upsert_write(table_name, grp, partition_value=str_pv)
                total += len(grp)
            logger.info(
                "Wrote %d rows to table=%s (%d partitions)",
                total, table_name, data[partition_col].nunique(),
            )
            return total
        written_path = manager.upsert_write_meta(table_name, data)
    else:
        # 非分区表（meta 表）
        written_path = manager.upsert_write_meta(table_name, data)

    if written_path is None:
        return 0

    row_count = len(data)
    if partition_value:
        logger.info("Wrote %d rows to table=%s partition=%s", row_count, table_name, partition_value)
    else:
        logger.info("Wrote %d rows to table=%s (meta)", row_count, table_name)
    return row_count


def write_batch(
    table_name: str,
    data: pd.DataFrame,
    start_date: str | None = None,
    end_date: str | None = None,
    partition_col: str = "date",
) -> int:
    """批量写入一段日期范围的数据。

    自动按 partition_col 分组，逐个分区写入。
    适合补数据脚本在批量下载后一次性写入。

    Args:
        table_name: 表名
        data: 待写入的 DataFrame
        start_date: 开始日期（仅日志用）
        end_date: 结束日期（仅日志用）
        partition_col: 分区列名，默认 "date"

    Returns:
        写入的总行数
    """
    if data is None or data.empty:
        return 0

    if partition_col not in data.columns:
        return write_aligned(table_name, data)

    total = 0
    for pv, grp in data.groupby(partition_col, sort=True):
        if pd.isna(pv):
            continue
        str_pv = pv.strftime("%Y-%m-%d") if isinstance(pv, pd.Timestamp) else str(pv)
        count = write_aligned(table_name, grp, partition_value=str_pv)
        total += count

    logger.info(
        "Batch write: table=%s dates=%s..%s total_rows=%d",
        table_name,
        start_date or data[partition_col].min(),
        end_date or data[partition_col].max(),
        total,
    )
    return total


def list_registered_tables() -> list[str]:
    """列出所有已注册的表名。"""
    return list_tables()


def extract_partition_value(
    df: pd.DataFrame,
    table_name: str,
) -> str | None:
    """从 DataFrame 中提取分区值，用于 write_aligned() 的 partition_value 参数。

    支持单日分区的场景：如果数据中所有行的分区值都相同，返回该值。

    Returns:
        分区值字符串（如 "2024-01-01"），或 None 无法确定时。
    """
    schema = get_table_schema(table_name)
    if schema is None or schema.partition_by is None:
        return None

    col = schema.partition_by
    if col not in df.columns:
        return None

    unique_vals = df[col].dropna().unique()
    if len(unique_vals) == 0:
        return None

    if len(unique_vals) == 1:
        pv = unique_vals[0]
        return pv.strftime("%Y-%m-%d") if isinstance(pv, pd.Timestamp) else str(pv)

    return None


def detect_schema_drift(
    table_name: str,
    base_dir: str | None = None,
) -> dict[str, str]:
    """检测指定表所有分区的 schema 漂移。

    检查每个分区中分区列（多数表是 ``date``，也有 ``announce_date`` /
    ``pub_date`` 等）的类型一致性。
    记录为 canonical 类型的差异（date32[day] 为标准，其余为漂移）。

    Args:
        table_name: 表名

    Returns:
        {partition_value: partition_column_type} 字典 — 所有类型不是 date32[day] 的分区
    """
    import pyarrow.parquet as pq

    manager = _get_manager(base_dir=base_dir)
    schema_def = get_table_schema(table_name)
    if schema_def is None or schema_def.partition_by is None:
        return {}

    partition_by = schema_def.partition_by or "date"
    storage_layer = schema_def.storage_layer or "daily"

    from qdata.core.store.parquet import is_valid_parquet_file

    _, loc, is_flat = manager._partition.resolve_table_location(
        table_name, storage_layer
    )
    if loc is None or not loc.exists():
        return {}

    drift: dict[str, str] = {}

    def _check_file(key: str, fp) -> None:
        try:
            pf = pq.ParquetFile(fp)
        except Exception:
            return
        if partition_by not in pf.schema_arrow.names:
            drift[key] = "(missing)"
            return
        dt_type = str(pf.schema_arrow.field(partition_by).type)
        if "date32" not in dt_type:
            drift[key] = dt_type

    if is_flat:
        if is_valid_parquet_file(loc):
            _check_file(loc.stem, loc)
        return drift

    for cf in sorted(f for f in loc.glob("*.parquet") if is_valid_parquet_file(f)):
        _check_file(cf.stem, cf)

    for partition_dir in sorted(loc.iterdir()):
        if not partition_dir.is_dir():
            continue
        parquet_files = sorted(
            f for f in partition_dir.glob("*.parquet") if is_valid_parquet_file(f)
        )
        if not parquet_files:
            continue

        pv = (
            partition_dir.name.split("=", 1)[1]
            if "=" in partition_dir.name
            else partition_dir.name
        )
        _check_file(pv, parquet_files[0])

    return drift


def fix_partition_schema(
    table_name: str,
    partition_value: str,
    dry_run: bool = True,
    base_dir: str | None = None,
) -> int:
    """修复单个分区的 schema：读数据 → normalize_for_storage() → write_aligned()

    Args:
        table_name: 表名
        partition_value: 分区值（如 "2013-01-04"）
        dry_run: True 只报告不写入

    Returns:
        写入的行数（dry_run 时返回预计行数）
    """
    from pathlib import Path

    manager = _get_manager(base_dir=base_dir)
    schema_def = get_table_schema(table_name)
    if schema_def is None:
        return 0

    partition_by = schema_def.partition_by or "date"
    storage_layer = schema_def.storage_layer or "daily"

    from qdata.core.store.parquet import is_valid_parquet_file

    _, loc, is_flat = manager._partition.resolve_table_location(
        table_name, storage_layer
    )
    if loc is None or not loc.exists():
        return 0

    parquet_files: list[Path] = []
    if is_flat:
        parquet_files = [loc] if is_valid_parquet_file(loc) else []
    else:
        hive_dir = loc / f"{partition_by}={partition_value}"
        if hive_dir.is_dir():
            parquet_files = sorted(
                f for f in hive_dir.glob("*.parquet") if is_valid_parquet_file(f)
            )
        if not parquet_files:
            direct_coarse = loc / f"{partition_value}.parquet"
            if is_valid_parquet_file(direct_coarse):
                parquet_files = [direct_coarse]
        if not parquet_files:
            parquet_files = manager._partition.list_partition_files(
                table_name, storage_layer, partition_by, partition_value
            )
    if not parquet_files:
        return 0

    try:
        df = pd.read_parquet(parquet_files[0])
    except Exception as e:
        logger.error("  Error reading %s/%s: %s", table_name, partition_value, e)
        return 0

    if df.empty:
        return 0

    # If the partition column (e.g. "date") is missing from the parquet schema,
    # add it from the partition_value. This fixes schema drift where old data
    # was written without the partition column in the file (relied on Hive dir).
    partition_col = schema_def.partition_by or "date"
    if partition_col not in df.columns:
        try:
            df[partition_col] = pd.Timestamp(partition_value)
        except Exception:
            df[partition_col] = partition_value

    if dry_run:
        return len(df)

    # Coarse/flat multi-date files must be rewritten in place to preserve per-row dates
    target_fp = parquet_files[0]
    is_coarse_target = is_flat or target_fp.parent == loc
    if is_coarse_target:
        from qdata.core.store.parquet import write_atomic_parquet

        prepared = normalize_for_storage(
            df,
            schema=schema_def.schema,
            primary_key=schema_def.primary_key,
            preserve_extra=True,
        )
        write_atomic_parquet(prepared, target_fp, schema=schema_def.schema)
        manager._invalidate_cache(table_name)
        return len(prepared)

    # Write through the full pipeline: normalize_for_storage() → AtomicWriter → write_atomic_parquet()
    rows = write_aligned(table_name, df, partition_value=partition_value, base_dir=base_dir)
    return rows


def fix_all_schema_drift(
    tables: list[str] | None = None,
    dry_run: bool = True,
    base_dir: str | None = None,
) -> dict[str, int]:
    """修复所有表或指定表的 schema 漂移。

    扫描所有日频表（或指定表），检测 date 列类型漂移，
    通过 normalize_for_storage() → write_aligned() 管道重写漂移分区。

    Args:
        tables: 指定表名列表，None 表示扫描所有日频表
        dry_run: True 只报告不写入

    Returns:
        {table_name: fixed_partition_count}
    """
    from qdata.schemas import list_tables_by_frequency

    if tables is None:
        tables = list_tables_by_frequency("daily")

    results: dict[str, int] = {}

    for table_name in sorted(tables):
        drift = detect_schema_drift(table_name, base_dir=base_dir)
        if not drift:
            continue

        logger.info(
            "Table %s: %d drift partitions",
            table_name, len(drift),
        )
        fixed = 0
        for pv, dt_type in sorted(drift.items()):
            rows = fix_partition_schema(table_name, pv, dry_run=dry_run, base_dir=base_dir)
            if rows > 0:
                fixed += 1
                if not dry_run:
                    logger.debug(
                        "  Fixed %s/%s (was %s, %d rows)",
                        table_name, pv, dt_type, rows,
                    )

        results[table_name] = fixed
        if dry_run:
            logger.info(
                "[DRY RUN] %s: %d/%d partitions would be fixed",
                table_name, fixed, len(drift),
            )
        else:
            logger.info(
                "  ✅ %s: fixed %d/%d partitions",
                table_name, fixed, len(drift),
            )

    return results


def repair_partition_date_types(
    table_name: str,
    dry_run: bool = True,
) -> dict[str, int]:
    """修复指定表所有分区的 date 列类型为 date32[day]。

    扫描已有分区，检查 date 列的类型，通过 write_aligned() 管道重写。
    使用 detect_schema_drift() + fix_partition_schema() 实现。

    Args:
        table_name: 表名
        dry_run: True 只报告不写入，False 执行修复

    Returns:
        {partition_value: rows_affected} 字典
    """
    drift = detect_schema_drift(table_name)
    if not drift:
        logger.info("Table %s: all partitions have consistent date type", table_name)
        return {}

    affected: dict[str, int] = {}
    for pv, dt_type in sorted(drift.items()):
        rows = fix_partition_schema(table_name, pv, dry_run=dry_run)
        if rows > 0:
            affected[pv] = rows
            if not dry_run:
                logger.info(
                    "Fixed date type for %s/%s (was %s, %d rows)",
                    table_name, pv, dt_type, rows,
                )

    if dry_run:
        logger.info(
            "[DRY RUN] Table %s: %d partitions with schema drift: %s",
            table_name,
            len(affected),
            list(affected.keys())[:10],
        )

    return affected


__all__ = [
    "write_aligned",
    "write_batch",
    "list_registered_tables",
    "extract_partition_value",
    "repair_partition_date_types",
    "detect_schema_drift",
    "fix_partition_schema",
    "fix_all_schema_drift",
]
