"""字段级合并引擎（Field-Level Merge Engine）

为 AutoDataSource 提供多源字段级合并策略：
- 按 trust_order 从多个源取同一记录的不同字段，拼成完整记录
- 可选交叉验证：多源同名字段数值差异超阈值时 log 告警
- 内存缓存避免重复 merge

使用方式：
    from qdata.data import AutoDataSource
    ds = AutoDataSource()
    ds.get_valuation("000001", merge="field")      # 合并
    ds.get_stock_daily("000001", merge="strict")   # 合并 + 交叉验证
"""

from __future__ import annotations

import logging
import time
from collections import Counter
from dataclasses import dataclass, field
from enum import Enum

import pandas as pd

logger = logging.getLogger(__name__)

# 全局 trust order（可被 TableMergeConfig 覆盖）
DEFAULT_TRUST_ORDER = (
    "akshare",
    "eastmoney",
    "tushare",
    "baostock",
    "joinquant",
    "efinance",
)

# 默认交叉验证阈值（1%）
DEFAULT_CROSS_VALIDATE_THRESHOLD = 0.01
_MIN_SOURCES_FOR_VALIDATION = 2


class MergeStrategy(Enum):
    """合并策略。"""

    PREFER_TRUST = "prefer_trust"
    """trust_order 第一个有数据的源胜出（默认）。"""

    CROSS_VALIDATE = "cross_validate"
    """超出阈值则告警，但仍然使用 trust_order 的值。"""


# ---------------------------------------------------------------------------
# 配置类
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class FieldSourceConfig:
    """单个字段的来源配置。"""

    field_name: str
    """字段名。"""

    available_sources: tuple[str, ...]
    """提供此字段的数据源列表。"""

    preferred_source: str
    """信任顺序中的首选源。"""

    cross_validate_threshold: float = DEFAULT_CROSS_VALIDATE_THRESHOLD
    """交叉验证阈值（0.01 = 1%）。"""

    @property
    def is_single_source(self) -> bool:
        """是否只有一个源提供此字段。"""
        return len(self.available_sources) == 1


@dataclass
class TableMergeConfig:
    """表级合并配置。"""

    table_name: str
    trust_order: tuple[str, ...] = field(default_factory=lambda: DEFAULT_TRUST_ORDER)
    field_configs: dict[str, FieldSourceConfig] = field(default_factory=dict)
    merge_storage: bool = True  # merge 结果落盘
    cross_validate_threshold: float = DEFAULT_CROSS_VALIDATE_THRESHOLD

    def get_field_config(self, field_name: str) -> FieldSourceConfig | None:
        return self.field_configs.get(field_name)

    def get_available_sources_for_field(self, field_name: str) -> tuple[str, ...]:
        """返回 trust_order 顺序的、实际提供此字段的源列表。"""
        cfg = self.field_configs.get(field_name)
        if cfg:
            return tuple(s for s in self.trust_order if s in cfg.available_sources)
        # 无显式配置：认为所有源都可能提供
        return self.trust_order

    def get_preferred_source_for_field(self, field_name: str) -> str:
        """返回此字段的首选源（trust_order 中第一个提供的）。"""
        for src in self.trust_order:
            cfg = self.field_configs.get(field_name)
            if cfg and src in cfg.available_sources:
                return src
            if not cfg and src in DEFAULT_TRUST_ORDER:
                return src
        return self.trust_order[0]


# ---------------------------------------------------------------------------
# 合并结果
# ---------------------------------------------------------------------------


@dataclass
class MergeResult:
    """一次字段级合并操作的完整结果。"""

    df: pd.DataFrame
    """合并后的 DataFrame。"""

    source_map: dict[str, str] = field(default_factory=dict)
    """字段级来源：{field_name: source_name}。"""

    conflict_report: list[dict] = field(default_factory=list)
    """冲突报告：[{"field", "values_by_source", "divergence_pct", "threshold"}]。"""

    primary_source: str = ""
    """行级 _source，记录出现最多的源。"""

    @property
    def has_conflicts(self) -> bool:
        return len(self.conflict_report) > 0

    @property
    def num_merged_fields(self) -> int:
        return len(self.source_map)


# ---------------------------------------------------------------------------
# 合并引擎
# ---------------------------------------------------------------------------


class FieldMergeEngine:
    """字段级合并引擎。

    将同一 (symbol, date_range) 的多源 DataFrame 按字段级来源拼合，
    优先使用 trust_order 中更高优先级的源的值。
    """

    def __init__(self, config: TableMergeConfig) -> None:
        self._cfg = config

    def merge(  # noqa: C901
        self,
        dataframes: dict[str, pd.DataFrame],
        *,
        validate: bool = False,
        primary_key: list[str] | None = None,
    ) -> MergeResult:
        """执行字段级合并。

        Args:
            dataframes: {source_name: DataFrame}，所有源针对同一 (symbol, date_range)
            validate: 是否执行交叉验证（超出阈值则 log WARNING）
            primary_key: 表的主键列名列表（来自 schema），用于对齐

        Returns:
            MergeResult，包含合并后的 DataFrame、字段来源、冲突报告。
        """
        if not dataframes:
            return MergeResult(df=pd.DataFrame())

        # 预处理：按完整主键建立并集索引。
        # 不能以第一个返回的数据源作为行基准，否则会丢失备用源独有的行。
        aligned = self._align_dataframes(dataframes, primary_key=primary_key)
        if not aligned:
            return MergeResult(df=pd.DataFrame())

        # 选取 base（trust_order 第一个有数据的源）
        _base_source, base_df = self._pick_base(aligned)
        if base_df.empty:
            return MergeResult(df=pd.DataFrame())

        pk_cols = self._infer_pk(base_df, primary_key=primary_key)
        merged = base_df[pk_cols].copy() if pk_cols else base_df.copy()
        source_map: dict[str, str] = {}
        filled_fields: set[str] = set()

        all_columns: list[str] = []
        for src in self._cfg.trust_order:
            if src not in aligned:
                continue
            for col in aligned[src].columns:
                if (
                    col not in pk_cols
                    and col not in ("_source", "_source_map")
                    and col not in all_columns
                ):
                    all_columns.append(col)

        # 从高信任源到低信任源逐单元格补空，而不是整列替换。
        for src in self._cfg.trust_order:
            if src not in aligned:
                continue
            src_df = aligned[src]
            for col in all_columns:
                if col not in src_df.columns:
                    continue
                if col not in merged.columns:
                    merged[col] = src_df[col]
                    source_map[col] = src
                    filled_fields.add(col)
                    continue
                was_missing = merged[col].isna()
                merged[col] = merged[col].combine_first(src_df[col])
                if bool((was_missing & merged[col].notna()).any()):
                    filled_fields.add(col)
                    if bool(was_missing.all()):
                        source_map[col] = src

        # 交叉验证
        conflict_report: list[dict] = []
        if validate:
            conflict_report = self._detect_conflicts(aligned, merged)

        # 统计 primary_source（出现最多的源）
        primary_source = self._pick_primary_source(source_map)

        if filled_fields or conflict_report:
            log_srcs = list(dataframes.keys())
            logger.info(
                "FieldMergeEngine[%s]: filled %d fields from secondary sources, "
                "%d conflicts, sources=%s",
                self._cfg.table_name,
                len(filled_fields),
                len(conflict_report),
                log_srcs,
            )

        return MergeResult(
            df=merged,
            source_map=source_map,
            conflict_report=conflict_report,
            primary_source=primary_source,
        )

    def _align_dataframes(
        self,
        dataframes: dict[str, pd.DataFrame],
        primary_key: list[str] | None = None,
    ) -> dict[str, pd.DataFrame]:
        """按主键对齐所有 DataFrame。"""
        if not dataframes:
            return {}

        # 预处理：把 DatetimeIndex 转为 date 列
        processed = {}
        for src, src_df in dataframes.items():
            df = src_df.copy()
            if isinstance(df.index, pd.DatetimeIndex):
                df = df.reset_index()
                if "index" in df.columns:
                    df = df.rename(columns={"index": "date"})
            processed[src] = df

        # 找出完整主键列。缺主键的源不能安全对齐，直接忽略。
        if primary_key:
            pk_cols = list(primary_key)
        else:
            first_df = next(
                (frame for frame in processed.values() if not frame.empty),
                pd.DataFrame(),
            )
            pk_cols = self._infer_pk(first_df)
        if not pk_cols:
            return {}

        keyed: dict[str, pd.DataFrame] = {}
        union_index = None

        for src, df in processed.items():
            if df.empty or any(col not in df.columns for col in pk_cols):
                continue
            indexed = (
                df.drop_duplicates(subset=pk_cols, keep="last")
                .set_index(pk_cols)
                .sort_index()
            )
            keyed[src] = indexed
            union_index = (
                indexed.index
                if union_index is None
                else union_index.union(indexed.index)
            )

        if union_index is None:
            return {}

        aligned: dict[str, pd.DataFrame] = {}
        for src, indexed in keyed.items():
            aligned[src] = indexed.reindex(union_index).reset_index()

        return aligned

    def _infer_pk(
        self,
        df: pd.DataFrame,
        primary_key: list[str] | None = None,
    ) -> list[str]:
        """从 DataFrame 列名推断主键列。

        优先使用 schema 定义的 primary_key，再 fallback 到列名探测。
        """
        if primary_key:
            return (
                list(primary_key)
                if all(column in df.columns for column in primary_key)
                else []
            )
        candidates = ["symbol", "date", "index_code", "report_date", "industry_code"]
        return [c for c in candidates if c in df.columns]

    def _pick_base(self, aligned: dict[str, pd.DataFrame]) -> tuple[str, pd.DataFrame]:
        """按 trust_order 选第一个有数据的源作为 base。"""
        for src in self._cfg.trust_order:
            if src in aligned and not aligned[src].empty:
                return src, aligned[src].reset_index(drop=True)
        if aligned:
            first_src = next(iter(aligned))
            return first_src, aligned[first_src].reset_index(drop=True)
        return "", pd.DataFrame()

    def _pick_primary_source(self, source_map: dict[str, str]) -> str:
        """统计 source_map 中出现最多的源作为 primary_source。"""
        if not source_map:
            return ""
        counts = Counter(source_map.values())
        return counts.most_common(1)[0][0]

    def _detect_conflicts(
        self,
        dataframes: dict[str, pd.DataFrame],
        merged: pd.DataFrame,
    ) -> list[dict]:
        """检测数值字段在多源间的差异，超阈值则记录到 conflict_report。"""
        conflicts: list[dict] = []

        for col in merged.columns:
            if col in ("_source", "_source_map"):
                continue

            # 收集所有有此列且非空的源
            src_values: dict[str, float] = {}
            for src, df in dataframes.items():
                if col in df.columns and not df[col].isna().all():
                    try:
                        val = float(df[col].dropna().mean())
                        src_values[src] = val
                    except (ValueError, TypeError):
                        continue

            if len(src_values) < _MIN_SOURCES_FOR_VALIDATION:
                continue

            # 计算平均和最大偏差
            values = list(src_values.values())
            avg = sum(values) / len(values)
            if avg == 0:
                continue

            max_div = max(abs(v - avg) / abs(avg) for v in values)
            threshold = self._get_threshold_for_field(col)

            if max_div > threshold:
                conflicts.append(
                    {
                        "field": col,
                        "values_by_source": src_values,
                        "divergence_pct": round(max_div * 100, 4),
                        "threshold_pct": round(threshold * 100, 4),
                    }
                )
                logger.warning(
                    "FieldMergeEngine[%s]: conflict detected — field=%s "
                    "divergence=%.2f%% threshold=%.2f%% values=%s",
                    self._cfg.table_name,
                    col,
                    max_div * 100,
                    threshold * 100,
                    src_values,
                )

        return conflicts

    def _get_threshold_for_field(self, field_name: str) -> float:
        """获取字段级交叉验证阈值（优先用 FieldSourceConfig，否则用表级默认值）。"""
        cfg = self._cfg.get_field_config(field_name)
        if cfg:
            return cfg.cross_validate_threshold
        return self._cfg.cross_validate_threshold


# ---------------------------------------------------------------------------
# 合并结果内存缓存
# ---------------------------------------------------------------------------


class MergeCache:
    """短期内存缓存：避免对相同 (func_name, args, sources) 重复 merge。"""

    def __init__(self, ttl_seconds: int = 300) -> None:
        self._ttl = ttl_seconds
        self._cache: dict[str, tuple[float, MergeResult]] = {}

    def _make_key(
        self,
        func_name: str,
        args_hash: str,
        sources_tuple: tuple[str, ...],
    ) -> str:
        return f"{func_name}:{args_hash}:{'+'.join(sorted(sources_tuple))}"

    def get(self, key: str) -> MergeResult | None:
        ts, result = self._cache.get(key, (None, None))
        if ts is not None and (time.time() - ts) < self._ttl:
            return result
        # 过期，清理
        self._cache.pop(key, None)
        return None

    def put(self, key: str, result: MergeResult) -> None:
        self._cache[key] = (time.time(), result)

    def clear(self) -> None:
        self._cache.clear()

    def size(self) -> int:
        return len(self._cache)
