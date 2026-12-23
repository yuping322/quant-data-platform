"""数据标准化管道 — 将 adapter 返回的 DataFrame 转为存储格式

用法:
    normalizer = DataNormalizer()
    df = normalizer.normalize(table_name, raw_df, context={"symbol": "000001"})
"""

from __future__ import annotations

import logging

import pandas as pd

from qdata.schemas import get_table_schema
from ..core.store.normalize import (
    CHINESE_TO_ENGLISH,
    FIELD_ALIASES,
    normalize_for_storage,
)
from ..core.field_mapping import normalize_symbol



def _to_storage_symbol(s: str) -> str:
    """将数据源原样 symbol 转为存储格式（如 Eastmoney 字典 key 转标准格式）。"""
    return normalize_symbol(s)

logger = logging.getLogger(__name__)


class DataNormalizer:
    """标准化从 adapter 获取的数据，匹配目标表 schema。"""

    @staticmethod
    def normalize(
        table_name: str,
        df: pd.DataFrame,
        context: dict[str, str] | None = None,
    ) -> pd.DataFrame:
        """将 DataFrame 标准化为存储格式。

        Args:
            table_name: 目标表名
            df: 原始 DataFrame（来自 adapter）
            context: 补充的上下文信息 {"symbol": ..., "date": ..., "index_code": ...}

        Returns:
            标准化后的 DataFrame，列和类型匹配目标 schema
        """
        if df is None or df.empty:
            return pd.DataFrame()

        schema_def = get_table_schema(table_name)
        if schema_def is None:
            raise ValueError(f"Unknown table: {table_name}")

        context = context or {}
        result = df.copy()

        # 估值接口的两家商业源字段略有差异：Tushare 的 daily_basic
        # 同时返回静态/TTM PE、PS，而 canonical 表只保留统一的 PE/PS
        # 字段。优先保留已经存在的 TTM 字段，静态字段仅在缺失时作为回退。
        if table_name == "stock_valuation":
            valuation_aliases = {
                "pe_ratio_static": "pe_ratio",
                "ps_ratio_static": "ps_ratio",
                "turnover_rate": "turnover_ratio",
            }
            for source_col, target_col in valuation_aliases.items():
                if source_col not in result.columns:
                    continue
                if target_col not in result.columns:
                    result = result.rename(columns={source_col: target_col})
                else:
                    result = result.drop(columns=[source_col])

        # 1. DatetimeIndex → date 列
        if isinstance(result.index, pd.DatetimeIndex):
            if result.index.name and result.index.name in result.columns:
                result = result.drop(columns=[result.index.name])
            result = result.reset_index()
            if "date" in result.columns:
                result["date"] = result["date"].dt.date

        # 1a. 中文列名 → 英文列名映射（东方财富等API返回中文列名）
        # 共享映射表（core/store/normalize.py 是唯一事实来源）
        _CHINESE_COL_MAP = CHINESE_TO_ENGLISH
        # deduplicate: if multiple sources map to same target, keep first
        _rename = {}
        _seen_targets = set()
        for k, v in _CHINESE_COL_MAP.items():
            if (
                k in result.columns
                and v not in _seen_targets
                and v not in result.columns
            ):
                _rename[k] = v
                _seen_targets.add(v)
        result = result.rename(columns=_rename)

        # 1a2. adapter 返回的英文列名 → schema 标准列名（统一不同 adapter 的命名差异）
        # 共享别名表（core/store/normalize.py 是唯一事实来源）
        _ADAPTER_ALIASES = FIELD_ALIASES
        for src, tgt in _ADAPTER_ALIASES.items():
            if src in result.columns and tgt not in result.columns:
                result = result.rename(columns={src: tgt})

        # 1a3. 丢弃 pandas 内部索引列和无关元数据列
        _DROP_COLS = {"__index_level_0__", "Unnamed: 0", "level_0", "index"}
        to_drop = [c for c in result.columns if c in _DROP_COLS]
        if to_drop:
            result = result.drop(columns=to_drop, errors="ignore")

        # 1b. 日期列自动重命名（adapter可能返回date但schema用其他名字）
        # 仅当 schema 没有 date 列时，才把 data 的 date 列重命名为其他日期列名
        _DATE_ALIAS_TARGETS = (
            "report_date",
            "announce_date",
            "release_date",
            "effective_date",
            "change_date",
            "survey_date",
            "ex_date",
            "fetch_date",
        )
        if "date" in result.columns and "date" not in schema_def.schema:
            for target_col in _DATE_ALIAS_TARGETS:
                if target_col in schema_def.schema and target_col not in result.columns:
                    result = result.rename(columns={"date": target_col})
                    break

        # 1c. limit_data/涨跌停: adapter列名 → schema列名
        if table_name == "limit_data":
            _limit_renames = {}
            for src, tgt in {
                "code": "symbol",
                "limit_count": "limit_times",
                "first_limit_time": "first_time",
                "last_limit_time": "last_time",
                "limit_amount": "float_mkt_cap",
            }.items():
                if src in result.columns and tgt not in _limit_renames.values():
                    _limit_renames[src] = tgt
            if _limit_renames:
                result = result.rename(columns=_limit_renames)

        # 1d. concept_list: 计算 stock_count (上涨家数 + 下跌家数)
        if (
            table_name == "concept_list"
            and "上涨家数" in result.columns
            and "下跌家数" in result.columns
        ):
            up = result["上涨家数"].fillna(0).astype("int64")
            down = result["下跌家数"].fillna(0).astype("int64")
            result["stock_count"] = up + down

        # 1e. performance_forecast: API returns single values, copy lower→upper when upper is NaN
        if table_name == "performance_forecast":
            if (
                "net_profit_upper" in result.columns
                and result["net_profit_upper"].isna().all()
            ):
                result["net_profit_upper"] = (
                    result["net_profit_lower"]
                    if "net_profit_lower" in result.columns
                    else pd.NA
                )
            if (
                "change_ratio_upper" in result.columns
                and result["change_ratio_upper"].isna().all()
            ):
                result["change_ratio_upper"] = (
                    result["change_ratio_lower"]
                    if "change_ratio_lower" in result.columns
                    else pd.NA
                )

        # 1f. ETF / LOF / 可转债列表列名映射（Tushare → Schema）
        _ts_col_map = {}
        if table_name == "etf_list":
            _ts_col_map = {"ts_code": "etf_code", "list_date": "listing_date"}
        elif table_name == "lof_list":
            _ts_col_map = {"ts_code": "lof_code", "list_date": "listing_date"}
        elif table_name == "convert_bond_list":
            _ts_col_map = {
                "ts_code": "bond_code",
                "st_code": "stock_code",
                "st_name": "stock_name",
                "list_date": "listing_date",
            }
        elif table_name == "fund_nav":
            _ts_col_map = {
                "symbol": "fund_code",
                "unit_nav": "nav",
                "accum_nav": "acc_nav",
                "adj_nav": "nav",
                "nav_date": "date",
            }
        elif table_name == "fund_list":
            _ts_col_map = {
                "symbol": "fund_code",
                "fund_code": "fund_code",
                "name": "name",
                "fund_type": "fund_type",
                "management": "management",
                "custodian": "custodian",
                "issue_date": "issue_date",
                "found_date": "found_date",
                "invest_type": "invest_type",
            }
        elif table_name == "fund_portfolio":
            _ts_col_map = {
                "ts_code": "fund_code",
                "share": "shares",
                "mkv": "market_value",
                "ratio": "weight",
                "holding_shares": "shares",
                "holding_ratio": "weight",
                "hold_amount": "market_value",
                "stk_mkv_ratio": "weight",
                "amount": "shares",
            }
        elif table_name == "etf_hist":
            _ts_col_map = {
                "symbol": "etf_code",
            }
        elif table_name == "name_history":
            _ts_col_map = {"change_date": "effective_date"}
        elif table_name == "top10_float_shareholders":
            _ts_col_map = {"trade_date": "date"}
        if _ts_col_map:
            rename_map = {
                k: v
                for k, v in _ts_col_map.items()
                if k in result.columns and v not in result.columns
            }
            if rename_map:
                result = result.rename(columns=rename_map)

        # 1g. 自动补充 fetch_date（meta 类型的表）
        fetch_date_cols = (
            "etf_list",
            "lof_list",
            "fund_list",
            "convert_bond_list",
            "concept_list",
            "concept_member",
        )
        if (
            table_name in fetch_date_cols
            and "fetch_date" in schema_def.schema
            and "fetch_date" not in result.columns
        ):
            from datetime import date as _date

            result["fetch_date"] = _date.today()

        # 2. 从上下文补全缺失的 PK 列
        for pk_col in schema_def.primary_key:
            if pk_col not in result.columns and pk_col in context:
                result[pk_col] = context[pk_col]

        # 2b. 财务数据：报告类型映射（类型 → report_type）
        if (
            table_name.startswith("financial_")
            and "类型" in result.columns
            and "report_type" not in result.columns
        ):
            result["report_type"] = (
                result["类型"]
                .map(
                    {
                        "合并期末": "quarterly",
                        "合并期初": "quarterly",
                        "合并本期": "quarterly",
                        "母公司期末": "annual",
                        "母公司期初": "annual",
                        "母公司本期": "annual",
                    }
                )
                .fillna("quarterly")
            )

        # 3. 补全缺失的其它列（用 pd.NA 填充）

        # 3a. institution_holdings: adapter 返回聚合数据，补全 institution_code/name/change 默认值
        if table_name == "institution_holdings":
            for col, default in [
                ("institution_code", "TOTAL"),
                ("institution_name", "\u673a\u6784\u6c47\u603b"),
                ("change", 0.0),
            ]:
                if col in schema_def.schema and (
                    col not in result.columns or result[col].isna().all()
                ):
                    result[col] = default

        for col in schema_def.schema:
            if col not in result.columns:
                result[col] = pd.NA

        # 3b. 财务表 report_type 必须不为空（作为 PK 之一）
        if table_name.startswith("financial_") and "report_type" in result.columns:
            result["report_type"] = result["report_type"].fillna("quarterly")

        # 4. 检测 extra 列，告警并保留（不再静默丢弃）
        extra_cols = [c for c in result.columns if c not in schema_def.schema]
        if extra_cols:
            logger.warning(
                "Table %s: data has %d extra column(s) not in schema: %s — preserving for diagnostics",
                table_name, len(extra_cols), extra_cols[:10],
            )

        # 5. 日期列类型转换（只处理 schema 列，extra 列保留原始类型）
        schema_col_set = set(schema_def.schema.keys())
        for col in result.columns:
            if col not in schema_col_set:
                continue
            target = schema_def.schema[col]
            if target in ("date", "timestamp", "datetime"):
                try:
                    result[col] = pd.to_datetime(result[col], errors="coerce")
                except Exception:
                    pass
            elif target in ("float64", "float32"):
                result[col] = pd.to_numeric(result[col], errors="coerce").astype(
                    "float64"
                )
            elif target in ("int64", "int32"):
                result[col] = pd.to_numeric(result[col], errors="coerce").astype(
                    "Int64"
                )
            elif target == "bool":
                # 可空 boolean：astype(bool) 会把 NaN 变成 True
                result[col] = result[col].astype("boolean")
            elif target == "string":
                result[col] = (
                    result[col].where(result[col].notna(), pd.NA).astype(object)
                )

        # 6. 标准化 symbol 格式（直接转 000001.SZ，委托 normalize_for_storage 的 schema 对齐）
        #    空值/占位符统一置为 pd.NA，使其在主键校验时被丢弃，而不是以 "nan" 字符串落盘
        if "symbol" in result.columns:
            def _norm_sym(x: object) -> object:
                if pd.isna(x):
                    return pd.NA
                s = str(x).strip()
                if not s or s in ("<NA>", "nan", "None", "NaN", "null"):
                    return pd.NA
                # HK 个股代码直接保留 (normalize_symbol 仅支持 A 股)
                if s.upper().endswith(".HK"):
                    return s.upper()
                return normalize_symbol(s)

            result["symbol"] = result["symbol"].map(_norm_sym)

        # 7. 去重
        pk_cols = [c for c in schema_def.primary_key if c in result.columns]
        if pk_cols:
            from qdata.core.store.validator import deduplicate_by_key

            result = deduplicate_by_key(result, pk_cols, keep="last")

        # 8. 统一归一化（补全列、类型转换、去重、列排序）
        #    skip_semantic=True 告诉 normalize_for_storage 跳过别名/symbol/日期/类型强制，
        #    因为上面的步骤 5-6 已经完成。
        return normalize_for_storage(
            result,
            schema=schema_def.schema,
            primary_key=schema_def.primary_key,
            preserve_extra=True,
            skip_semantic=True,
        )
