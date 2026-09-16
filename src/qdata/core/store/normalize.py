"""存储层数据归一化与兼容处理。

提供两个核心函数：
- normalize_for_storage(): 写入前归一化，保证写入 parquet 的数据格式一致
- compat_after_read(): 读取后兼容处理，处理不同源/历史数据的格式差异
"""

from __future__ import annotations

import contextlib
import logging

import numpy as np
import pandas as pd

from ..field_mapping import normalize_symbol as _norm_symbol

logger = logging.getLogger(__name__)

_DATE_COLUMN_NAMES: set[str] = {
    "date",
    "trade_date",
    "report_date",
    "announce_date",
    "release_date",
    "survey_date",
    "fetch_date",
    "effective_date",
    "ex_date",
    "include_date",
    "list_date",
    "delist_date",
    "ipo_date",
    "end_date",
    "start_date",
    "listing_date",
    "change_date",
    "pub_date",
    "q_date",
    "record_date",
    "disclosure_date",
    "actual_date",
    "resume_date",
}

# 字段别名映射：不同 adapter 对同一概念的不同命名 → 统一为 canonical 名称。
# 本映射在列名小写化后、schema 对齐前执行，对 ALL 写入路径生效。
# 这是全仓库唯一的字段别名事实来源（single source of truth），
# data_download/normalizers.py 也引用此表，不要另行维护副本。
# 注意：不要在此添加表特定的映射（如 first_limit_time → first_time），
# 表特定映射应在各自的 adapter 或 normalizers.py 中处理。
FIELD_ALIASES: dict[str, str] = {
    # Tushare 通用列名
    "ts_code": "symbol",
    "trade_date": "date",
    "sec_code": "symbol",
    # 量价别名
    "vol": "volume",
    "pct_chg": "change_pct",
    "pct_change": "change_pct",
    "prev_close": "pre_close",
    "turnover": "turnover_rate",
    # 机构持仓
    "hold_shares": "holding_shares",
    "hold_ratio": "holding_ratio",
    # 资金流
    "net_inflow_super": "super_large_net_inflow",
    "net_inflow_large": "large_net_inflow",
    "net_inflow_medium": "medium_net_inflow",
    "net_inflow_small": "small_net_inflow",
    # 财务现金流旧列名 -> financial_cashflow Canonical 列名。
    # 这些别名必须在写入边界收敛，否则同一 Dataset 会同时出现两套字段。
    "net_operate_cash_flow": "operating_cf",
    "net_invest_cash_flow": "investing_cf",
    "net_finance_cash_flow": "financing_cf",
    "change_in_cash": "net_increase_cash",
    # 财务报表
    "end_date": "report_date",
    # 通用别名
    "con_code": "symbol",
    # 股本数据
    "outstanding_share": "total_shares",
    "float_share": "circulating_shares",
    # 复权类型
    "instrument": "adjust",
    # 股票信息
    "code": "symbol",
    "st_code": "stock_code",
    "st_name": "stock_name",
}

# 中文列名 → 英文标准名映射（全仓库唯一事实来源，勿另行维护副本）。
CHINESE_TO_ENGLISH: dict[str, str] = {
    "10Y": "yield_10y",
    "10年": "yield_10y",
    "1M-定价": "shibor_1m",
    "1W-定价": "shibor_1w",
    "1Y": "yield_1y",
    "1Y-定价": "shibor_1y",
    "1年": "yield_1y",
    "2W-定价": "shibor_2w",
    "30Y": "yield_30y",
    "30年": "yield_30y",
    "3M-定价": "shibor_3m",
    "5Y": "yield_5y",
    "5年": "yield_5y",
    "6M-定价": "shibor_6m",
    "9M-定价": "shibor_9m",
    "AH溢价": "premium_rate",
    "A股代码": "symbol",
    "A股价格": "a_price",
    "A股简称": "a_name",
    "H股代码": "h_symbol",
    "H股价格": "h_price",
    "H股简称": "h_name",
    "O/N-定价": "shibor_overnight",
    "SECURITY_CODE": "symbol",
    "shibor": "shibor_overnight",
    "上市日期": "list_date",
    "上年商誉": "goodwill_prior",
    "上榜原因": "reason",
    "上榜日": "date",
    "上证指数": "index_close",
    "上证指数涨跌幅": "index_change_pct",
    "业绩变动原因": "change_reason",
    "业绩变动幅度": "change_ratio_lower",
    "业绩预告类型": "forecast_type",
    "中单净流入": "net_inflow_medium",
    "买入额": "buy_amount",
    "买方": "buy",
    "买方机构次数": "buy_institution_count",
    "买方营业部": "buyer_broker",
    "交易日期": "date",
    "代码": "symbol",
    "公告日": "announce_date",
    "公告日期": "announce_date",
    "净买额": "net_amount",
    "净利润": "net_profit",
    "净利润-净利润": "net_profit",
    "净利润-去年同期": "net_profit_last",
    "净利润上限": "net_profit_upper",
    "净利润下限": "net_profit_lower",
    "净利润变动上限": "change_ratio_upper",
    "净利润变动下限": "change_ratio_lower",
    "净利润率": "net_margin",
    "净流入": "net_inflow",
    "净资产收益率": "roe",
    "出口金额-同比增长": "export_yoy",
    "出质人": "pledgor",
    "制造业-指数": "pmi_manufacturing",
    "募集资金": "raised_amount",
    "北向资金": "north_net_inflow",
    "卖出额": "sell_amount",
    "卖方": "sell",
    "卖方机构次数": "sell_institution_count",
    "卖方营业部": "seller_broker",
    "南向资金": "south_net_inflow",
    "占流通市值比例": "release_ratio",
    "占流通股本比例": "float_pledge_ratio",
    "占解禁前流通市值比例": "release_ratio",
    "参与人数": "num_participants",
    "参会数量": "num_participants",
    "参会方式": "meet_type",
    "变动原因": "change_reason",
    "变动后剩余股份": "after_shares",
    "变动后持股数": "after_shares",
    "变动数量": "change_shares",
    "变动比例": "change_ratio",
    "变动比例上限": "change_ratio_upper",
    "变动比例下限": "change_ratio_lower",
    "变动股东": "shareholder",
    "变动途径": "change_reason",
    "名称": "name",
    "商誉": "goodwill",
    "商誉减值": "goodwill_impairment",
    "商誉占净资产比例": "goodwill_ratio",
    "回购价格": "repurchase_price",
    "回购价格上限": "price_high",
    "回购价格下限": "price_low",
    "回购数量": "repurchase_shares",
    "回购状态": "status",
    "回购金额": "repurchase_amount",
    "固定资产净额": "fixed_assets",
    "固定资产合计": "fixed_assets",
    "国内生产总值-同比增长": "gdp_yoy",
    "国内生产总值-当季值(亿元)": "gdp",
    "国内生产总值-环比增长": "gdp_qoq",
    "在建工程合计": "construction_in_progress",
    "增发价格": "issue_price",
    "增发数量": "issue_shares",
    "大单净流入": "net_inflow_large",
    "大宗交易成交总额": "total_amount",
    "实施进度": "status",
    "实际解禁市值": "release_market_value",
    "实际解禁数量": "release_shares",
    "封板资金": "float_mkt_cap",
    "小单净流入": "net_inflow_small",
    "居民消费价格指数(CPI)-同比增长": "cpi_yoy",
    "居民消费价格指数(CPI)-当月": "cpi_level",
    "居民消费价格指数(CPI)-环比增长": "cpi_mom",
    "工业生产者出厂价格指数(PPI)-同比增长": "ppi_yoy",
    "工业生产者出厂价格指数(PPI)-当月": "ppi_level",
    "工业生产者出厂价格指数(PPI)-环比增长": "ppi_mom",
    "已回购股份价格区间-上限": "price_high",
    "已回购股份价格区间-下限": "price_low",
    "已回购股份数量": "repurchase_shares",
    "已回购金额": "repurchase_amount",
    "市净率": "pb_ratio",
    "市盈率": "pe_ratio",
    "序号": "rank",
    "开盘": "open",
    "开盘价": "open",
    "开盘点位": "open",
    "当月": "total_amount",
    "当月-同比增长": "total_yoy",
    "当月出口金额(千美元)": "export_amount",
    "当月进口金额(千美元)": "import_amount",
    "总市值": "market_cap",
    "总质押比例": "total_pledge_ratio",
    "成交价": "price",
    "成交总量": "volume",
    "成交总额": "amount",
    "成交总额/流通市值": "amount_to_float_ratio",
    "成交笔数": "trade_count",
    "成交股数": "volume",
    "成交量": "volume",
    "成交金额": "amount",
    "成交额": "amount",
    "户均持股变化": "num_shareholders_change",
    "户均持股数": "avg_hold_shares",
    "所属行业": "industry",
    "折价成交总额": "discount_amount",
    "折价成交总额占比": "discount_ratio",
    "折溢率": "premium_rate",
    "报告期": "period",
    "指数代码": "index_code",
    "换手率": "turnover_rate",
    "接待人员": "staff",
    "接待地点": "location",
    "接待方式": "meet_type",
    "接待日期": "date",
    "接待机构": "institution",
    "接待机构数量": "org_count",
    "收盘": "close",
    "收盘价": "close",
    "收盘点位": "close",
    "日期": "date",
    "最低": "low",
    "最低价": "low",
    "最低点位": "low",
    "最后封板时间": "last_time",
    "最新价": "price",
    "最高": "high",
    "最高价": "high",
    "最高点位": "high",
    "未解押股权质押数量": "unreleased_pledge_shares",
    "机构买入净额": "institution_net_amount",
    "机构买入总额": "institution_buy_amount",
    "机构卖出总额": "institution_sell_amount",
    "机构名称": "institution",
    "板块代码": "concept_code",
    "板块名称": "concept_name",
    "每股净资产": "bps",
    "每股收益": "eps",
    "流动负债": "current_liabilities",
    "流动负债合计": "current_liabilities",
    "流动资产合计": "current_assets",
    "流通中的现金(M0)-同比增长": "m0_yoy",
    "流通中的现金(M0)-数量(亿元)": "m0",
    "流通中的现金(M0)-环比增长": "m0_mom",
    "流通市值": "circulating_market_cap",
    "涨停次数": "limit_times",
    "涨跌幅": "change_pct",
    "涨跌额": "change",
    "溢价成交总额": "premium_amount",
    "溢价成交总额占比": "premium_ratio",
    "特殊标识": "special_name",
    "类型": "type",
    "累计": "total_amount_cum",
    "股东人数": "num_shareholders",
    "股东名称": "shareholder",
    "股东户数": "num_shareholders",
    "股票代码": "symbol",
    "股票价格": "price",
    "股票名称": "name",
    "股票简称": "name",
    "股票行业": "industry",
    "营业利润": "operating_profit",
    "营业总收入": "operating_revenue",
    "营业收入": "operating_revenue",
    "营业收入-去年同期": "operating_revenue_last",
    "营业收入-营业收入": "operating_revenue",
    "营业部": "broker",
    "融券余量": "short_balance",
    "融券卖出量": "short_sell",
    "融资买入额": "margin_buy",
    "融资余额": "margin_balance",
    "融资偿还额": "margin_repay",
    "行业": "industry",
    "解禁前一交易日收盘价": "release_price",
    "解禁市值": "release_market_value",
    "解禁数量": "release_shares",
    "解禁时间": "release_date",
    "计划回购价格区间": "price_range",
    "计划回购数量区间-上限": "repurchase_shares_high",
    "计划回购数量区间-下限": "repurchase_shares_low",
    "计划回购金额区间-上限": "repurchase_amount_high",
    "计划回购金额区间-下限": "repurchase_amount_low",
    "证券代码": "symbol",
    "证券简称": "name",
    "调查日期": "survey_date",
    "调研内容": "summary",
    "调研摘要": "summary",
    "调研日期": "survey_date",
    "调研机构": "institution",
    "调研机构数量": "org_count",
    "负债合计": "total_liabilities",
    "货币(M1)-同比增长": "m1_yoy",
    "货币(M1)-数量(亿元)": "m1",
    "货币(M1)-环比增长": "m1_mom",
    "货币和准货币(M2)-同比增长": "m2_yoy",
    "货币和准货币(M2)-数量(亿元)": "m2",
    "货币和准货币(M2)-环比增长": "m2_mom",
    "质押数量": "pledge_shares",
    "质押比例": "pledge_ratio",
    "质权人": "pledgee",
    "资产总计": "total_assets",
    "超大单净流入": "net_inflow_super",
    "进口金额-同比增长": "import_yoy",
    "退市日期": "delist_date",
    "销售毛利率": "gross_margin",
    "锁定期": "lock_period",
    "限售股类型": "share_type",
    "非制造业-指数": "pmi_non_manufacturing",
    "预告类型": "forecast_type",
    "预测指标": "period",
    "预测数值": "net_profit_lower",
    "预测类型": "forecast_type",
    "预计净利润上限": "net_profit_upper",
    "预计净利润下限": "net_profit_lower",
    "首次封板时间": "first_time",
    "龙虎榜买入额": "buy_amount",
    "龙虎榜净买额": "net_amount",
    "龙虎榜卖出额": "sell_amount",

    "振幅": "amplitude",
    "昨收": "pre_close",
    "流通股本": "circulating_shares",
    "总股本": "total_shares",
    "今开": "open",
    "净利润": "net_profit",
}

# 向后兼容别名（历史私有名，勿在新代码中使用）
_FIELD_ALIASES = FIELD_ALIASES
_CHINESE_TO_ENGLISH = CHINESE_TO_ENGLISH


_SYMBOL_COLUMN_NAMES: set[str] = {
    "symbol",
    "code",
    "ts_code",
    "stock_code",
    "sec_code",
}

_DATE_VALID_RATIO = 0.3
_NUMERIC_COERCE_RATIO = 0.8

_TYPE_TO_PD: dict[str, str] = {
    "string": "string",
    "str": "string",
    "float64": "float64",
    "float32": "float32",
    "int64": "Int64",
    "int32": "Int32",
    "bool": "boolean",
    "date": "datetime64[us]",
    "datetime": "datetime64[us]",
    "timestamp": "datetime64[us]",
}


def normalize_for_storage(
    df: pd.DataFrame,
    schema: dict[str, str] | None = None,
    primary_key: list[str] | str | None = None,
    preserve_extra: bool = False,
    skip_semantic: bool = False,
) -> pd.DataFrame:
    """写入前归一化：保证写入 parquet 的数据格式一致。

    ┌─ Semantic normalization (skip_semantic=False) ──────────────┐
    │ 2b. 中文→English 列名重映射                                 │
    │ 2c. 字段别名统一（不同 adapter → canonical）                 │
    │ 3.  symbol 列标准化                                         │
    │ 4.  日期列检测并转为 datetime                                │
    │ 5.  schema 类型转换                                         │
    │ (以上步骤在 skip_semantic=True 时跳过，由 normalizers_v2 承担)│
    └─────────────────────────────────────────────────────────────┘

    始终运行的步骤：
    1. 清理索引残留 (__index_level_0__)
    2. 列名小写化、去首尾空格
    2a. 去重小写化后重复的列名
    5. 补全缺失列（schema 扩展）
    6. 数据质量校验
    7. inf/-inf -> NaN
    8. 列排序
    9. 主键去重

    Args:
        df: 待写入的 DataFrame
        schema: {column_name: type_string}
        primary_key: 主键列名
        preserve_extra: 当 schema 提供时是否保留不在 schema 中的额外列
        skip_semantic: True 时跳过别名映射、symbol 归一化、日期转换、类型强制。
                       由 normalizers_v2 调用，避免重复。
    """
    if df is None or df.empty:
        return pd.DataFrame()

    result = df.copy()

    # 1. 清理索引残留
    result = _drop_index_artifacts(result)
    result = result.reset_index(drop=True)

    # 2. 列名小写化 + 去首尾空格
    result.columns = result.columns.str.lower().str.strip()

    # 2a. 去重小写化后重复的列名，保留首个
    if result.columns.duplicated().any():
        result = result.loc[:, ~result.columns.duplicated(keep="first")]

    if not skip_semantic:
        # 2b. 中文列名 → English 名称
        for src, tgt in _CHINESE_TO_ENGLISH.items():
            if src in result.columns and tgt not in result.columns:
                result = result.rename(columns={src: tgt})

        # 2c. 字段别名统一：不同 adapter 的命名差异 → canonical 名称
        for src, tgt in _FIELD_ALIASES.items():
            if src in result.columns and tgt not in result.columns:
                result = result.rename(columns={src: tgt})

        # 2d. 删除未映射的中文列名
        _cjk_detected = [c for c in result.columns if _has_cjk_chars(c)]
        if _cjk_detected:
            result = result.drop(columns=_cjk_detected, errors="ignore")
            logger.warning(
                "Normalize: dropped %d unmapped Chinese column(s): %s "
                "(English equivalents already exist)",
                len(_cjk_detected), _cjk_detected[:10],
            )

    # 2e. 如果 preserve_extra，在 schema 对齐前备份额外列
    _extra_cols_map: dict[str, pd.Series] = {}
    if schema is not None and preserve_extra:
        for col in result.columns:
            if col not in schema:
                _extra_cols_map[col] = result[col].copy()

    if not skip_semantic:
        # 3. symbol 列标准化
        result = _normalize_symbol_column(result)

        # 4. 日期列检测并转换
        result = _normalize_date_columns(result)

    # 5. schema 对齐
    if schema is not None:
        result = _align_to_schema(result, schema, preserve_extra=preserve_extra, skip_cast=skip_semantic)
    else:
        result = _basic_numeric_coerce(result)

    # 5b. 恢复 extra 列 + 类型强制（preserve_extra 时）
    if _extra_cols_map:
        for col_name, col_data in _extra_cols_map.items():
            if col_name not in result.columns:
                result[col_name] = col_data.copy()
        for col_name in list(_extra_cols_map.keys()):
            if col_name not in result.columns:
                continue
            if pd.api.types.is_object_dtype(result[col_name]):
                with contextlib.suppress(Exception):
                    numeric = pd.to_numeric(result[col_name], errors='coerce')
                    nnr = numeric.notna().sum() / max(len(result), 1)
                    if nnr > _NUMERIC_COERCE_RATIO:
                        result[col_name] = numeric.astype('float64')
            elif pd.api.types.is_integer_dtype(result[col_name]):
                result[col_name] = result[col_name].astype('float64')
            elif pd.api.types.is_bool_dtype(result[col_name]):
                result[col_name] = result[col_name].astype('float64')

    # 6. 数据质量校验
    result = _validate_data_quality(result, schema)

    # 7. inf/-inf -> NaN
    result = _replace_inf_with_nan(result)

    # 8. 列排序
    pk_list = _resolve_pk(primary_key)
    if _extra_cols_map:
        pk_present = [c for c in pk_list if c in result.columns]
        schema_cols_present = [c for c in (schema or {}) if c in result.columns]
        extra_sorted = sorted(c for c in result.columns if c not in pk_present and c not in schema_cols_present)
        col_order = pk_present + [c for c in schema_cols_present if c not in pk_present]
        result = result[col_order + extra_sorted]
    else:
        result = _order_columns(result, schema, pk_list)

    # 9. 主键去重
    if pk_list:
        pk_present = [c for c in pk_list if c in result.columns]
        if pk_present:
            result = result.drop_duplicates(subset=pk_present, keep="last")

    return result


def compat_after_read(
    df: pd.DataFrame,
    schema: dict[str, str] | None = None,
    primary_key: list[str] | str | None = None,
    partition_by: str | None = None,
    partition_value: str | None = None,
    preserve_extra: bool = True,
) -> pd.DataFrame:
    """读取后兼容处理：处理不同源/历史数据的格式差异。

    处理步骤：
    1. 清理索引残留
    2. 列名小写化
    2b. 字段别名统一（不同数据源别名 → canonical，含 union 共存合并）
    3. symbol 列标准化
    4. 日期列归一化
    4b. 注入缺失的分区键列（从路径中恢复）
    5. int->float 兼容（按 schema 还原类型）
    6. 补全缺失列
    7. inf -> NaN
    8. 列排序 + 主键去重

    Args:
        df: 读取到的 DataFrame（来自 DuckDB 或 pandas）
        schema: 表 schema
        primary_key: 主键列名
        partition_by: 分区键列名（如 'date'），用于注入缺失列
        partition_value: 分区键值（如 '2026-01-04'），用于注入缺失列

    Returns:
        兼容处理后的 DataFrame
    """
    if df is None or df.empty:
        return pd.DataFrame()

    result = df.copy()

    # 1. 清理索引残留
    result = _drop_index_artifacts(result)

    # 2. 列名小写化
    result.columns = result.columns.str.lower().str.strip()

    # 2a. 去重小写化后重复的列名，保留首个
    if result.columns.duplicated().any():
        result = result.loc[:, ~result.columns.duplicated(keep="first")]

    # 2b. 中文列名 → English 名称
    for src, tgt in _CHINESE_TO_ENGLISH.items():
        if src in result.columns and tgt not in result.columns:
            result = result.rename(columns={src: tgt})

    # 2c. 不同数据源列别名 → canonical（额外处理 union_by_name 的列共存）
    for src, tgt in _FIELD_ALIASES.items():
        if src not in result.columns:
            continue
        if tgt in result.columns:
            # 两个列都存在：合并（src 填补 tgt 的空缺）
            result[tgt] = result[tgt].fillna(result[src])
        else:
            result = result.rename(columns={src: tgt})
        result = result.drop(columns=[src], errors="ignore")

    # 3. symbol 列标准化
    result = _normalize_symbol_column(result)

    # 4. 日期列归一化
    result = _normalize_date_columns(result)

    # 4b. 注入缺失的分区键列（从路径中恢复）
    #     两种情况都修：
    #     (1) partition_by 列不存在（schema 漂移、早期写入丢失列）
    #     (2) partition_by 列存在但全空（BUG: daily_basic / 部分 partition
    #         date 列写入了 None，导致读完全是 NaT，PK 校验、join 全失效）
    #     不处理 partial NaN ── 部分空列是另一种数据腐败模式，静默填 partition_value
    #     会掩盖问题；让其原样流到下游，让校验器/告警 surface 出来。
    if partition_by and partition_value:
        if partition_by not in result.columns:
            result[partition_by] = partition_value
        elif result[partition_by].isna().all():
            # 列存在但全空：把 partition_value 反填回去
            # （partition_by 通常是 'date'，partition_value 形如 '2026-07-22'）
            result[partition_by] = partition_value

    # 5. 类型兼容：int->float 还原
    if schema is not None:
        result = _restore_schema_types(result, schema)

    # 6. 补全缺失的 schema 列
    if schema is not None:
        for col in schema:
            if col not in result.columns:
                result[col] = pd.NA

    # 7. inf -> NaN
    result = _replace_inf_with_nan(result)

    # 8. 列排序 + 去重
    pk_list = _resolve_pk(primary_key)
    result = _order_columns(
        result, schema, pk_list, preserve_extra=preserve_extra
    )
    if pk_list:
        pk_present = [c for c in pk_list if c in result.columns]
        if pk_present:
            result = result.drop_duplicates(subset=pk_present, keep="last")

    return result


# ── 内部辅助函数 ──────────────────────────────────────────────────────


def _has_cjk_chars(s: str) -> bool:
    """Check if string contains CJK (Chinese/Japanese/Korean) characters."""
    for ch in s:
        if '\u4e00' <= ch <= '\u9fff' or '\u3400' <= ch <= '\u4dbf' or '\uf900' <= ch <= '\ufaff':
            return True
    return False



def _drop_index_artifacts(df: pd.DataFrame) -> pd.DataFrame:
    cols_to_drop = [c for c in df.columns if c.startswith("__index_level_0")]
    if cols_to_drop:
        return df.drop(columns=cols_to_drop)
    return df


def _normalize_symbol_column(df: pd.DataFrame) -> pd.DataFrame:
    for col in _SYMBOL_COLUMN_NAMES:
        if col not in df.columns:
            continue
        if not (df[col].dtype == object or pd.api.types.is_string_dtype(df[col])):
            df[col] = df[col].astype(str)
        with contextlib.suppress(Exception):
            df[col] = df[col].apply(
                lambda x: _norm_symbol(x) if isinstance(x, str) else x
            )
        break
    return df


def _normalize_date_columns(df: pd.DataFrame) -> pd.DataFrame:
    """检测日期列并转为 datetime64[us]（按列名而非内容判断）。"""
    for col in df.columns:
        col_lower = col.lower()
        if col_lower not in _DATE_COLUMN_NAMES:
            continue
        if pd.api.types.is_datetime64_any_dtype(df[col]):
            continue
        with contextlib.suppress(Exception):
            converted = pd.to_datetime(df[col], errors="coerce").astype("datetime64[us]")
            valid_ratio = converted.notna().sum() / max(len(df), 1)
            if valid_ratio > _DATE_VALID_RATIO:
                df[col] = converted
    return df


def _align_to_schema(
    df: pd.DataFrame,
    schema: dict[str, str],
    preserve_extra: bool = False,
    skip_cast: bool = False,
) -> pd.DataFrame:
    """按 schema 补全缺失列 + 类型转换。

    Args:
        preserve_extra: 为 True 时不删除 schema 外的列，保留在原 DataFrame 中。
        skip_cast: True 时仅补全缺失列，不执行类型强制转换。
                   由 normalizers_v2 调用，类型已由上游保证。
    """
    # 补全缺失列
    for col in schema:
        if col not in df.columns:
            df[col] = pd.NA

    if skip_cast:
        return df

    # 类型转换
    for col, dtype_str in schema.items():
        if col not in df.columns:
            continue
        df[col] = _cast_column(df[col], dtype_str)

    # preserve_extra 模式下不删除额外列
    if preserve_extra:
        return df

    # 仅保留 schema 列
    valid = [c for c in schema if c in df.columns]
    return df[valid]


def _cast_column(series: pd.Series, target_type: str) -> pd.Series:
    """将 Series 转为目标类型。"""
    with contextlib.suppress(ValueError, TypeError):
        if target_type in ("date", "datetime", "timestamp"):
            return pd.to_datetime(series, errors="coerce").astype("datetime64[us]")
        if target_type == "string":
            # 保留空值：直接 astype(str) 会把 NaN/None 变成 "nan"/"None" 字符串
            mask = series.isna()
            casted = series.astype(str).astype(object)
            casted[mask] = None
            return casted
        if target_type in ("float64", "float32"):
            return pd.to_numeric(series, errors="coerce").astype(
                "float64" if target_type == "float64" else "float32"
            )
        if target_type in ("int64", "int32"):
            return pd.to_numeric(series, errors="coerce").astype(
                "Int64" if target_type == "int64" else "Int32"
            )
        if target_type == "bool":
            return series.astype("boolean")
    return series


def _basic_numeric_coerce(df: pd.DataFrame) -> pd.DataFrame:
    """无 schema 时的基础清理：尝试将 object 列转为数值。"""
    for col in df.columns:
        if df[col].dtype == object:
            with contextlib.suppress(Exception):
                numeric = pd.to_numeric(df[col], errors="coerce")
                non_null_ratio = numeric.notna().sum() / max(len(df), 1)
                if non_null_ratio > _NUMERIC_COERCE_RATIO:
                    df[col] = numeric
    return df


def _restore_schema_types(df: pd.DataFrame, schema: dict[str, str]) -> pd.DataFrame:
    """读取后类型修复：DuckDB 可能将含 NaN 的 int 列返回为 float。"""
    for col, dtype_str in schema.items():
        if col not in df.columns:
            continue
        if dtype_str in ("int64", "int32"):
            current = df[col].dtype
            if pd.api.types.is_float_dtype(current):
                target = "Int64" if dtype_str == "int64" else "Int32"
                with contextlib.suppress(ValueError, TypeError):
                    df[col] = df[col].astype(target)
        elif dtype_str in ("float64", "float32"):
            current = df[col].dtype
            if not pd.api.types.is_float_dtype(current):
                with contextlib.suppress(ValueError, TypeError):
                    target = "float64" if dtype_str == "float64" else "float32"
                    df[col] = pd.to_numeric(df[col], errors="coerce").astype(target)
    return df


def _validate_data_quality(
    df: pd.DataFrame, schema: dict[str, str] | None
) -> pd.DataFrame:
    """数据质量校验：OHLC 一致性 + 业务规则告警（仅警告，不阻断）。"""
    if df is None or df.empty:
        return df

    min_ratio_warn = 0.5

    # --- OHLC 一致性 ---
    has_ohlc = all(c in df.columns for c in ["open", "high", "low", "close"])
    if has_ohlc:
        h = df["high"].astype(float)
        lv = df["low"].astype(float)
        c = df["close"].astype(float)
        bad_high_low = (h < lv).sum()
        bad_high_close = (h < c).sum()
        bad_close_low = (c < lv).sum()
        bad_price = (c <= 0).sum()

        if bad_high_low > 0:
            logger.warning("数据质量: %s 行 high < low", bad_high_low)
        if bad_high_close > 0:
            logger.warning("数据质量: %s 行 high < close", bad_high_close)
        if bad_close_low > 0:
            logger.warning("数据质量: %s 行 close < low", bad_close_low)
        if bad_price > 0:
            logger.warning("数据质量: %s 行 close <= 0", bad_price)

    # --- volume 零值检查 ---
    if "volume" in df.columns:
        zero_vol = (df["volume"].astype(float) == 0).sum()
        if zero_vol > 0 and zero_vol > len(df) * min_ratio_warn:
            logger.warning("数据质量: %s/%s 行 volume=0", zero_vol, len(df))

    # --- 估值业务规则 ---
    if schema:
        for col in ("pe_ratio", "pb_ratio", "ps_ratio"):
            if col in df.columns:
                vals = pd.to_numeric(df[col], errors="coerce")
                valid = (vals > 0) & (vals < 0.5) | (vals > 500)
                suspicious = valid.sum()
                if suspicious > len(df) * min_ratio_warn:
                    logger.warning(
                        "数据质量: %s 中 %s/%s 行值异常",
                        col,
                        suspicious,
                        len(df),
                    )
        for col in ("roe", "roa"):
            if col in df.columns:
                vals = pd.to_numeric(df[col], errors="coerce")
                suspicious = (vals.abs() > 2).sum()
                if suspicious > len(df) * min_ratio_warn:
                    logger.warning(
                        "数据质量: %s 中 %s/%s 行 |值|>200%%",
                        col,
                        suspicious,
                        len(df),
                    )

    # --- 单位乘数一致性检测（amount/元, market_cap/元, volume/股） ---
    if "amount" in df.columns:
        bad_amount = (df["amount"] > 0) & (df["amount"] < 1)
        if bad_amount.any():
            logger.warning(
                "Unit mismatch: %d rows have amount < 1 (possible cents/milli 元)",
                bad_amount.sum(),
            )
    if "market_cap" in df.columns:
        bad_mcap = (df["market_cap"] > 0) & (df["market_cap"] < 1e4)
        if bad_mcap.any():
            logger.warning(
                "Unit mismatch: %d rows have market_cap < 1e4 (possible 万元→元 mismatch)",
                bad_mcap.sum(),
            )
    if "volume" in df.columns:
        bad_vol = (df["volume"] > 0) & (df["volume"] < 100)
        if bad_vol.any():
            logger.warning(
                "Unit mismatch: %d rows have volume < 100 (possible 手→股 mismatch)",
                bad_vol.sum(),
            )

    return df


def _replace_inf_with_nan(df: pd.DataFrame) -> pd.DataFrame:
    """将 inf/-inf 替换为 NaN。"""
    numeric_cols = df.select_dtypes(
        include=["float64", "float32", "Int64", "Int32"]
    ).columns
    for col in numeric_cols:
        with contextlib.suppress(Exception):
            df[col] = df[col].replace([np.inf, -np.inf], np.nan)
    return df


def _resolve_pk(primary_key: list[str] | str | None) -> list[str]:
    if primary_key is None:
        return []
    if isinstance(primary_key, str):
        return [primary_key]
    return primary_key


def _order_columns(
    df: pd.DataFrame,
    schema: dict[str, str] | None,
    pk_cols: list[str],
    preserve_extra: bool = True,
) -> pd.DataFrame:
    """排序列：schema 顺序（或主键列优先 + 字母排序）。

    ``preserve_extra=True``（默认）时，schema 外的列追加在末尾保留。
    设为 False 则只保留 schema 内列——这会丢磁盘上可能存在的扩展列
    （新旧适配器兼容期、用户附加列），一般不推荐。
    """
    if schema is not None:
        schema_cols = list(schema.keys())
        present = [c for c in schema_cols if c in df.columns]
        if preserve_extra:
            extras = sorted(c for c in df.columns if c not in schema_cols)
            return df[present + extras]
        return df[present]

    pk_present = [c for c in pk_cols if c in df.columns]
    other = sorted(c for c in df.columns if c not in pk_present)
    return df[pk_present + other]



def compute_missing_derived_fields(
    df: pd.DataFrame,
    previous_close: pd.DataFrame | None = None,
) -> pd.DataFrame:
    """补算缺失的派生 OHLC 字段 (pre_close, change, change_pct, amplitude).

    当 stock_daily 的 pre_close 缺失时，用前一日 close 补算，
    或当 close 是唯一价格源时，pre_close 默认为 close（首日无前收）。
    同时重算 change, change_pct, amplitude。

    Args:
        df: 含至少 symbol, close 列的 DataFrame（date 和 pre_close 可选）
        previous_close: 可选，前一个交易日的 {symbol, close} 表，用于跨日期补算

    Returns:
        补算完成后的 DataFrame
    """
    # 最低要求：必须有 symbol 和 close（价格数据）
    if not {"symbol", "close"}.issubset(df.columns):
        return df

    result = df.copy()

    # 0. 确保所有派生列存在（在计算逻辑之前创建）
    for col in ("pre_close", "change", "change_pct", "amplitude"):
        if col not in result.columns:
            result[col] = np.nan

    # Step 1: Fill from previous_close if provided
    if result["pre_close"].isna().any() and previous_close is not None and not previous_close.empty:
        if "symbol" in previous_close.columns and "close" in previous_close.columns:
            pc_map = {s.upper(): v for s, v in zip(previous_close["symbol"], previous_close["close"])}
            mask = result["pre_close"].isna()
            result.loc[mask, "pre_close"] = result.loc[mask, "symbol"].map(
                lambda s: pc_map.get(s.upper(), np.nan)
            )

    # Step 2: Fill remaining NaN with shift within (symbol, adjust) groups (need date for sorting)
    if result["pre_close"].isna().any():
        if "date" in result.columns:
            sort_cols = ["symbol", "date"]
            if "adjust" in result.columns:
                sort_cols.append("adjust")
            result = result.sort_values(sort_cols)
            group_cols = ["symbol"]
            if "adjust" in result.columns:
                group_cols.append("adjust")
            shifted = result.groupby(group_cols)["close"].shift(1)
            mask = result["pre_close"].isna()
            result.loc[mask, "pre_close"] = result.loc[mask, "pre_close"].fillna(shifted[mask])
        else:
            # 没有 date 列时，pre_close 默认为 close
            result["pre_close"] = result["pre_close"].fillna(result["close"])

    # Step 2b: 仍为 NaN 的 pre_close -> 用 close 兜底（首日无前收）
    result["pre_close"] = result["pre_close"].fillna(result["close"])

    # Step 3: 安全化 pre_close（0 值视为 NaN 避免除零）
    bad_pre_close = result["pre_close"].isna() | (result["pre_close"] == 0)
    safe_pre_close = result["pre_close"].replace(0, np.nan)

    # 计算 change（close - pre_close），只填充缺失的
    computed_change = result["close"].astype(float) - safe_pre_close.astype(float)
    change_mask = result["change"].isna()
    if change_mask.any():
        result.loc[change_mask, "change"] = computed_change[change_mask]
    result.loc[bad_pre_close, "change"] = np.nan

    # 计算 change_pct（百分比），只填充缺失的
    safe_div = safe_pre_close.where(safe_pre_close.notna() & (safe_pre_close != 0), np.nan)
    computed_pct = (result["close"].astype(float) - result["pre_close"].astype(float)) / safe_div * 100
    pct_mask = result["change_pct"].isna()
    if pct_mask.any():
        result.loc[pct_mask, "change_pct"] = computed_pct[pct_mask].round(2)
    result.loc[bad_pre_close, "change_pct"] = np.nan

    # 异常涨跌幅过滤：A 股正常涨跌停为 ±10%，科创板/创业板 ±20%，
    # 北交所 ±30%。|change_pct| > 60% 视为脏数据 (常见于新股上市首日
    # tushare 给的 pre_close 是发行价，导致 close/pre_close 比值巨大)
    # → 设为 NaN，避免污染后续 IC / 回测年化指标
    if "change_pct" in result.columns:
        abnormal = result["change_pct"].abs() > 60
        if abnormal.any():
            result.loc[abnormal, "change_pct"] = np.nan
            result.loc[abnormal, "change"] = np.nan

    # 计算 amplitude（振幅），只填充缺失的
    if "high" in result.columns and "low" in result.columns:
        amp_mask = result["amplitude"].isna()
        if amp_mask.any():
            computed_amp = (result["high"].astype(float) - result["low"].astype(float)) / safe_div * 100
            result.loc[amp_mask, "amplitude"] = computed_amp[amp_mask].round(2)
        result.loc[bad_pre_close, "amplitude"] = np.nan

    return result


__all__ = [
    "CHINESE_TO_ENGLISH",
    "FIELD_ALIASES",
    "compat_after_read",
    "compute_missing_derived_fields",
    "normalize_for_storage",
]
