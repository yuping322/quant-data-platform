"""各表字段级合并配置（Field-Level Merge Configs）

来源：docs/data_dictionary.md
覆盖：P1（stock_valuation, finance_indicators）、
     P2（bond_yield, stock_daily）、P3（north_holdings）

用法：
    from qdata.data.merge_configs import get_merge_config, TABLE_MERGE_CONFIGS
    cfg = get_merge_config("stock_valuation")
"""

from __future__ import annotations

from .field_merge import (
    FieldSourceConfig,
    TableMergeConfig,
)

# ---------------------------------------------------------------------------
# P1 — stock_valuation
# 字段覆盖差异最大：BS 缺 pb_ratio/market_cap；AK 独有 peg_ratio；TS 缺 pcf_ratio
# ---------------------------------------------------------------------------
STOCK_VALUATION_MERGE = TableMergeConfig(
    table_name="stock_valuation",
    trust_order=(
        "tushare",
        "akshare",
    ),
    merge_storage=True,
    cross_validate_threshold=0.01,
    field_configs={
        "peg_ratio": FieldSourceConfig(
            field_name="peg_ratio",
            available_sources=("akshare", "eastmoney", "tushare"),
            preferred_source="akshare",
        ),
        "pcf_ratio": FieldSourceConfig(
            field_name="pcf_ratio",
            available_sources=("akshare", "eastmoney", "tushare", "joinquant"),
            preferred_source="akshare",
        ),
        "pb_ratio": FieldSourceConfig(
            field_name="pb_ratio",
            available_sources=("akshare", "eastmoney", "tushare", "joinquant"),
            preferred_source="akshare",
        ),
        "market_cap": FieldSourceConfig(
            field_name="market_cap",
            available_sources=("akshare", "eastmoney", "tushare", "joinquant"),
            preferred_source="akshare",
        ),
        "circulating_market_cap": FieldSourceConfig(
            field_name="circulating_market_cap",
            available_sources=("akshare", "eastmoney", "tushare", "joinquant"),
            preferred_source="akshare",
        ),
        "total_shares": FieldSourceConfig(
            field_name="total_shares",
            available_sources=("akshare", "eastmoney", "joinquant"),
            preferred_source="akshare",
        ),
        "circulating_shares": FieldSourceConfig(
            field_name="circulating_shares",
            available_sources=("akshare", "eastmoney", "joinquant"),
            preferred_source="akshare",
        ),
        "turnover_ratio": FieldSourceConfig(
            field_name="turnover_ratio",
            available_sources=("akshare", "eastmoney", "tushare", "joinquant"),
            preferred_source="akshare",
        ),
    },
)

# ---------------------------------------------------------------------------
# P1 — finance_indicators
# AK 独有：eps_kc / eps_diluted / eps_yoy / eps_weighted / eps_adjusted / eps_deducted
# EM/EastMoney 有 eps_kc/eps_diluted；BS 无 roa；JQ 无 eps_yoy 系列
# ---------------------------------------------------------------------------
FINANCE_INDICATORS_MERGE = TableMergeConfig(
    table_name="finance_indicators",
    trust_order=(
        "akshare",
        "eastmoney",
        "tushare",
        "baostock",
        "joinquant",
        "efinance",
    ),
    merge_storage=True,
    cross_validate_threshold=0.01,
    field_configs={
        # AK/EastMoney only 字段
        "eps_kc": FieldSourceConfig(
            field_name="eps_kc",
            available_sources=("akshare", "eastmoney"),
            preferred_source="akshare",
        ),
        "eps_diluted": FieldSourceConfig(
            field_name="eps_diluted",
            available_sources=("akshare", "eastmoney"),
            preferred_source="akshare",
        ),
        "eps_yoy": FieldSourceConfig(
            field_name="eps_yoy",
            available_sources=("akshare", "eastmoney"),
            preferred_source="akshare",
        ),
        "eps_weighted": FieldSourceConfig(
            field_name="eps_weighted",
            available_sources=("akshare", "eastmoney"),
            preferred_source="akshare",
        ),
        "eps_adjusted": FieldSourceConfig(
            field_name="eps_adjusted",
            available_sources=("akshare", "eastmoney"),
            preferred_source="akshare",
        ),
        "eps_deducted": FieldSourceConfig(
            field_name="eps_deducted",
            available_sources=("akshare", "eastmoney"),
            preferred_source="akshare",
        ),
        # BS 无 roa；JQ 无此字段
        "roa": FieldSourceConfig(
            field_name="roa",
            available_sources=("akshare", "eastmoney", "tushare"),
            preferred_source="akshare",
            cross_validate_threshold=0.02,
        ),
    },
)

# ---------------------------------------------------------------------------
# P2 — bond_yield
# EM 有 1y/5y/30y；AK 只返回 10y；10y 两家都有
# ---------------------------------------------------------------------------
BOND_YIELD_MERGE = TableMergeConfig(
    table_name="bond_yield",
    trust_order=("akshare", "eastmoney"),
    merge_storage=True,
    cross_validate_threshold=0.005,
    field_configs={
        "yield_1y": FieldSourceConfig(
            field_name="yield_1y",
            available_sources=("eastmoney",),
            preferred_source="eastmoney",
        ),
        "yield_5y": FieldSourceConfig(
            field_name="yield_5y",
            available_sources=("eastmoney",),
            preferred_source="eastmoney",
        ),
        "yield_10y": FieldSourceConfig(
            field_name="yield_10y",
            available_sources=("akshare", "eastmoney"),
            preferred_source="akshare",
            cross_validate_threshold=0.001,  # 国债收益率精度高，阈值低
        ),
        "yield_30y": FieldSourceConfig(
            field_name="yield_30y",
            available_sources=("eastmoney",),
            preferred_source="eastmoney",
        ),
    },
)

# ---------------------------------------------------------------------------
# P2 — stock_daily
# 所有源都提供核心 OHLCV；cross_validate 用于数据质量监控
# 特殊：TS 需要额外调用 daily_basic 才能取 turnover_rate
# ---------------------------------------------------------------------------
STOCK_DAILY_MERGE = TableMergeConfig(
    table_name="stock_daily",
    trust_order=(
        "tushare",
        "akshare",
    ),
    merge_storage=True,
    cross_validate_threshold=0.01,
    field_configs={
        # TS 缺 turnover_rate（需额外调用 daily_basic），其他源直接返回
        "turnover_rate": FieldSourceConfig(
            field_name="turnover_rate",
            available_sources=(
                "akshare",
                "eastmoney",
                "baostock",
                "joinquant",
                "efinance",
            ),
            preferred_source="akshare",
        ),
    },
)

# ---------------------------------------------------------------------------
# P3 — north_holdings
# change_ratio 只有 AK 有；hold_shares/hold_ratio/hold_amount 两家都有
# ---------------------------------------------------------------------------
NORTH_HOLDINGS_MERGE = TableMergeConfig(
    table_name="north_holdings",
    trust_order=("akshare", "eastmoney"),
    merge_storage=True,
    cross_validate_threshold=0.01,
    field_configs={
        "change_ratio": FieldSourceConfig(
            field_name="change_ratio",
            available_sources=("akshare",),
            preferred_source="akshare",
        ),
        "hold_shares": FieldSourceConfig(
            field_name="hold_shares",
            available_sources=("akshare", "eastmoney"),
            preferred_source="akshare",
        ),
        "hold_ratio": FieldSourceConfig(
            field_name="hold_ratio",
            available_sources=("akshare", "eastmoney"),
            preferred_source="akshare",
        ),
        "hold_amount": FieldSourceConfig(
            field_name="hold_amount",
            available_sources=("akshare", "eastmoney"),
            preferred_source="akshare",
        ),
    },
)

# ---------------------------------------------------------------------------
# P3 — north_money
# north_net_inflow/south_net_inflow 只有 AK+EM；TS 返回 combined（不能用）
# ---------------------------------------------------------------------------
NORTH_MONEY_MERGE = TableMergeConfig(
    table_name="north_money",
    trust_order=("akshare", "eastmoney", "tushare"),
    merge_storage=True,
    cross_validate_threshold=0.01,
    field_configs={
        "north_net_inflow": FieldSourceConfig(
            field_name="north_net_inflow",
            available_sources=("akshare", "eastmoney"),
            preferred_source="akshare",
        ),
        "south_net_inflow": FieldSourceConfig(
            field_name="south_net_inflow",
            available_sources=("akshare", "eastmoney"),
            preferred_source="akshare",
        ),
        # net_inflow 三家都有
    },
)

# ---------------------------------------------------------------------------
# P3 — shareholder（股东户数）
# num_shareholders_change / num_shareholders_change_pct 只有 AK+EM；JQ 无
# ---------------------------------------------------------------------------
SHAREHOLDER_MERGE = TableMergeConfig(
    table_name="shareholder",
    trust_order=("akshare", "eastmoney", "joinquant"),
    merge_storage=True,
    cross_validate_threshold=0.01,
    field_configs={
        "num_shareholders_change": FieldSourceConfig(
            field_name="num_shareholders_change",
            available_sources=("akshare", "eastmoney"),
            preferred_source="akshare",
        ),
        "num_shareholders_change_pct": FieldSourceConfig(
            field_name="num_shareholders_change_pct",
            available_sources=("akshare", "eastmoney"),
            preferred_source="akshare",
        ),
    },
)

# ---------------------------------------------------------------------------
# P2 — analyst_forecast
# num_analysts: AK→"均值"（字段名不同），EM→直接字段，JQ→inst_num
# 内部通过 field_mapping 处理列名差异；这里标记字段级来源
# ---------------------------------------------------------------------------
ANALYST_FORECAST_MERGE = TableMergeConfig(
    table_name="analyst_forecast",
    trust_order=("akshare", "eastmoney", "joinquant"),
    merge_storage=True,
    cross_validate_threshold=0.01,
    field_configs={
        # eps_mean 三家都有，只是内部字段名不同（field_mapping 处理）
    },
)

# ---------------------------------------------------------------------------
# 注册表
# ---------------------------------------------------------------------------
TABLE_MERGE_CONFIGS: dict[str, TableMergeConfig] = {
    "stock_valuation": STOCK_VALUATION_MERGE,
    "finance_indicators": FINANCE_INDICATORS_MERGE,
    "bond_yield": BOND_YIELD_MERGE,
    "stock_daily": STOCK_DAILY_MERGE,
    "north_holdings": NORTH_HOLDINGS_MERGE,
    "north_money": NORTH_MONEY_MERGE,
    "shareholder": SHAREHOLDER_MERGE,
    "analyst_forecast": ANALYST_FORECAST_MERGE,
}


def get_merge_config(table_name: str) -> TableMergeConfig | None:
    """根据表名查找 merge 配置。"""
    return TABLE_MERGE_CONFIGS.get(table_name)


def list_merge_tables() -> list[str]:
    """返回所有已配置 merge 的表名（按优先级排序）。"""
    return list(TABLE_MERGE_CONFIGS.keys())
