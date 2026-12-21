"""
数据质量评分卡 — 从完整性、准确性、时效性、一致性、可用性五个维度评分。

评分维度:
  1. 完整性 (25%):  数据覆盖率 (股票数 / 预期股票数, 空值率)
  2. 准确性 (35%):  多源交叉比对一致率
  3. 时效性 (20%):  最新数据日期距今天数
  4. 一致性 (10%):  连续交易日无跳跃, 涨跌幅正常范围
  5. 可用性 (10%):  源 API 响应成功率
"""

from __future__ import annotations


from qdata.core.config import PROJECT_ROOT as _QDATA_PROJECT_ROOT, TEMP_VALIDATION_DIR as _QDATA_TEMP_VALIDATION_DIR
PROJECT_ROOT = str(_QDATA_PROJECT_ROOT)
DEFAULT_OUTPUT_DIR = str(_QDATA_TEMP_VALIDATION_DIR)

from qdata.schemas import get_table_schema


def _color(val: str, color: str) -> str:
    codes = {
        "red": "31",
        "green": "32",
        "yellow": "33",
        "blue": "34",
        "cyan": "36",
        "bold": "1",
        "magenta": "35",
    }
    c = codes.get(color, "0")
    return f"\033[{c}m{val}\033[m"


_KNOWN_STALE: dict[str, str] = {
    "north_holdings": "East Money free API stopped updating individual stock holdings after 2024-08-16",
}


def _get_field_categories(
    table_name: str, parquet_columns: list[str]
) -> tuple[set[str], set[str], set[str]]:
    """Return (required_fields, optional_fields, missing_fields) based on schema definition.

    - required: fields in both schema and parquet (should have values)
    - optional: fields in parquet but not in schema (data source extension)
    - missing: fields in schema but not in parquet (not fetched)
    """
    table_schema = get_table_schema(table_name)
    if table_schema is None:
        # No schema definition - all fields are optional
        return set(), set(parquet_columns), set()

    schema_fields = set(table_schema.schema.keys())
    parquet_cols = set(parquet_columns)

    required = schema_fields & parquet_cols  # 必填：schema中有且parquet中也有
    optional = parquet_cols - schema_fields  # 可选：parquet中有但schema中没有
    missing = schema_fields - parquet_cols  # 缺失：schema中有但parquet中没有

    return required, optional, missing


def _score_bar(score: float, width: int = 20) -> str:
    if score != score:  # NaN
        return _color("░" * width, "red")
    clamped = max(0.0, min(1.0, float(score)))
    filled = int(round(clamped * width))
    bar = "█" * filled + "░" * (width - filled)
    color = "green" if clamped >= 0.9 else ("yellow" if clamped >= 0.7 else "red")
    return _color(bar, color)


