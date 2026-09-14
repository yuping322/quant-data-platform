"""参数与输出归一化框架。

## 设计目标

统一所有 data adapter 的入参格式和出参格式，调用方只需遵循一种标准。
新增 adapter 时，只需填写映射表即可接入，无需在方法体内逐行转换。

## 规范标准

### 入参规范 (Adapters MUST accept)

| 参数            | 标准格式                            | 说明                    |
|----------------|-------------------------------------|-------------------------|
| symbol         | "000001.XSHE" / "600000.XSHG"       | 含交易所后缀，XN* 格式  |
| start/end_date | "2024-01-15" (YYYY-MM-DD)           | 字符串或 None           |
| adjust         | "qfq" / "hfq" / "none"              | 前复权/后复权/不复权    |
| freq           | "1min" / "5min" / "15min" / "30min" / "60min" | 分钟频率      |
| period         | "quarterly" / "annual" / "ttm"      | 报告周期                |
| industry_level | "sw_l1" / "sw_l2" / "sw_l3"         | 行业分类级别            |
| table          | "income" / "balance" / "cashflow"   | 财务报表类型            |

### 出参规范 (Adapters MUST return)

| 指标           | 标准单位/格式                       | 说明                     |
|---------------|-------------------------------------|--------------------------|
| open/high/low/close | 元                             | 每股价格                  |
| volume        | 股 (不是手)                         | 成交量                    |
| amount        | 元 (不是万元/千元)                  | 成交额                    |
| market_cap 等 | 元 (不是万元)                       | 市值                      |
| turnover_rate | 小数 (0.05 = 5%)                    | 换手率                    |
| roe/roa 等    | 小数 (0.15 = 15%)                   | 财务比率                  |
| date index    | DatetimeIndex (UTC-naive)           | 时区无关                  |
| 列名           | 英文 (open, high, low, close, volume, amount) |           |

## 使用方式

### 新 adapter 接入（三步）

```python
from ..data.normalize import ParamNormalizer, OutputNormalizer

class MyAdapter(AbstractDataSource):

    _PARAM_ADJUST = {"qfq": "pre", "hfq": "post", "none": "none"}
    _PARAM_FREQ   = {"1min": "1m", "5min": "5m", "15min": "15m", "30min": "30m", "60min": "60m"}

    def __init__(self):
        self.norm = ParamNormalizer(
            adjust_map=self._PARAM_ADJUST,
            freq_map=self._PARAM_FREQ,
            symbol_fn=self._to_provider_symbol,
        )
        self.out = OutputNormalizer()

    def get_stock_daily(self, symbol, start_date=None, end_date=None, ...):
        sym = self.norm.symbol(symbol)
        sd  = self.norm.date(start_date)
        ed  = self.norm.date(end_date)
        adj = self.norm.adjust(adjust)

        df = self._call_api(sym, sd, ed, adj)
        return self.out.ohlcv(df)
```

### 非标准映射的特殊处理

如果某个 API 需要非标准格式（如 AKShare 不同 API 需要不同 symbol 格式），
可在 ParamNormalizer 上注册具名映射:

```python
self.norm = ParamNormalizer(
    adjust_map={...},
    symbol_fn={
        "daily":     self._sym_em,      # "000001"
        "financial": self._sym_em_full, # "SZ000001"
        "tx":        self._sym_tx,      # "sz000001"
    },
)
# 用法: self.norm.symbol(symbol, context="daily")
```
"""

from __future__ import annotations

import logging
from collections.abc import Callable  # noqa: TC003
from typing import Any

import pandas as pd

from qdata.schemas import get_table_schema

logger = logging.getLogger(__name__)


# =============================================================================
# ParamNormalizer — 入参归一化
# =============================================================================


class ParamNormalizer:
    """将标准入参转换为 adapter 特定格式。

    每个 adapter 在 __init__ 中创建实例，传入映射规则。
    方法入口使用 `self.norm.xxx()` 进行转换。
    """

    def __init__(  # noqa: PLR0913
        self,
        adjust_map: dict[str, Any] | None = None,
        freq_map: dict[str, Any] | None = None,
        period_map: dict[str, Any] | None = None,
        industry_level_map: dict[str, Any] | None = None,
        table_map: dict[str, Any] | None = None,
        symbol_fn: Callable[[str], str] | dict[str, Callable[[str], str]] | None = None,
        date_fn: Callable[[str | None], str | None] | None = None,
        # Output normalization helpers (座标统一)
        amount_to_yuan_multiplier: float = 1.0,
        market_cap_to_yuan_multiplier: float = 1.0,
        volume_to_share_multiplier: int = 1,
        pct_cols_to_decimal: list[str] | None = None,
    ):
        self._adjust_map = adjust_map or {}
        self._freq_map = freq_map or {}
        self._period_map = period_map or {}
        self._industry_level_map = industry_level_map or {}
        self._table_map = table_map or {}
        self._symbol_fn = symbol_fn

        self._date_fn = date_fn or (lambda d: d.replace("-", "") if d else None)

        # Unit correction multipliers
        self._amount_mult = amount_to_yuan_multiplier
        self._mcap_mult = market_cap_to_yuan_multiplier
        self._vol_mult = volume_to_share_multiplier
        if self._vol_mult < 0:
            # signal: recompute instead of multiply (volume from amount/close, etc.)
            self._vol_mult = abs(self._vol_mult)

        self._pct_cols = pct_cols_to_decimal or [
            "turnover_rate",
            "roe",
            "roa",
            "gross_profit_margin",
            "net_profit_margin",
            "debt_to_asset",
        ]

    # ── symbol ──────────────────────────────────────────────────────────

    def symbol(
        self, s: str | list[str] | None, context: str = "default"
    ) -> str | list[str] | None:
        """标准化股票代码。

        如果 symbol_fn 是 dict，按 context 选择映射函数。
        """
        if s is None:
            return None
        if isinstance(s, list):
            return [self.symbol(item, context=context) for item in s]

        fn = self._resolve_fn(self._symbol_fn, context)
        if fn is not None:
            return fn(s)
        # Default: strip exchange suffix
        if "." in s:
            return s.split(".", maxsplit=1)[0]
        return s

    # ── date ────────────────────────────────────────────────────────────

    def date(self, d: str | None) -> str | None:
        """标准化日期格式。"""
        if d is None:
            return None
        return self._date_fn(d)

    def date_range(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> tuple[str | None, str | None]:
        """标准化日期范围。"""
        return self.date(start_date), self.date(end_date)

    # ── adjust ──────────────────────────────────────────────────────────

    def adjust(self, a: str | None) -> Any:
        """标准化复权类型。"""
        if a is None:
            return None
        return self._adjust_map.get(a, a)

    # ── freq ────────────────────────────────────────────────────────────

    def freq(self, f: str | None) -> Any:
        """标准化分钟频率。"""
        if f is None:
            return None
        return self._freq_map.get(f, f)

    # ── period ──────────────────────────────────────────────────────────

    def period(self, p: str | None) -> Any:
        """标准化报告周期。"""
        if p is None:
            return None
        return self._period_map.get(p, p)

    def filter_by_period(
        self,
        df: pd.DataFrame,
        period: str | None,
    ) -> pd.DataFrame:
        """对 DataFrame 做 period 过滤（annual/ttm）。"""
        if df is None or df.empty or period is None:
            return pd.DataFrame() if df is None else df

        valid_periods = {"quarterly", "annual", "ttm"}
        if period not in valid_periods:
            return df

        idx = (
            df.index if isinstance(df.index, pd.DatetimeIndex) else pd.DatetimeIndex([])
        )
        if isinstance(idx, pd.DatetimeIndex) and len(idx) > 0:
            if period == "annual":
                return df[idx.month == 12]
            if period == "ttm":
                return df.tail(4)
        return df

    # ── industry_level ──────────────────────────────────────────────────

    def industry_level(self, level: str | None) -> Any:
        """标准化行业分类级别。"""
        if level is None:
            return None
        return self._industry_level_map.get(level, level)

    # ── table ───────────────────────────────────────────────────────────

    def table(self, t: str | None) -> Any:
        """标准化财务报表类型。"""
        if t is None:
            return None
        return self._table_map.get(t, t)

    # ── output unit correction ──────────────────────────────────────────

    def _correct_amount_unit(
        self, df: pd.DataFrame, col: str = "amount"
    ) -> pd.DataFrame:
        if self._amount_mult != 1.0 and col in df.columns:
            df[col] = df[col].astype(float) * self._amount_mult
        return df

    def _correct_market_cap_unit(self, df: pd.DataFrame) -> pd.DataFrame:
        for col in ["market_cap", "circulating_market_cap"]:
            if self._mcap_mult != 1.0 and col in df.columns:
                df[col] = df[col].astype(float) * self._mcap_mult
        return df

    def _correct_volume_to_shares(
        self, df: pd.DataFrame, col: str | None = None
    ) -> pd.DataFrame:
        search_cols = [col] if col else ["volume", "vol"]
        for c in search_cols:
            if c in df.columns:
                if self._vol_mult != 1:
                    df[c] = df[c].astype(float) * self._vol_mult
                break
        return df

    def _correct_pct_to_decimal(self, df: pd.DataFrame) -> pd.DataFrame:
        for col in self._pct_cols:
            if col in df.columns:
                df[col] = df[col].astype(float) / 100.0
        return df

    # ── helpers ─────────────────────────────────────────────────────────

    @staticmethod
    def _resolve_fn(
        fn: Callable | dict[str, Callable] | None, context: str
    ) -> Callable | None:
        if fn is None:
            return None
        if isinstance(fn, dict):
            return fn.get(context, None)
        return fn


# =============================================================================
# OutputNormalizer — 出参归一化
# =============================================================================


class OutputNormalizer:
    """将 adapter 返回的 DataFrame 归一到标准格式。

    标准格式:
    - index: DatetimeIndex (UTC-naive), sorted
    - amount 单位: 元
    - market_cap 单位: 元
    - volume 单位: 股
    - 比率: 小数 (0.05 而非 5%)
    - 列名: 英文 (open, high, low, close, volume, amount)
    """

    @staticmethod
    def set_datetime_index(
        df: pd.DataFrame,
        date_col: str = "date",
        drop: bool = True,  # noqa: FBT001,FBT002
    ) -> pd.DataFrame:
        """将日期列转为 DatetimeIndex，去时区，排序。"""
        if df is None or df.empty:
            return pd.DataFrame()
        df = df.copy()
        if date_col in df.columns:
            df[date_col] = pd.to_datetime(df[date_col], errors="coerce")
            # Remove timezone info
            if hasattr(df[date_col].dtype, "tz") and df[date_col].dtype.tz is not None:
                df[date_col] = df[date_col].dt.tz_localize(None)
            if drop:
                df = df.set_index(date_col)
            else:
                df.index = pd.DatetimeIndex(df[date_col])
        if isinstance(df.index, pd.DatetimeIndex):
            # Make UTC-naive
            if df.index.tz is not None:
                df.index = df.index.tz_localize(None)
        else:
            df.index = pd.DatetimeIndex(df.index)
        return df.sort_index()

    @staticmethod
    def to_numeric(
        df: pd.DataFrame,
        cols: list[str],
    ) -> pd.DataFrame:
        """将指定列转为数值类型。"""
        for col in cols:
            if col in df.columns:
                df[col] = pd.to_numeric(df[col], errors="coerce")
        return df

    @staticmethod
    def rename_cols(
        df: pd.DataFrame,
        mapping: dict[str, str],
    ) -> pd.DataFrame:
        """按 mapping 重命名列。"""
        if df is None or df.empty:
            return pd.DataFrame()
        existing = {k: v for k, v in mapping.items() if k in df.columns}
        return df.rename(columns=existing)

    @staticmethod
    def fill_optional_cols(
        df: pd.DataFrame,
        cols: list[str],
        fill_value: Any = 0.0,
    ) -> pd.DataFrame:
        """填充缺失的可选列。"""
        for col in cols:
            if col not in df.columns:
                df[col] = fill_value
        return df

    # 上游各种日期列名 → 统一归一为 'date' 的默认优先序
    DATE_COLUMN_CANDIDATES: tuple[str, ...] = (
        "date",
        "end_date",
        "ann_date",
        "trade_date",
        "report_date",
    )

    @staticmethod
    def resolve_date_column(
        df: pd.DataFrame,
        *,
        prefer: tuple[str, ...] = DATE_COLUMN_CANDIDATES,
        drop: tuple[str, ...] = (),
    ) -> pd.DataFrame:
        """把上游各种日期列名统一归一为 'date'。

        规则：
        - 'date' 已存在 → 原样返回（避免 rename 产生重名列）
        - 否则按 prefer 顺序取第一个存在于 df.columns 的候选列 rename 为 'date'
        - 未被选中的候选列保留不动（调用方决定是否 drop / 另作 rename）
        - drop 中列出的列在 rename 之后删除（用于 "end_date 胜出则丢弃 ann_date"
          这类调用点；若 ann_date 被选中为 date 源则它已不存在，drop 为 no-op）
        """
        if df is None or df.empty:
            return df
        if "date" not in df.columns:
            for src in prefer:
                if src in df.columns and src != "date":
                    df = df.rename(columns={src: "date"})
                    break
        drop_existing = [c for c in drop if c in df.columns]
        if drop_existing:
            df = df.drop(columns=drop_existing)
        return df

    @staticmethod
    def filter_to_schema(
        df: pd.DataFrame,
        table_name: str,
        *,
        keep_extra: tuple[str, ...] = (),
    ) -> pd.DataFrame:
        """按注册 schema 过滤输出列（列契约的唯一事实源在 schemas）。

        - 白名单 = get_table_schema(table_name).schema.keys() ∪ keep_extra
        - df 中存在但不在白名单的列：logger.warning 后丢弃
          （模式 C "映射了但被静默过滤" 的运行时告警，不再静默）
        - schema 有但 df 没有的列：不补（交集语义，缺失由下游/质量门发现）
        - 表未注册：抛 KeyError，强制先注册再使用（杜绝野表白名单）
        """
        schema_def = get_table_schema(table_name)
        if schema_def is None:
            msg = (
                f"filter_to_schema: table '{table_name}' 未在 schemas 注册，"
                f"请先注册 schema 再使用 schema 驱动过滤"
            )
            raise KeyError(msg)
        allowed = set(schema_def.schema) | set(keep_extra)
        dropped = [c for c in df.columns if c not in allowed]
        if dropped:
            logger.warning(
                "filter_to_schema(%s): 丢弃 schema 外列 %s", table_name, dropped
            )
        return df[[c for c in df.columns if c in allowed]]


# =============================================================================
# 预定义映射 — 新 adapter 直接引用
# =============================================================================

# 默认: 大部分 API 直接接受这三个值
ADJUST_DEFAULT: dict[str, Any] = {"qfq": "qfq", "hfq": "hfq", "none": ""}

# 默认: 大部分 API 接受数字字符串
FREQ_DEFAULT: dict[str, str] = {
    "1min": "1",
    "5min": "5",
    "15min": "15",
    "30min": "30",
    "60min": "60",
}

# eFinance / TickFlow 风格: 带单位的字符串
FREQ_WITH_UNIT: dict[str, str] = {
    "1min": "1m",
    "5min": "5m",
    "15min": "15m",
    "30min": "30m",
    "60min": "60m",
}

# eFinance: int 值
FREQ_INT: dict[str, int] = {
    "1min": 1,
    "5min": 5,
    "15min": 15,
    "30min": 30,
    "60min": 60,
}

# Mootdx: 非标准数值
FREQ_MOOTDX: dict[str, int] = {
    "1min": 8,
    "5min": 0,
    "15min": 1,
    "30min": 2,
    "60min": 3,
}

# BaoStock: 数字 adjust
ADJUST_BAOSTOCK: dict[str, str] = {"qfq": "2", "hfq": "1", "none": "3"}

# eFinance: int adjust
ADJUST_EFINANCE: dict[str, int] = {"qfq": 1, "hfq": 2, "none": 0}

# Mootdx: None 表示不复权
ADJUST_MOOTDX: dict[str, Any] = {"qfq": "qfq", "hfq": "hfq", "none": None}

# Lixinger: 英文关键词
ADJUST_LIXINGER: dict[str, str] = {
    "qfq": "fc_rights",
    "hfq": "bc_rights",
    "none": "ex_rights",
}

# TickFlow: 英文描述
ADJUST_TICKFLOW: dict[str, str] = {
    "qfq": "forward",
    "hfq": "backward",
    "none": "none",
}

# JoinQuant / RiceQuant: pre/post
ADJUST_JQ: dict[str, str] = {"qfq": "pre", "hfq": "post", "none": "none"}

# Tushare: symbol → "000001.SZ" (canonical format)
ADJUST_TUSHARE: dict[str, str] = {"qfq": "qfq", "hfq": "hfq", "none": ""}

# Tushare: amount 千元 → 元 multiplier
TUSHARE_AMOUNT_MULTIPLIER = 1000.0

# Tushare: market_cap 万元 → 元 multiplier
TUSHARE_MCAP_MULTIPLIER = 10000.0

# Tushare: volume 手 → 股 multiplier (Tushare pro_bar returns volume in 手)
TUSHARE_VOLUME_MULTIPLIER = 100

# 默认 OHLCV 列名
OHLCV_COLS = ["open", "high", "low", "close", "volume", "amount"]

# 默认 OHLCV 数值列
OHLCV_NUMERIC = list(OHLCV_COLS)
