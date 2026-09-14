"""
Centralized type definitions for the entire framework.

Includes integration types (formerly in types_integration.py):
BacktestResult, MiningResult, GenerationResult, CompilationResult,
ABC interfaces, and Protocol interfaces.
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from datetime import datetime
from enum import Enum
from pathlib import Path
from typing import Any, Literal, Protocol, TypedDict, runtime_checkable

import pandas as pd

# =====================================================================
# Standard data types (preserved from original)
# =====================================================================


class OHLCV(TypedDict):
    date: datetime
    open: float
    high: float
    low: float
    close: float
    volume: float
    amount: float


@dataclass
class IndicatorResult:
    value: float
    status: str
    message: str | None = None


@dataclass
class Signal:
    date: datetime
    signal_type: str
    direction: str
    strength: float
    metadata: dict[str, Any]


@dataclass
class FactorValue:
    date: datetime
    factor_name: str
    value: float


@dataclass
class VolatilityResult:
    volatility: float
    atr: float
    atr_ratio: float

    def __getitem__(self, key: str) -> Any:
        return getattr(self, key)


@dataclass
class DrawdownResult:
    max_drawdown: float
    start_date: Any
    end_date: Any
    recovery_days: int

    def __getitem__(self, key: str) -> Any:
        return getattr(self, key)


# =====================================================================
# Enums
# =====================================================================


class EventType(str, Enum):
    PRE_MARKET = "pre_market"
    INTRADAY = "intraday"
    BAR = "bar"
    AFTER_HOURS = "after_hours"
    SCAN_ONCE = "scan_once"


# =====================================================================
# Real-time / Data Pipeline Types
# =====================================================================


@dataclass
class TickEvent:
    symbol: str
    price: float
    volume: int
    amount: float
    timestamp: datetime
    direction: str = "neutral"


@dataclass
class BarEvent:
    symbol: str
    freq: str
    open: float
    high: float
    low: float
    close: float
    volume: float
    amount: float
    timestamp: datetime
    completed: bool = True


@dataclass
class QuoteEvent:
    symbol: str
    price: float
    open: float
    high: float
    low: float
    last_close: float
    volume: float
    amount: float
    bid: list[tuple[float, float]] = field(default_factory=list)
    ask: list[tuple[float, float]] = field(default_factory=list)
    timestamp: datetime = field(default_factory=datetime.now)


# =====================================================================
# Signal Layer Types
# =====================================================================


@dataclass
class SignalResult:
    symbol: str
    signal_name: str
    signal_type: str
    direction: str
    strength: float
    date: Any
    metadata: dict[str, Any] = field(default_factory=dict)

    def invert(self) -> SignalResult:
        if self.direction == "buy":
            new_dir = "sell"
        elif self.direction == "sell":
            new_dir = "buy"
        else:
            new_dir = self.direction
        return SignalResult(
            symbol=self.symbol,
            signal_name=self.signal_name,
            signal_type=self.signal_type,
            direction=new_dir,
            strength=self.strength,
            date=self.date,
            metadata=self.metadata,
        )


# =====================================================================
# Voting / Decision Types
# =====================================================================


@dataclass
class VoteSummary:
    symbol: str
    total_signals: int
    buy_count: int
    sell_count: int
    hold_count: int
    buy_weighted_score: float
    sell_weighted_score: float
    buy_signals: list[dict[str, Any]] = field(default_factory=list)
    sell_signals: list[dict[str, Any]] = field(default_factory=list)
    hold_signals: list[dict[str, Any]] = field(default_factory=list)
    signal_breakdown: dict[str, str] = field(default_factory=dict)

    @classmethod
    def empty(cls, symbol: str) -> VoteSummary:
        return cls(
            symbol=symbol,
            total_signals=0,
            buy_count=0,
            sell_count=0,
            hold_count=0,
            buy_weighted_score=0,
            sell_weighted_score=0,
        )


@dataclass
class WindowedVoteSummary:
    full: VoteSummary
    last_3m: VoteSummary
    last_week: VoteSummary
    last_day: VoteSummary


@dataclass
class TradingDecision:
    direction: str
    confidence: float
    reasons: list[str] = field(default_factory=list)
    warnings: list[str] = field(default_factory=list)
    top_buy: list[dict[str, Any]] = field(default_factory=list)
    top_sell: list[dict[str, Any]] = field(default_factory=list)


# =====================================================================
# Position Types
# =====================================================================


@dataclass
class Position:
    symbol: str
    entry_price: float = 0.0
    entry_date: str = ""
    quantity: float = 0.0
    current_price: float = 0.0


@dataclass
class PositionUpdate:
    symbol: str
    action: str
    reason: str = ""
    confidence: float = 0.0
    triggered_signals: list[dict[str, Any]] = field(default_factory=list)
    current_state: str = "normal"


# =====================================================================
# Scan Result (moved from timing_engine/engine.py)
# =====================================================================


@dataclass
class ScanResult:
    symbol: str
    timestamp: str
    minute_signals: list[SignalResult] = field(default_factory=list)
    minute_summary: VoteSummary | None = None
    minute_decision: TradingDecision | None = None
    daily_signals: list[SignalResult] = field(default_factory=list)
    daily_summary: VoteSummary | None = None
    daily_decision: TradingDecision | None = None
    daily_windowed_summary: WindowedVoteSummary | None = None
    position_updates: list[PositionUpdate] = field(default_factory=list)
    direction: str = "neutral"
    confidence: float = 0.0

    def calc_direction(self) -> None:
        minute_dir = (
            self.minute_decision.direction if self.minute_decision else "neutral"
        )
        daily_dir = self.daily_decision.direction if self.daily_decision else "neutral"
        dir_score = {"bullish": 1, "bearish": -1, "neutral": 0}
        total = dir_score.get(minute_dir, 0) + dir_score.get(daily_dir, 0)
        if total > 0:
            self.direction = "bullish"
        elif total < 0:
            self.direction = "bearish"
        else:
            self.direction = "neutral"
        conf_values = []
        if self.minute_decision and self.minute_decision.direction != "neutral":
            conf_values.append(self.minute_decision.confidence)
        if self.daily_decision and self.daily_decision.direction != "neutral":
            conf_values.append(self.daily_decision.confidence)
        if not conf_values:
            if self.minute_decision:
                conf_values.append(self.minute_decision.confidence)
            if self.daily_decision:
                conf_values.append(self.daily_decision.confidence)
        self.confidence = sum(conf_values) / len(conf_values) if conf_values else 0.0


@dataclass
class ResonanceResult:
    pair_name: str
    signal_a: str
    signal_b: str
    direction: str
    confidence: float
    description: str = ""
    detail_a: dict[str, Any] = field(default_factory=dict)
    detail_b: dict[str, Any] = field(default_factory=dict)


@dataclass
class VoteThresholds:
    bullish_multiplier: float = 2.0
    bearish_multiplier: float = 2.0
    min_buy_signals: int = 3
    min_sell_signals: int = 3
    strength_threshold: float = 0.3


@dataclass
class PositionRule:
    signal_name: str
    from_direction: str | None
    to_direction: str | None
    action: str
    reason: str


# =====================================================================
# Integration Types (formerly in types_integration.py)
# =====================================================================

# ── Sub-dataclasses for BacktestResult ──────────────────────────────


@dataclass
class BenchmarkMetrics:
    alpha: float = 0.0
    beta: float = 0.0
    information_ratio: float = 0.0
    tracking_error: float = 0.0
    up_capture: float = 0.0
    down_capture: float = 0.0
    treynor_ratio: float = 0.0
    relative_drawdown: float = 0.0
    benchmark_returns: list[float] = field(default_factory=list)


@dataclass
class PeriodBreakdownMetrics:
    monthly_returns: dict[str, float] = field(default_factory=dict)
    yearly_returns: dict[str, float] = field(default_factory=dict)
    monthly_win_rate: float = 0.0
    best_month: tuple[str, float] = ("", 0.0)
    worst_month: tuple[str, float] = ("", 0.0)


@dataclass
class RollingMetricsResult:
    rolling_sharpe: list[float] = field(default_factory=list)
    rolling_volatility: list[float] = field(default_factory=list)
    rolling_drawdown: list[float] = field(default_factory=list)
    rolling_win_rate: list[float] = field(default_factory=list)
    rolling_dates: list[str] = field(default_factory=list)


@dataclass
class TradeAnalysisMetrics:
    trade_analysis: dict[str, Any] = field(default_factory=dict)


@dataclass
class StatisticalMetrics:
    sharpe_ci_lower: float = 0.0
    sharpe_ci_upper: float = 0.0
    annual_return_ci_lower: float = 0.0
    annual_return_ci_upper: float = 0.0
    return_t_stat: float = 0.0
    return_p_value: float = 0.0


@dataclass
class BacktestConfigData:
    initial_capital: float = 1_000_000
    commission: float = 0.0003
    slippage: float = 0.0
    n_quantiles: int = 5
    direction: str = "long"
    size: float = 0.1
    risk_free_rate: float = 0.03


@dataclass
class FactorQualitySummary:
    """因子质量摘要 — 从 evaluation 传递给 backtesting 的轻量摘要"""

    factor_name: str
    ic_ir: float
    ic_mean: float
    quality_status: str  # "PASSED" | "WARNING" | "FAILED"
    overfitting_score: float = 0.0
    turnover_ratio: float = 0.0
    score: float = 0.0
    grade: str = ""


@dataclass
class SharedAnalysisConfig:
    """共享分析配置 — 防止 evaluation 和 backtesting 的 config 漂移"""

    risk_free_rate: float = 0.03
    rolling_window: int = 60
    periods: list[int] = field(default_factory=lambda: [1, 5, 10, 20])
    commission: float = 0.0003
    stamp_tax: float = 0.0005
    slippage: float = 0.0


# ── Result Dataclasses ─────────────────────────────────────────────────


@dataclass
class BacktestResult:
    total_return: float
    annual_return: float
    sharpe_ratio: float
    max_drawdown: float
    win_rate: float
    equity_curve: list[float]
    trades: int = 0
    calmar_ratio: float = 0.0
    volatility: float = 0.0
    metrics: dict[str, float] = field(default_factory=dict)

    # Composed sub-dataclasses
    benchmark: BenchmarkMetrics = field(default_factory=BenchmarkMetrics)
    period: PeriodBreakdownMetrics = field(default_factory=PeriodBreakdownMetrics)
    rolling: RollingMetricsResult = field(default_factory=RollingMetricsResult)
    trade: TradeAnalysisMetrics = field(default_factory=TradeAnalysisMetrics)
    stats: StatisticalMetrics = field(default_factory=StatisticalMetrics)
    config_data: BacktestConfigData = field(default_factory=BacktestConfigData)

    # Monitoring alerts (typed as list[MonitoringAlert] when evaluation is available)
    monitoring_alerts: list[dict[str, Any]] = field(default_factory=list)

    # Metadata
    backtest_id: str = ""
    timestamp: str = ""
    equity_dates: list[str] = field(default_factory=list)
    run_config: dict[str, Any] = field(default_factory=dict)

    # Daily return series
    daily_returns: list[float] = field(default_factory=list)
    daily_return_dates: list[str] = field(default_factory=list)
    daily_holdings_count: list[int] = field(default_factory=list)
    factor_quality: FactorQualitySummary | None = None

    # Layer 2 — drawdown detail (from compute_max_drawdown / calculate_ulcer_index)
    drawdown_start_date: Any = None
    drawdown_end_date: Any = None
    recovery_days: int = 0
    ulcer_index: float = 0.0
    downside_deviation: float = 0.0

    # ── Backward-compatible flat field accessors ──

    @property
    def benchmark_returns(self) -> list[float]:
        return self.benchmark.benchmark_returns

    @benchmark_returns.setter
    def benchmark_returns(self, value: list[float]) -> None:
        self.benchmark.benchmark_returns = value

    @property
    def alpha(self) -> float:
        return self.benchmark.alpha

    @alpha.setter
    def alpha(self, value: float) -> None:
        self.benchmark.alpha = value

    @property
    def beta(self) -> float:
        return self.benchmark.beta

    @beta.setter
    def beta(self, value: float) -> None:
        self.benchmark.beta = value

    @property
    def information_ratio(self) -> float:
        return self.benchmark.information_ratio

    @information_ratio.setter
    def information_ratio(self, value: float) -> None:
        self.benchmark.information_ratio = value

    @property
    def tracking_error(self) -> float:
        return self.benchmark.tracking_error

    @tracking_error.setter
    def tracking_error(self, value: float) -> None:
        self.benchmark.tracking_error = value

    @property
    def up_capture(self) -> float:
        return self.benchmark.up_capture

    @up_capture.setter
    def up_capture(self, value: float) -> None:
        self.benchmark.up_capture = value

    @property
    def down_capture(self) -> float:
        return self.benchmark.down_capture

    @down_capture.setter
    def down_capture(self, value: float) -> None:
        self.benchmark.down_capture = value

    @property
    def treynor_ratio(self) -> float:
        return self.benchmark.treynor_ratio

    @treynor_ratio.setter
    def treynor_ratio(self, value: float) -> None:
        self.benchmark.treynor_ratio = value

    @property
    def relative_drawdown(self) -> float:
        return self.benchmark.relative_drawdown

    @relative_drawdown.setter
    def relative_drawdown(self, value: float) -> None:
        self.benchmark.relative_drawdown = value

    @property
    def monthly_returns(self) -> dict[str, float]:
        return self.period.monthly_returns

    @monthly_returns.setter
    def monthly_returns(self, value: dict[str, float]) -> None:
        self.period.monthly_returns = value

    @property
    def yearly_returns(self) -> dict[str, float]:
        return self.period.yearly_returns

    @yearly_returns.setter
    def yearly_returns(self, value: dict[str, float]) -> None:
        self.period.yearly_returns = value

    @property
    def monthly_win_rate(self) -> float:
        return self.period.monthly_win_rate

    @monthly_win_rate.setter
    def monthly_win_rate(self, value: float) -> None:
        self.period.monthly_win_rate = value

    @property
    def best_month(self) -> tuple[str, float]:
        return self.period.best_month

    @best_month.setter
    def best_month(self, value: tuple[str, float]) -> None:
        self.period.best_month = value

    @property
    def worst_month(self) -> tuple[str, float]:
        return self.period.worst_month

    @worst_month.setter
    def worst_month(self, value: tuple[str, float]) -> None:
        self.period.worst_month = value

    @property
    def rolling_sharpe(self) -> list[float]:
        return self.rolling.rolling_sharpe

    @rolling_sharpe.setter
    def rolling_sharpe(self, value: list[float]) -> None:
        self.rolling.rolling_sharpe = value

    @property
    def rolling_volatility(self) -> list[float]:
        return self.rolling.rolling_volatility

    @rolling_volatility.setter
    def rolling_volatility(self, value: list[float]) -> None:
        self.rolling.rolling_volatility = value

    @property
    def rolling_drawdown(self) -> list[float]:
        return self.rolling.rolling_drawdown

    @rolling_drawdown.setter
    def rolling_drawdown(self, value: list[float]) -> None:
        self.rolling.rolling_drawdown = value

    @property
    def rolling_win_rate(self) -> list[float]:
        return self.rolling.rolling_win_rate

    @rolling_win_rate.setter
    def rolling_win_rate(self, value: list[float]) -> None:
        self.rolling.rolling_win_rate = value

    @property
    def rolling_dates(self) -> list[str]:
        return self.rolling.rolling_dates

    @rolling_dates.setter
    def rolling_dates(self, value: list[str]) -> None:
        self.rolling.rolling_dates = value

    @property
    def trade_analysis(self) -> dict[str, Any]:
        return self.trade.trade_analysis

    @trade_analysis.setter
    def trade_analysis(self, value: dict[str, Any]) -> None:
        self.trade.trade_analysis = value

    @property
    def sharpe_ci_lower(self) -> float:
        return self.stats.sharpe_ci_lower

    @sharpe_ci_lower.setter
    def sharpe_ci_lower(self, value: float) -> None:
        self.stats.sharpe_ci_lower = value

    @property
    def sharpe_ci_upper(self) -> float:
        return self.stats.sharpe_ci_upper

    @sharpe_ci_upper.setter
    def sharpe_ci_upper(self, value: float) -> None:
        self.stats.sharpe_ci_upper = value

    @property
    def annual_return_ci_lower(self) -> float:
        return self.stats.annual_return_ci_lower

    @annual_return_ci_lower.setter
    def annual_return_ci_lower(self, value: float) -> None:
        self.stats.annual_return_ci_lower = value

    @property
    def annual_return_ci_upper(self) -> float:
        return self.stats.annual_return_ci_upper

    @annual_return_ci_upper.setter
    def annual_return_ci_upper(self, value: float) -> None:
        self.stats.annual_return_ci_upper = value

    @property
    def return_t_stat(self) -> float:
        return self.stats.return_t_stat

    @return_t_stat.setter
    def return_t_stat(self, value: float) -> None:
        self.stats.return_t_stat = value

    @property
    def return_p_value(self) -> float:
        return self.stats.return_p_value

    @return_p_value.setter
    def return_p_value(self, value: float) -> None:
        self.stats.return_p_value = value

    @property
    def has_critical_alerts(self) -> bool:
        """是否有严重监控告警"""
        return any(
            alert.get("severity", "") == "critical" for alert in self.monitoring_alerts
        )

    # ── Serialization ──

    def to_dict(self) -> dict[str, Any]:
        return {
            "total_return": self.total_return,
            "annual_return": self.annual_return,
            "sharpe_ratio": self.sharpe_ratio,
            "max_drawdown": self.max_drawdown,
            "win_rate": self.win_rate,
            "equity_curve": self.equity_curve,
            "trades": self.trades,
            "calmar_ratio": self.calmar_ratio,
            "volatility": self.volatility,
            "metrics": self.metrics,
            "backtest_id": self.backtest_id,
            "timestamp": self.timestamp,
            "equity_dates": self.equity_dates,
            "run_config": self.run_config,
            "monitoring_alerts": self.monitoring_alerts,
            "daily_returns": self.daily_returns,
            "daily_return_dates": self.daily_return_dates,
            "daily_holdings_count": self.daily_holdings_count,
            "benchmark_returns": self.benchmark.benchmark_returns,
            "alpha": self.benchmark.alpha,
            "beta": self.benchmark.beta,
            "information_ratio": self.benchmark.information_ratio,
            "tracking_error": self.benchmark.tracking_error,
            "up_capture": self.benchmark.up_capture,
            "down_capture": self.benchmark.down_capture,
            "treynor_ratio": self.benchmark.treynor_ratio,
            "relative_drawdown": self.benchmark.relative_drawdown,
            "monthly_returns": self.period.monthly_returns,
            "yearly_returns": self.period.yearly_returns,
            "monthly_win_rate": self.period.monthly_win_rate,
            "best_month": list(self.period.best_month)
            if self.period.best_month[0]
            else ("", 0.0),
            "worst_month": list(self.period.worst_month)
            if self.period.worst_month[0]
            else ("", 0.0),
            "rolling_sharpe": self.rolling.rolling_sharpe,
            "rolling_volatility": self.rolling.rolling_volatility,
            "rolling_drawdown": self.rolling.rolling_drawdown,
            "rolling_win_rate": self.rolling.rolling_win_rate,
            "rolling_dates": self.rolling.rolling_dates,
            "trade_analysis": self.trade.trade_analysis,
            "sharpe_ci_lower": self.stats.sharpe_ci_lower,
            "sharpe_ci_upper": self.stats.sharpe_ci_upper,
            "annual_return_ci_lower": self.stats.annual_return_ci_lower,
            "annual_return_ci_upper": self.stats.annual_return_ci_upper,
            "return_t_stat": self.stats.return_t_stat,
            "return_p_value": self.stats.return_p_value,
            "drawdown_start_date": str(self.drawdown_start_date)
            if self.drawdown_start_date
            else None,
            "drawdown_end_date": str(self.drawdown_end_date)
            if self.drawdown_end_date
            else None,
            "recovery_days": self.recovery_days,
            "ulcer_index": self.ulcer_index,
            "downside_deviation": self.downside_deviation,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> BacktestResult:
        core_keys = {
            "total_return",
            "annual_return",
            "sharpe_ratio",
            "max_drawdown",
            "win_rate",
            "equity_curve",
            "trades",
            "calmar_ratio",
            "volatility",
            "metrics",
            "backtest_id",
            "timestamp",
            "equity_dates",
            "run_config",
            "monitoring_alerts",
            "daily_returns",
            "daily_return_dates",
            "daily_holdings_count",
        }
        core_fields = {k: v for k, v in data.items() if k in core_keys}

        if "best_month" in data and isinstance(data["best_month"], list):
            data["best_month"] = tuple(data["best_month"])
        if "worst_month" in data and isinstance(data["worst_month"], list):
            data["worst_month"] = tuple(data["worst_month"])

        core_fields["benchmark"] = BenchmarkMetrics(
            benchmark_returns=data.get("benchmark_returns", []),
            alpha=data.get("alpha", 0.0),
            beta=data.get("beta", 0.0),
            information_ratio=data.get("information_ratio", 0.0),
            tracking_error=data.get("tracking_error", 0.0),
            up_capture=data.get("up_capture", 0.0),
            down_capture=data.get("down_capture", 0.0),
            treynor_ratio=data.get("treynor_ratio", 0.0),
            relative_drawdown=data.get("relative_drawdown", 0.0),
        )
        core_fields["period"] = PeriodBreakdownMetrics(
            monthly_returns=data.get("monthly_returns", {}),
            yearly_returns=data.get("yearly_returns", {}),
            monthly_win_rate=data.get("monthly_win_rate", 0.0),
            best_month=data.get("best_month", ("", 0.0)),
            worst_month=data.get("worst_month", ("", 0.0)),
        )
        core_fields["rolling"] = RollingMetricsResult(
            rolling_sharpe=data.get("rolling_sharpe", []),
            rolling_volatility=data.get("rolling_volatility", []),
            rolling_drawdown=data.get("rolling_drawdown", []),
            rolling_win_rate=data.get("rolling_win_rate", []),
            rolling_dates=data.get("rolling_dates", []),
        )
        core_fields["trade"] = TradeAnalysisMetrics(
            trade_analysis=data.get("trade_analysis", {}),
        )
        core_fields["stats"] = StatisticalMetrics(
            sharpe_ci_lower=data.get("sharpe_ci_lower", 0.0),
            sharpe_ci_upper=data.get("sharpe_ci_upper", 0.0),
            annual_return_ci_lower=data.get("annual_return_ci_lower", 0.0),
            annual_return_ci_upper=data.get("annual_return_ci_upper", 0.0),
            return_t_stat=data.get("return_t_stat", 0.0),
            return_p_value=data.get("return_p_value", 0.0),
        )
        core_fields["drawdown_start_date"] = data.get("drawdown_start_date")
        core_fields["drawdown_end_date"] = data.get("drawdown_end_date")
        core_fields["recovery_days"] = data.get("recovery_days", 0)
        core_fields["ulcer_index"] = data.get("ulcer_index", 0.0)
        core_fields["downside_deviation"] = data.get("downside_deviation", 0.0)
        cfg = data.get("run_config", {})
        core_fields["config_data"] = BacktestConfigData(
            initial_capital=cfg.get("initial_capital", 1_000_000),
            commission=cfg.get("commission", 0.0003),
            slippage=cfg.get("slippage", 0.0),
            n_quantiles=cfg.get("n_quantiles", 5),
            direction=cfg.get("direction", "long"),
            size=cfg.get("size", 0.1),
            risk_free_rate=cfg.get("risk_free_rate", 0.03),
        )

        return cls(**core_fields)

    def save(self, path: str | Path, fmt: str = "json") -> None:
        import json

        path = Path(path)
        path.parent.mkdir(parents=True, exist_ok=True)
        if fmt == "json":
            path.write_text(
                json.dumps(self.to_dict(), indent=2, ensure_ascii=False),
                encoding="utf-8",
            )

    @classmethod
    def load(cls, path: str | Path) -> BacktestResult:
        import json

        data = json.loads(Path(path).read_text(encoding="utf-8"))
        return cls.from_dict(data)


@dataclass
class MiningResult:
    best_factors: list[dict[str, Any]]
    fitness_history: list[list[float]]
    generation_stats: dict[str, Any] = field(default_factory=dict)
    pareto_front: list[Any] = field(default_factory=list)
    elapsed_seconds: float = 0.0
    diversity_history: list[float] = field(default_factory=list)
    early_stopped: bool = False
    stagnation_count: int = 0


@dataclass
class GenerationResult:
    expressions: list[str]
    metadata: dict[str, Any] = field(default_factory=dict)
    total_generated: int = 0


@dataclass
class CompilationResult:
    ast: Any = None
    warnings: list[str] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)
    is_valid: bool = True


# ── ABC Interfaces ─────────────────────────────────────────────────────


class BacktestEngine(ABC):
    @abstractmethod
    def run(
        self, data: pd.DataFrame, factor: pd.Series | pd.DataFrame, **kwargs
    ) -> BacktestResult: ...

    @abstractmethod
    def get_metrics(self, result: BacktestResult) -> dict[str, float]: ...

    @abstractmethod
    def get_equity_curve(self, result: BacktestResult) -> pd.Series: ...


class FactorMiner(ABC):
    @abstractmethod
    def mine(
        self, base_factors: list[str], data: pd.DataFrame, **kwargs
    ) -> MiningResult: ...

    @abstractmethod
    def get_population(self) -> list[Any]: ...

    @abstractmethod
    def get_pareto_front(self) -> list[Any]: ...


class FactorGenerator(ABC):
    @abstractmethod
    def generate(self, base_factors: list[str], **kwargs) -> GenerationResult: ...

    @abstractmethod
    def get_expressions(self) -> list[str]: ...


class FormulaCompiler(ABC):
    @abstractmethod
    def compile(self, expression: str) -> CompilationResult: ...

    @abstractmethod
    def validate(self, expression: str) -> tuple[bool, list[str], list[str]]: ...


# ── Protocol Interfaces (structural subtyping) ─────────────────────────


class StrategyProtocol(Protocol):
    def generate_signals(self, factor: pd.Series, **kwargs) -> pd.Series: ...
    def get_weights(self, signals: pd.Series, **kwargs) -> pd.Series: ...


class DataSourceProtocol(Protocol):
    def get_ohlcv(self, symbols: list[str], start: str, end: str) -> pd.DataFrame: ...
    def get_factor(
        self, factor_name: str, symbols: list[str], start: str, end: str
    ) -> pd.Series: ...


@runtime_checkable
class MonitorProtocol(Protocol):
    """监控器协议 — 取代 duck-typing 的 hasattr 调用"""

    def monitor_consecutive_losses(
        self,
        factor_id: str,
        pnl_series: pd.Series,
    ) -> Any: ...

    def monitor_turnover(
        self,
        factor_id: str,
        turnover_series: pd.Series,
    ) -> Any: ...

# ── Data Source Type Aliases ───────────────────────────────────────────
# 原定义在 data.abstract_data_source，用到 core 中时上移以避免 core→data 反向依赖

FinancialTable = Literal["income", "balance", "cashflow"]
ReportPeriod = Literal["quarterly", "annual", "ttm"]
AdjustType = Literal["qfq", "hfq", "none"]
MinuteFreq = Literal["1min", "5min", "15min", "30min", "60min"]
IndustryLevel = Literal["sw_l1", "sw_l2", "sw_l3"]
DataFreq = Literal[
    "tick",
    "1min",
    "5min",
    "15min",
    "30min",
    "60min",
    "daily",
    "weekly",
    "monthly",
    "quarterly",
    "annual",
]
SeriesCategory = Literal[
    "market",
    "valuation",
    "financial",
    "index_industry",
    "macro",
    "money_flow",
    "auxiliary",
    "trading_event",
    "corporate_event",
    "concept",
    "fund",
    "shareholder",
]
