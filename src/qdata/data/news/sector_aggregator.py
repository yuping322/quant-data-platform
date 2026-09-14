"""板块级新闻聚合 — 个股情感 → 行业情感

输入: news_sentiment_daily (个股级) + industry 分类
输出: 行业级情感聚合, 用于 sector_news_factors.py
"""

from __future__ import annotations

import logging

import pandas as pd

logger = logging.getLogger(__name__)

_INDUSTRY_CACHE: dict[str, pd.DataFrame] = {}


def _get_industry_map(symbols: list[str], level: str = "sw_l1") -> pd.DataFrame:
    """获取行业分类映射, 带缓存"""
    cache_key = f"{level}_{len(symbols)}"
    if cache_key in _INDUSTRY_CACHE:
        return _INDUSTRY_CACHE[cache_key]
    try:
        from ...data import get_industry_classification
        df = get_industry_classification(symbols=symbols, level=level)
        if df is not None and not df.empty:
            _INDUSTRY_CACHE[cache_key] = df
        return df
    except Exception as e:
        logger.warning("get_industry_classification failed: %s", e)
        return pd.DataFrame()


def aggregate_industry_sentiment(
    date: str,
    level: str = "sw_l1",
    min_stock_coverage: int = 1,
) -> pd.DataFrame:
    """将个股级 news_sentiment_daily 聚合到行业级

    Args:
        date: 日期 "YYYY-MM-DD"
        level: 行业级别 "sw_l1" (31行业) 或 "sw_l2" (134行业)
        min_stock_coverage: 最少股票数, 低于此值不纳入

    Returns:
        DataFrame 列:
            industry, date, stock_count, coverage_ratio,
            sentiment_mean, sentiment_std, news_volume_total,
            positive_ratio, sentiment_zscore_mean,
            top_stocks, bottom_stocks
    """
    from ...data import get_news_sentiment_daily

    col = {"sw_l1": "industry_l1", "sw_l2": "industry_l2"}.get(level, "industry_l1")

    # 1. 获取个股情感
    sentiment = get_news_sentiment_daily(end_date=date)
    if sentiment is None or sentiment.empty:
        logger.warning("no news_sentiment_daily for %s", date)
        return pd.DataFrame()

    if "date" in sentiment.columns:
        sentiment = sentiment[sentiment["date"] == pd.Timestamp(date)]
    if sentiment.empty:
        return pd.DataFrame()

    # 2. 获取行业分类
    industry = _get_industry_map(sentiment["symbol"].unique().tolist(), level)
    if industry.empty or col not in industry.columns:
        logger.warning("no industry data for level %s", level)
        return pd.DataFrame()

    # 3. JOIN
    merged = sentiment.merge(
        industry[["symbol", col]], on="symbol", how="inner"
    )
    if merged.empty:
        return pd.DataFrame()

    merged = merged.rename(columns={col: "industry"})

    # 4. 计算板块总股票数 (覆盖率分母)
    total_in_industry = industry[col].value_counts().to_dict()

    # 5. 聚合
    def _top_stocks(g: pd.DataFrame, n: int = 3, ascending: bool = False) -> list:
        col = "sentiment_mean"
        if col not in g.columns:
            return []
        return g.nsmallest(n, col)[["symbol", col]].to_dict("records") if ascending else g.nlargest(n, col)[["symbol", col]].to_dict("records")

    agg = merged.groupby("industry", as_index=False).agg(
        stock_count=("symbol", "nunique"),
        sentiment_mean=("sentiment_mean", "mean"),
        sentiment_std=("sentiment_mean", "std"),
        news_volume_total=("news_volume", "sum"),
        positive_ratio=("sentiment_mean", lambda x: round((x > 0).mean(), 4)),
    )
    agg["sentiment_mean"] = agg["sentiment_mean"].round(4)
    agg["sentiment_std"] = agg["sentiment_std"].fillna(0).round(4)
    agg["news_volume_total"] = agg["news_volume_total"].astype(int)
    agg["coverage_ratio"] = agg.apply(
        lambda r: round(r["stock_count"] / max(total_in_industry.get(r["industry"], 1), 1), 4),
        axis=1,
    )
    agg["date"] = pd.Timestamp(date)
    top_stocks = {}
    bottom_stocks = {}
    for ind, g in merged.groupby("industry"):
        top_stocks[ind] = _top_stocks(g, n=3)
        bottom_stocks[ind] = _top_stocks(g, n=3, ascending=True)
    agg["top_stocks"] = agg["industry"].map(top_stocks)
    agg["bottom_stocks"] = agg["industry"].map(bottom_stocks)
    zscore_map: dict = {}
    for ind, g in merged.groupby("industry"):
        zscore_map[ind] = round(g["sentiment_zscore"].mean(), 4) if "sentiment_zscore" in g.columns else 0.0
    agg["sentiment_zscore_mean"] = agg["industry"].map(zscore_map)

    result = agg
    if result.empty:
        return result
    result = result[result["stock_count"] >= min_stock_coverage]
    return result.reset_index(drop=True)
