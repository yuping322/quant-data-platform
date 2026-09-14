"""
News 新闻数据模块

提供新闻获取、实体链接（新闻→股票）、情感评分、新闻分类、以及完整 Pipeline。

模块组成:
    entity_linking         — 从新闻标题中识别 A 股股票名称，映射到股票代码
    sentiment_scorer       — 基于词典的中文金融新闻情感评分
    llm_scorer             — LLM 驱动的多维情感评分基类
    classifier             — 基于规则的事件类别分类器
    news_sentiment_pipeline — 完整 Pipeline: 拉取 → 实体链接 → 情感评分 → 聚合 → 标准化
    scorers/               — 领域 LLM 打分器（互动易、公告、业绩预告、新闻）
"""

from __future__ import annotations

from .classifier import NEWS_CATEGORIES, classify_news, extract_event_info
from .concept_extractor import compute_concept_heat, discover_concepts, load_concepts
from .entity_linking import (
    link_news_to_stocks,
    load_stock_dict_from_cache,
    name_to_code_direct,
    stock_name_to_code,
)
from .llm_scorer import LLMDetailedScore, LLMScorer
from .news_sentiment_pipeline import NewsSentimentPipeline, get_daily_news_sentiment
from .sector_aggregator import aggregate_industry_sentiment
from .sentiment_scorer import aggregate_daily_sentiment, batch_score, score_sentiment
from . import scorers

__all__ = [
    "LLMDetailedScore",
    "LLMScorer",
    "NEWS_CATEGORIES",
    "NewsSentimentPipeline",
    "aggregate_daily_sentiment",
    "aggregate_industry_sentiment",
    "batch_score",
    "classify_news",
    "compute_concept_heat",
    "discover_concepts",
    "extract_event_info",
    "get_daily_news_sentiment",
    "link_news_to_stocks",
    "load_concepts",
    "load_stock_dict_from_cache",
    "name_to_code_direct",
    "score_sentiment",
    "scorers",
    "stock_name_to_code",
]

