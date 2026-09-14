"""
新闻 LLM 情感打分器 — 替代当前词典法

维度比词典法丰富：
  - emotional_score: 情感得分 [-1, 1]（等同旧接口）
  - sentiment_type: 情绪类型 positive/negative/neutral/mixed/warning
  - market_sentiment: 市场情绪 bullish/bearish/neutral
  - magnitude: 新闻影响力 low/medium/high/critical
  - is_actionable: 是否有明确交易信号
  - confidence: 模型置信度
"""

from __future__ import annotations

import logging

from qdata.data.news.llm_scorer import LLMDetailedScore, LLMScorer

logger = logging.getLogger(__name__)


class NewsLLMScorer(LLMScorer):
    """新闻 LLM 情感打分器"""

    PROMPT_VERSION: str = "news_v1"

    SYSTEM_PROMPT: str = (
        "你是一个中国A股财经新闻情感分析专家。"
        "分析以下新闻标题的情感倾向，从多个维度评分：\n"
        "1. emotional_score (-1.0 ~ 1.0): 情感得分。非常正面>0.5，略正面0.1~0.5，"
        "中性≈0，略负面-0.1~-0.5，非常负面<-0.5。"
        '特别注意复合情感：如"亏损收窄"=略正面,"增长放缓"=略负面\n'
        "2. sentiment_type: 情绪类型 — positive(正面)、negative(负面)、"
        "neutral(中性)、mixed(复合情绪)、warning(警示性)\n"
        "3. market_sentiment: 市场情绪 — bullish(做多)、bearish(做空)、neutral(中性)\n"
        "4. magnitude: 新闻影响力 — low/medium/high/critical\n"
        "5. is_actionable: bool — 是否有明确交易信号(如利好/利空是确定性的)\n"
        "6. confidence (0.0 ~ 1.0): 你的判断置信度\n"
        "7. reasoning: 一句话解释\n\n"
        "只返回JSON，不要其他文字。"
    )

    def _build_prompt(self, text: str, context: dict | None = None) -> str:
        return f"新闻标题：{text}\n\n分析该新闻的情感倾向和对股价的潜在影响。"

    def _parse_response(self, raw: dict, text: str) -> LLMDetailedScore:
        return LLMDetailedScore({
            "emotional_score": float(raw.get("emotional_score", 0.0)),
            "event_type": str(raw.get("sentiment_type", "neutral")),
            "market_sentiment": str(raw.get("market_sentiment", "neutral")),
            "magnitude": str(raw.get("magnitude", "low")),
            "is_actionable": bool(raw.get("is_actionable", False)),
            "confidence": float(raw.get("confidence", 0.0)),
            "reasoning": str(raw.get("reasoning", "")),
        })

    def _build_batch_prompt(self, items: list[dict]) -> str:
        lines = "\n".join(f"[{i}] {item['text']}" for i, item in enumerate(items))
        return (
            f"逐条分析以下{len(lines)}条新闻标题的情感:\n\n"
            + lines
            + "\n\n返回 JSON 列表，每个元素: "
            + '{"emotional_score":float,"sentiment_type":str,'
            + '"market_sentiment":str,"magnitude":str,'
            + '"is_actionable":bool,"confidence":float,"reasoning":str}'
        )
