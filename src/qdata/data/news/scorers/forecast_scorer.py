"""
业绩预告 LLM 打分器

评估业绩预告的超预期程度和影响：
  - emotional_score: 超预期程度 [-1, 1]，正=超预期，负=低于预期
  - event_type: 预告类型
  - magnitude: 影响程度 low/medium/high/critical
  - conviction: 趋势确信度 low/medium/high
  - confidence: 模型置信度
"""

from __future__ import annotations

import logging

from qdata.data.news.llm_scorer import LLMDetailedScore, LLMScorer

logger = logging.getLogger(__name__)


class ForecastLLMScorer(LLMScorer):
    """业绩预告 LLM 打分器"""

    PROMPT_VERSION: str = "forecast_v1"

    SYSTEM_PROMPT: str = (
        "你是一个中国A股业绩预告分析专家。"
        "分析以下业绩预告，评估其超预期程度和影响：\n"
        "1. emotional_score (-1.0 ~ 1.0): 超预期程度。"
        "显著超预期>0.5，略超预期0.1~0.5，符合预期≈0，"
        "略低于预期-0.1~-0.5，显著低于预期<-0.5\n"
        "2. event_type: 预告类型分类 — positive_surprise(超预期)、"
        "in_line(符合预期)、negative_surprise(低于预期)、"
        "uncertain(不确定)\n"
        "3. magnitude: 影响程度 — low/medium/high/critical（结合变动幅度和方向）\n"
        "4. conviction: 趋势确信度 — low/medium/high（数据是否充分）\n"
        "5. confidence (0.0 ~ 1.0): 你的判断置信度\n"
        "6. reasoning: 一句话解释\n\n"
        "注意：预增+50%以上为high positive, 预增20%~50%为medium positive, "
        "预减或预亏为negative。变动幅度绝对值>100%为critical。\n\n"
        "只返回JSON，不要其他文字。"
    )

    def _build_prompt(self, text: str, context: dict | None = None) -> str:
        ctx = context or {}
        forecast_type = ctx.get("forecast_type", "")
        cr_lower = ctx.get("change_ratio_lower")
        cr_upper = ctx.get("change_ratio_upper")
        np_lower = ctx.get("net_profit_lower")
        np_upper = ctx.get("net_profit_upper")
        period = ctx.get("period", "")

        description = f"预告类型: {forecast_type}"
        if cr_lower is not None and cr_upper is not None:
            description += f", 变动幅度: {cr_lower}%~{cr_upper}%"
        if np_lower is not None and np_upper is not None:
            description += f", 净利润: {np_lower}~{np_upper}"
        if period:
            description += f", 报告期: {period}"

        return (
            f"业绩预告\n{description}\n\n"
            f"请评估该业绩预告的超预期程度。"
            f"如果预告类型是'预增'且变动幅度>30%，则是明显超预期。"
            f"如果预告类型是'预减'或'预亏'，则是低于预期。"
        )

    def _parse_response(self, raw: dict, text: str) -> LLMDetailedScore:
        return LLMDetailedScore({
            "emotional_score": float(raw.get("emotional_score", 0.0)),
            "event_type": str(raw.get("event_type", "in_line")),
            "magnitude": str(raw.get("magnitude", "low")),
            "conviction": str(raw.get("conviction", "low")),
            "confidence": float(raw.get("confidence", 0.0)),
            "reasoning": str(raw.get("reasoning", "")),
        })
