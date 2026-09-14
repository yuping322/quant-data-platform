"""
公告 LLM 打分器

评估上市公司公告对股价的潜在影响：
  - emotional_score: 正面/负面 [-1, 1]
  - event_type: 公告类型细分
  - magnitude: 影响程度 low/medium/high/critical
  - urgency: 紧迫性 low/medium/high
  - confidence: 模型置信度
"""

from __future__ import annotations

import logging

from qdata.data.news.llm_scorer import LLMDetailedScore, LLMScorer

logger = logging.getLogger(__name__)


class AnnouncementLLMScorer(LLMScorer):
    """公告 LLM 打分器"""

    PROMPT_VERSION: str = "announce_v1"

    SYSTEM_PROMPT: str = (
        "你是一个中国A股上市公司公告分析专家。"
        "分析以下公告标题，评估其对股价的影响：\n"
        "1. emotional_score (-1.0 ~ 1.0): 对股价的预期影响。利好>0，利空<0，中性=0\n"
        "2. event_type: 事件类型 — 如业绩预增、业绩预亏、重大合同、资产重组、"
        "股东减持、分红派息、担保质押、风险警示、股权激励、人事变动等\n"
        "3. magnitude: 影响程度 — low/medium/high/critical\n"
        "4. urgency: 紧迫性 — low/medium/high\n"
        "5. confidence (0.0 ~ 1.0): 你的判断置信度\n"
        "6. reasoning: 一句话解释\n\n"
        "只返回JSON，不要其他文字。"
    )

    def _build_prompt(self, text: str, context: dict | None = None) -> str:
        category = (context or {}).get("category", "")
        symbol = (context or {}).get("symbol", "")
        extra = f"（类别：{category}，股票：{symbol}）" if category or symbol else ""
        return f"公告标题：{text} {extra}\n\n评估该公告对股价的影响。"

    def _parse_response(self, raw: dict, text: str) -> LLMDetailedScore:
        return LLMDetailedScore({
            "emotional_score": float(raw.get("emotional_score", 0.0)),
            "event_type": str(raw.get("event_type", "")),
            "magnitude": str(raw.get("magnitude", "low")),
            "urgency": str(raw.get("urgency", "low")),
            "confidence": float(raw.get("confidence", 0.0)),
            "reasoning": str(raw.get("reasoning", "")),
        })

    def _build_batch_prompt(self, items: list[dict]) -> str:
        lines = []
        for i, item in enumerate(items):
            ctx = item.get("ctx") or {}
            title = item["text"]
            cat = ctx.get("category", "")
            sym = ctx.get("symbol", "")
            extra = f" [{cat}/{sym}]" if cat or sym else ""
            lines.append(f"[{i}] {title}{extra}")
        return (
            f"逐条评估以下{len(lines)}条公告:\n\n"
            + "\n".join(lines)
            + "\n\n返回 JSON 列表，每个元素: "
            + '{"emotional_score":float,"event_type":str,'
            + '"magnitude":str,"urgency":str,"confidence":float,"reasoning":str}'
        )
