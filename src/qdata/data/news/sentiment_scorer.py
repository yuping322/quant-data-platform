"""
中文金融情感评分模块

基于情感词典的规则方法，对中文金融新闻标题进行情感分析。
纯算法实现，不依赖外部 API 和深度学习框架。
"""

from __future__ import annotations

import math
from abc import ABC, abstractmethod

import pandas as pd


class SentimentScorer(ABC):
    """情感评分抽象接口。

    所有情感评分实现都应继承此类，实现 score() 和 batch_score()。
    Pipeline 只依赖此接口，不依赖具体实现。
    """

    @abstractmethod
    def score(self, text: str) -> float:
        """对单条文本进行情感评分。

        Args:
            text: 中文文本（标题或正文）

        Returns:
            float: -1.0 ~ 1.0 之间的连续情感分数
        """

    @abstractmethod
    def score_batch(self, texts: list[str]) -> list[float]:
        """批量评分。

        Args:
            texts: 文本列表

        Returns:
            list[float]: 对应情感分数列表
        """


class RuleSentimentScorer(SentimentScorer):
    """基于词典规则的金融情感评分实现。

    使用预定义的正面/负面情感词典，配合否定词和程度副词处理。
    纯算法实现，不依赖外部 API 或 ML 模型。
    """

    def score(self, text: str) -> float:
        return score_sentiment(text)

    def score_batch(self, texts: list[str]) -> list[float]:
        return [self.score(t) for t in texts]


# ── 正面情感词典（金融领域，含复合词）────────────────────────────

POSITIVE_WORDS: set[str] = {
    "增长",
    "上涨",
    "大涨",
    "暴涨",
    "飙升",
    "攀升",
    "走高",
    "走强",
    "回升",
    "反弹",
    "突破",
    "创新高",
    "新高",
    "涨停",
    "冲高",
    "上扬",
    "回暖",
    "复苏",
    "企稳",
    "走牛",
    "盈利",
    "净利润",
    "营收增长",
    "利润增长",
    "业绩增长",
    "高增长",
    "高速增长",
    "利好",
    "重大利好",
    "利好消息",
    "政策利好",
    "获批",
    "核准",
    "通过",
    "批准",
    "许可",
    "拿到批文",
    "过会",
    "注册生效",
    "签订",
    "签约",
    "合同",
    "订单",
    "中标",
    "大单",
    "合作",
    "战略合作",
    "超预期",
    "业绩超预期",
    "超预计",
    "大超预期",
    "超市场预期",
    "分红",
    "派息",
    "送股",
    "转增",
    "高分红",
    "回购",
    "增持",
    "增持计划",
    "大股东增持",
    "公司回购",
    "收购",
    "并购",
    "重组",
    "资产注入",
    "借壳",
    "整体上市",
    "混改",
    "放量",
    "放量上涨",
    "量价齐升",
    "资金流入",
    "北向资金",
    "外资流入",
    "主力资金",
    "资金抢筹",
    "净流入",
    "牛市",
    "多头",
    "看多",
    "看好",
    "乐观",
    "正面",
    "积极",
    "向好",
    "景气",
    "高景气",
    "景气度提升",
    "供不应求",
    "产能扩张",
    "降准",
    "降息",
    "宽松",
    "放水",
    "逆回购",
    "减税",
    "降费",
    "补贴",
    "扶持",
    "支持",
    "鼓励",
    "龙头",
    "领军",
    "领先",
    "领涨",
    "领跑",
    "稀缺",
    "优质",
    "核心资产",
    "蓝筹",
    "白马",
    "低估",
    "价值洼地",
    "估值修复",
    "反转",
    "拐点",
    "触底反弹",
    "困境反转",
    "强势",
    "坚挺",
    "稳健",
    "稳步",
    "稳中向好",
    "稳中有进",
    "机遇",
    "机会",
    "风口",
    "赛道",
    "蓝海",
    "红利",
    "爆发",
    "井喷",
    "抢手",
    "火爆",
    "热销",
    "赋能",
    "升级",
    "转型",
    "进化",
    "革新",
    "首选",
    "推荐",
    "买入",
    "买入评级",
    "增持评级",
    "强烈推荐",
    "扭亏",
    "扭亏为盈",
    "减亏",
    "亏损收窄",
    "改善",
    "创收",
    "增收",
    "扩产",
    "满产",
    "荣耀",
    "辉煌",
    "卓越",
    "优秀",
    "杰出",
    "跑赢",
    "胜出",
    "突围",
    "崛起",
    "奋起",
    "提振",
    "刺激",
    "激活",
    "催生",
    "带动",
    "慢牛",
    "结构牛",
    "回血",
    "开门红",
    "摘帽",
    "脱星",
    "历史新高",
    "纪录",
    "刷新",
    "溢价",
    "升值",
    "抗跌",
    "持续",
    "延续",
    "扩张",
    "拓展",
    "发力",
    "加码",
    "提速",
    "加快",
    "攻坚",
    "啃下",
    "完善",
    "健全",
    "规范",
    "透明",
    "领航",
    "领头",
    "聚焦",
    "深耕",
    "专注",
    "夯实",
    "巩固",
    "增强",
    "出色",
    "亮眼",
    "靓丽",
    "可喜",
    "振奋",
    "鼓舞",
    "掘金",
    "淘金",
    "起色",
    "好转",
    "连涨",
    "持续上涨",
    "抢眼",
    "引人注目",
    "关注",
    "活跃",
    "升温",
    "里程碑",
    "标志性",
    "新高点",
}

# ── 负面情感词典（金融领域，含复合词）────────────────────────────

NEGATIVE_WORDS: set[str] = {
    "下跌",
    "下降",
    "大跌",
    "暴跌",
    "重挫",
    "惨跌",
    "跳水",
    "下挫",
    "走低",
    "走弱",
    "回落",
    "下调",
    "阴跌",
    "连跌",
    "持续下跌",
    "破位",
    "失守",
    "探底",
    "亏损",
    "巨亏",
    "净亏损",
    "大幅亏损",
    "业绩亏损",
    "预亏",
    "亏损扩大",
    "违约",
    "债务违约",
    "债券违约",
    "利空",
    "重大利空",
    "利空消息",
    "减持",
    "大股东减持",
    "减持计划",
    "套现",
    "减持套现",
    "处罚",
    "罚款",
    "没收",
    "责令",
    "警告",
    "通报批评",
    "公开谴责",
    "诉讼",
    "起诉",
    "被诉",
    "仲裁",
    "纠纷",
    "争议",
    "退市",
    "退市风险",
    "强制退市",
    "终止上市",
    "跌停",
    "封跌停",
    "一字跌停",
    "跌停板",
    "崩盘",
    "股灾",
    "熔断",
    "熊市",
    "空头",
    "看空",
    "看跌",
    "悲观",
    "负面",
    "消极",
    "堪忧",
    "恶化",
    "加剧",
    "危机",
    "风险",
    "隐患",
    "爆雷",
    "暴雷",
    "黑天鹅",
    "灰犀牛",
    "缩水",
    "蒸发",
    "腰斩",
    "归零",
    "资金流出",
    "主力流出",
    "北向流出",
    "外资流出",
    "净流出",
    "放量下跌",
    "量价齐跌",
    "加息",
    "缩表",
    "收紧",
    "紧缩",
    "去杠杆",
    "贸易战",
    "制裁",
    "关税",
    "封锁",
    "禁令",
    "停牌",
    "停盘",
    "暂停交易",
    "立案",
    "调查",
    "稽查",
    "监管",
    "问询",
    "关注函",
    "造假",
    "财务造假",
    "欺诈",
    "欺骗",
    "虚增",
    "违规",
    "违法",
    "内幕交易",
    "操纵市场",
    "担保",
    "连带",
    "商誉减值",
    "减值",
    "计提",
    "资产减值",
    "逾期",
    "延期",
    "展期",
    "债务逾期",
    "评级下调",
    "降级",
    "展望负面",
    "破净",
    "破发",
    "疲软",
    "低迷",
    "萎靡",
    "不振",
    "萧条",
    "过剩",
    "饱和",
    "出清",
    "淘汰",
    "关停",
    "停产",
    "限产",
    "砍单",
    "取消订单",
    "裁员",
    "降薪",
    "欠薪",
    "停工",
    "踩雷",
    "中招",
    "失控",
    "混乱",
    "动荡",
    "震荡",
    "冲击",
    "波及",
    "拖累",
    "连累",
    "困境",
    "困局",
    "僵局",
    "黑洞",
    "深坑",
    "窟窿",
    "做空",
    "唱空",
    "打压",
    "砸盘",
    "惨烈",
    "惨重",
    "严重",
    "严峻",
    "下滑",
    "滑坡",
    "逆转",
    "低潮",
    "低谷",
    "冰点",
    "恐慌",
    "焦虑",
    "担忧",
    "不安",
    "抛售",
    "清仓",
    "出逃",
    "失速",
    "减速",
    "放缓",
    "停滞",
    "告急",
    "预警",
    "警报",
    "红灯",
    "艰难",
    "困难",
    "压力",
    "承压",
    "泥潭",
    "深渊",
    "绝境",
    "爆仓",
    "穿仓",
    "强平",
    "补跌",
    "跟跌",
    "滞涨",
    "通胀",
    "通缩",
    "坏账",
    "不良率",
    "不良贷款",
    "挤兑",
    "兑付危机",
    "中止",
    "终止",
    "暂停",
    "搁置",
    "不及预期",
    "低于预期",
    "惨淡",
    "冷清",
    "减仓",
    "降仓",
    "避险",
    "整顿",
    "整改",
    "清理",
    "雷爆",
    "连环雷",
    "ST",
    "*ST",
    "特别处理",
    "风险警示",
    "信用紧缩",
    "流动性危机",
    "钱荒",
    "到期无法兑付",
    "弱于预期",
    "信用风险",
    "违约风险",
    "债务危机",
    "杠杆危机",
    "清盘",
    "解散",
    "倒闭",
    "停业",
    "歇业",
    "关门",
    "挤泡沫",
    "杀估值",
    "利润下滑",
    "营收下滑",
    "出口下降",
    "消费疲软",
    "投资减速",
    "经济放缓",
    "信贷紧缩",
    "融资困难",
    "资金链断裂",
    "产能过剩",
    "库存积压",
    "价格战",
    "恶性竞争",
    "贸易摩擦",
    "贸易争端",
    "地缘风险",
    "政策风险",
    "监管风暴",
    "行业整顿",
    "高管离职",
    "核心人员流失",
    "股权质押",
    "质押爆仓",
    "高商誉",
    "商誉雷",
    "关联交易",
    "资金占用",
    "非标",
    "非标融资",
    "短债长投",
    "期限错配",
}

# ── 否定词 ────────────────────────────────────────────────────────

NEGATION_WORDS: set[str] = {
    "不",
    "不是",
    "不会",
    "不能",
    "没有",
    "无",
    "未",
    "并非",
    "毫不",
    "绝不是",
    "并没有",
    "从未",
    "难以",
    "不易",
    "无法",
    "未能",
    "别",
    "不要",
    "不用",
    "不必",
}

# ── 程度副词（权重映射）───────────────────────────────────────────

DEGREE_ADVERBS: dict[str, float] = {
    "极度": 2.0,
    "极其": 2.0,
    "极": 2.0,
    "最为": 2.0,
    "绝": 2.0,
    "绝对": 2.0,
    "太": 1.8,
    "至": 1.8,
    "非常": 1.6,
    "十分": 1.6,
    "相当": 1.5,
    "格外": 1.6,
    "特别": 1.5,
    "颇为": 1.5,
    "尤为": 1.6,
    "异常": 1.6,
    "超级": 1.8,
    "很": 1.5,
    "较": 1.3,
    "比较": 1.2,
    "较为": 1.3,
    "更": 1.3,
    "更加": 1.4,
    "越发": 1.4,
    "越": 1.3,
    "有点": 0.8,
    "有些": 0.8,
    "略微": 0.7,
    "稍": 0.7,
    "稍微": 0.7,
    "稍稍": 0.7,
    "略": 0.7,
    "大幅": 1.8,
    "大幅度": 1.8,
    "显著": 1.6,
    "明显": 1.5,
    "迅猛": 1.7,
    "快速": 1.4,
    "迅速": 1.4,
    "急剧": 1.8,
    "剧烈": 1.7,
    "猛烈": 1.7,
    "强势": 1.5,
    "强力": 1.5,
    "大力": 1.4,
    "疯狂": 1.6,
    "历史性": 1.8,
    "前所未有": 2.0,
    "持续": 1.3,
    "连续": 1.3,
    "连连": 1.3,
    "进一步": 1.4,
    "稳步": 1.2,
    "全面": 1.5,
    "全线": 1.5,
    "普遍": 1.3,
    "大量": 1.3,
    "大规模": 1.4,
    "意外": 1.3,
    "惊人": 1.6,
    "严重": 1.6,
    "沉重": 1.6,
    "惨重": 1.7,
}

# ── 分词工具 ──────────────────────────────────────────────────────

ALL_POSITIVE = POSITIVE_WORDS
ALL_NEGATIVE = NEGATIVE_WORDS


def _tokenize(text: str) -> list[str]:
    """简易中文分词：优先匹配复合词，再逐字扫描"""
    tokens: list[str] = []
    i = 0
    while i < len(text):
        matched = False
        for length in (4, 3, 2):
            if i + length <= len(text):
                chunk = text[i : i + length]
                if (
                    chunk in ALL_POSITIVE
                    or chunk in ALL_NEGATIVE
                    or chunk in NEGATION_WORDS
                    or chunk in DEGREE_ADVERBS
                ):
                    tokens.append(chunk)
                    i += length
                    matched = True
                    break
        if not matched:
            tokens.append(text[i])
            i += 1
    return tokens


# ── 评分核心函数 ──────────────────────────────────────────────────


# 否定词作用域结束标记：句末标点或明确转折词
_NEGATION_END_TOKENS: set[str] = set("。！？；，,!?;:. ")
_NEGATION_TURN_WORDS: set[str] = {"但", "但是", "不过", "然而"}


def score_sentiment(text: str) -> float:
    """对单条中文文本进行情感评分

    Args:
        text: 中文新闻标题或文本

    Returns:
        float: -1.0 ~ 1.0 之间的连续情感分数
            正值 = 正面, 负值 = 负面, 0 = 中性
    """
    if not text or not isinstance(text, str):
        return 0.0

    tokens = _tokenize(text)
    if not tokens:
        return 0.0

    total_score = 0.0
    word_count = 0
    negation_active = False
    degree_multiplier = 1.0

    for tok in tokens:
        if tok in DEGREE_ADVERBS:
            degree_multiplier = DEGREE_ADVERBS[tok]
            continue

        if tok in NEGATION_WORDS:
            negation_active = True
            continue

        weight = 0.0
        if tok in ALL_POSITIVE:
            weight = 1.0
        elif tok in ALL_NEGATIVE:
            weight = -1.0

        if weight != 0.0:
            if negation_active:
                weight = -weight
                negation_active = False
            weighted = weight * degree_multiplier
            total_score += weighted
            word_count += 1
            degree_multiplier = 1.0
        elif negation_active and (
            tok in _NEGATION_TURN_WORDS or all(c in _NEGATION_END_TOKENS for c in tok)
        ):
            negation_active = False

    if word_count == 0:
        return 0.0

    raw_score = total_score / math.sqrt(word_count)
    normalized = max(-1.0, min(1.0, raw_score))
    return round(normalized, 4)


def _count_matched_words(text: str) -> tuple[list[str], list[str]]:
    """返回匹配到的正面和负面词汇列表"""
    tokens = _tokenize(text)
    pos: list[str] = []
    neg: list[str] = []
    for tok in tokens:
        if tok in ALL_POSITIVE:
            pos.append(tok)
        elif tok in ALL_NEGATIVE:
            neg.append(tok)
    return pos, neg


# ── 批量接口 ──────────────────────────────────────────────────────


def batch_score(df: pd.DataFrame, text_column: str = "title") -> pd.DataFrame:
    """对 DataFrame 中的文本列进行批量情感评分

    Args:
        df: 包含文本列的 DataFrame
        text_column: 文本列名（默认 "title"）

    Returns:
        DataFrame: 新增四列:
            - sentiment_score: 情感分数 [-1, 1]
            - sentiment_magnitude: 情感强度 [0, 1]
            - positive_words: 命中的正面词列表
            - negative_words: 命中的负面词列表
    """
    result = df.copy()

    scores = []
    magnitudes = []
    pos_words = []
    neg_words = []

    for _, row in df.iterrows():
        text = str(row.get(text_column, ""))
        score = score_sentiment(text)
        pos, neg = _count_matched_words(text)
        scores.append(score)
        magnitudes.append(abs(score))
        pos_words.append(",".join(pos) if pos else "")
        neg_words.append(",".join(neg) if neg else "")

    result["sentiment_score"] = scores
    result["sentiment_magnitude"] = magnitudes
    result["positive_words"] = pos_words
    result["negative_words"] = neg_words

    return result


def aggregate_daily_sentiment(
    df: pd.DataFrame, date_column: str = "pub_date", symbol_column: str = "symbol_str"
) -> pd.DataFrame:
    """按(股票, 日期)聚合情感分数

    Args:
        df: 包含 sentiment_score 的 DataFrame
        date_column: 日期列名
        symbol_column: 股票代码列名

    Returns:
        DataFrame 列:
            - symbol_str, pub_date
            - sentiment_mean, sentiment_std, news_volume, positive_ratio
    """
    if df.empty:
        return pd.DataFrame()

    agg = df.groupby([symbol_column, date_column], as_index=False).agg(
        sentiment_mean=("sentiment_score", "mean"),
        sentiment_std=("sentiment_score", "std"),
        news_volume=("sentiment_score", "count"),
        positive_ratio=(
            "sentiment_score",
            lambda x: (x > 0).sum() / max(len(x), 1),
        ),
    )
    agg["sentiment_std"] = agg["sentiment_std"].fillna(0.0)
    agg["positive_ratio"] = agg["positive_ratio"].round(4)
    agg["sentiment_mean"] = agg["sentiment_mean"].round(4)
    return agg


# ── 测试/演示入口 ─────────────────────────────────────────────────


def _print_scores(titles: list[str]):
    """打印评分结果"""
    print(f"\n{'=' * 70}")
    print(f"{'中文金融情感评分测试':^68}")
    print(f"{'=' * 70}\n")

    rows = []
    for i, title in enumerate(titles, 1):
        score = score_sentiment(title)
        pos, neg = _count_matched_words(title)
        magnitude = abs(score)
        if score > 0.1:
            sentiment = "正面"
        elif score < -0.1:
            sentiment = "负面"
        else:
            sentiment = "中性"

        rows.append(
            {
                "idx": i,
                "title": title,
                "score": score,
                "sentiment": sentiment,
                "magnitude": magnitude,
                "pos_words": ",".join(pos) if pos else "-",
                "neg_words": ",".join(neg) if neg else "-",
            }
        )
        print(f"  [{i:2d}] {title}")
        print(
            f"       得分: {score:+.4f}  |  情绪: {sentiment}  |  强度: {magnitude:.4f}"
        )
        if pos:
            print(f"       正面词: {', '.join(pos)}")
        if neg:
            print(f"       负面词: {', '.join(neg)}")
        print()

    df_out = pd.DataFrame(rows)
    print(f"{'─' * 70}")
    print(f"平均情感分: {df_out['score'].mean():+.4f}")
    print(f"正面比例:  {(df_out['score'] > 0).sum()}/{len(df_out)}")
    print(f"负面比例:  {(df_out['score'] < 0).sum()}/{len(df_out)}")
    print(f"{'=' * 70}\n")


def demo():
    """从 newsnow API 获取 10 条新闻标题并打印情感评分"""
    test_titles = [
        "A股三大指数集体大涨，沪指突破3300点",
        "央行宣布降准0.5个百分点，释放长期资金超万亿",
        "某公司业绩大幅不及预期，股价暴跌",
        "证监会处罚多家机构违规行为",
        "重大利好！新能源汽车购置税减免政策延续",
        "北向资金大幅流出，市场情绪低迷",
        "上市公司回购潮来袭，多家公司发布增持计划",
        "贸易摩擦升级，出口企业承压",
        "某科技公司签订重大合同，订单金额创新高",
        "审计发现财务造假，公司面临退市风险",
    ]

    # 尝试从远程 API 获取真实标题
    try:
        from qdata.data.newsnow_adapter import create_newsnow_data_source

        ds = create_newsnow_data_source("https://newsnow.busiyi.world")
        if ds.is_available():
            source_ids = ["wallstreetcn-quick", "cls", "zhihu", "weibo", "36kr"]
            all_titles: list[str] = []
            for sid in source_ids:
                if len(all_titles) >= 10:
                    break
                news = ds.get_news_data(sid, limit=5)
                if not news.empty:
                    titles = news["title"].dropna().tolist()
                    all_titles.extend(titles)
            if all_titles:
                test_titles = all_titles[:10]
    except Exception:
        pass

    _print_scores(test_titles)


if __name__ == "__main__":
    demo()
