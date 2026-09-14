"""
新闻分类器 — 基于关键词规则的事件类别分类

将新闻标题/内容分类到预定义的事件类别，用于因子和信号筛选。

分类体系:
    公司基本面: earnings(业绩), restructuring(重组), dividend(分红)
    市场交易: rating(评级), contract(合同), insider(增减持)
    资本运作: ipo(IPO), buyback(回购), pledge(质押)
    外部环境: policy(政策), macro(宏观), regulatory(监管)
    行业: industry_news(行业新闻)
"""

from __future__ import annotations

import re

NEWS_CATEGORIES: dict[str, set[str]] = {
    # 业绩相关
    "earnings": {
        "业绩", "报", "净利润", "营收", "每股收益", "利润",
        "盈利", "亏损", "预增", "预减", "预亏", "扭亏",
        "业绩快报", "业绩预告", "业绩超预期", "不及预期",
    },
    # 重组/并购
    "restructuring": {
        "重组", "并购", "收购", "借壳", "资产注入",
        "合并", "分立", "剥离", "出售资产",
    },
    # 分红/送转
    "dividend": {
        "分红", "派息", "送股", "转增", "高送转",
        "股息", "除权", "除息", "股权登记",
    },
    # 契约/订单
    "contract": {
        "合同", "中标", "订单", "签约", "签订",
        "战略合作", "框架协议", "供货", "大单",
    },
    # 评级/研报
    "rating": {
        "评级", "买入", "增持", "减持", "卖出",
        "研报", "目标价", "上调", "下调",
    },
    # 增减持/内部交易
    "insider": {
        "增持", "减持", "回购", "套现",
        "增持计划", "减持计划", "大股东",
    },
    # IPO/再融资
    "capital_raising": {
        "IPO", "首发", "上市", "定增", "配股",
        "可转债", "发债", "融资", "募资",
    },
    # 股权质押
    "pledge": {
        "质押", "解除质押", "补充质押", "质押比例",
        "平仓", "爆仓",
    },
    # 监管/处罚
    "regulatory": {
        "处罚", "立案", "调查", "违规", "警告",
        "罚款", "监管", "问询", "关注函",
        "警示函", "责令", "ST", "退市", "风险警示",
    },
    # 政策
    "policy": {
        "政策", "规划", "补贴", "降准", "降息",
        "减税", "降费", "改革", "开放",
        "十四五", "专项", "扶持",
    },
    # 宏观
    "macro": {
        "GDP", "CPI", "PMI", "M2", "社融",
        "外贸", "进出口", "消费", "投资",
        "通胀", "通缩", "利率", "汇率",
    },
    # 行业动态
    "industry_news": {
        "行业", "板块", "产业链", "上下游",
        "产能", "供给", "需求", "价格",
        "涨价", "降价", "供需",
    },
}

# 反向匹配：类别 → 可能涉及的行业关键词
POLICY_INDUSTRY_MAP: dict[str, set[str]] = {
    "新能源": {"新能源", "光伏", "风电", "锂电", "储能", "新能源汽车", "充电桩"},
    "半导体": {"半导体", "芯片", "集成电路", "光刻", "封测"},
    "医药": {"医药", "医疗", "创新药", "CXO", "生物医药", "医疗器械"},
    "消费": {"消费", "白酒", "食品", "零售", "家电", "旅游"},
    "金融": {"金融", "银行", "保险", "券商", "信托"},
    "地产": {"地产", "房地产", "物业", "住房", "楼市"},
    "AI": {"人工智能", "AI", "大模型", "算力", "数据"},
    "军工": {"军工", "国防", "航天", "航空"},
    "农业": {"农业", "种业", "猪肉", "粮食"},
}


def classify_news(title: str, content: str = "") -> list[str]:
    """返回新闻匹配到的所有类别列表

    Args:
        title: 新闻标题
        content: 新闻正文（可选）

    Returns:
        类别列表，如 ["earnings", "contract"]
    """
    text = f"{title} {content}".lower()
    matched: list[str] = []
    for category, keywords in NEWS_CATEGORIES.items():
        for kw in keywords:
            if kw.lower() in text:
                matched.append(category)
                break
    return matched


def extract_event_info(title: str, content: str = "") -> dict:
    """从新闻中提取关键事件信息

    Returns:
        dict 包含:
        - categories: 分类列表
        - has_amount: 是否包含金额相关表述
        - has_percentage: 是否包含百分比
        - matched_policy_industries: 涉及的政策行业
    """
    text = f"{title} {content}"
    result: dict = {
        "categories": classify_news(title, content),
        "has_amount": bool(re.search(r"[\d,]+\.?\d*\s*亿[元]?|[\d,]+\.?\d*\s*万[元]?", text)),
        "has_percentage": bool(re.search(r"[\d.]+%", text)),
        "matched_policy_industries": [],
    }
    for industry, keywords in POLICY_INDUSTRY_MAP.items():
        for kw in keywords:
            if kw in text:
                result["matched_policy_industries"].append(industry)
                break
    return result
