"""
Mock 数据源适配器

用于测试和开发环境，生成符合真实数据分布的随机数据。
所有方法都继承自 AbstractDataSource 并实现全部抽象方法。

数据特点:
- 同一股票代码每次调用返回相同数据（确定性）
- 不同股票有不同的价格区间、波动率、估值水平
- 财务数据与估值数据之间保持基本逻辑一致性
- 行情数据包含合理的涨跌停、量能变化
"""

from __future__ import annotations

import hashlib
import logging
from datetime import datetime

import numpy as np
import pandas as pd

logger = logging.getLogger(__name__)

from .abstract_data_source import (
    AbstractDataSource,
    AdjustType,
    FinancialTable,
    IndustryLevel,
    MinuteFreq,
    ReportPeriod,
)

# 中国A股交易日历（简化版，仅排除周末，实际应排除节假日）
CHINA_TRADING_HOURS = {
    "morning_start": "09:30",
    "morning_end": "11:30",
    "afternoon_start": "13:00",
    "afternoon_end": "15:00",
}

# 中国A股节假日（仅列工作日休市日，周末由 bdate_range 自动排除）
# 数据来源: 中国证监会每年发布的节假日休市安排
# 覆盖2020-2027主要节假日，后续年份需补充
_CHINA_HOLIDAYS = {
    "2020-01-01",
    "2020-01-24",
    "2020-01-27",
    "2020-01-28",
    "2020-01-29",
    "2020-01-30",
    "2020-04-06",
    "2020-05-01",
    "2020-05-04",
    "2020-05-05",
    "2020-06-25",
    "2020-06-26",
    "2020-10-01",
    "2020-10-02",
    "2020-10-05",
    "2020-10-06",
    "2020-10-07",
    "2020-10-08",
    "2021-01-01",
    "2021-02-11",
    "2021-02-12",
    "2021-02-15",
    "2021-02-16",
    "2021-02-17",
    "2021-04-05",
    "2021-05-03",
    "2021-05-04",
    "2021-05-05",
    "2021-06-14",
    "2021-09-20",
    "2021-09-21",
    "2021-10-01",
    "2021-10-04",
    "2021-10-05",
    "2021-10-06",
    "2021-10-07",
    "2022-01-03",
    "2022-01-31",
    "2022-02-01",
    "2022-02-02",
    "2022-02-03",
    "2022-02-04",
    "2022-04-04",
    "2022-04-05",
    "2022-05-02",
    "2022-05-03",
    "2022-05-04",
    "2022-06-03",
    "2022-09-12",
    "2022-10-03",
    "2022-10-04",
    "2022-10-05",
    "2022-10-06",
    "2022-10-07",
    "2023-01-02",
    "2023-01-23",
    "2023-01-24",
    "2023-01-25",
    "2023-01-26",
    "2023-01-27",
    "2023-04-05",
    "2023-05-01",
    "2023-05-02",
    "2023-05-03",
    "2023-06-22",
    "2023-06-23",
    "2023-09-29",
    "2023-10-02",
    "2023-10-03",
    "2023-10-04",
    "2023-10-05",
    "2023-10-06",
    "2024-01-01",
    "2024-02-12",
    "2024-02-13",
    "2024-02-14",
    "2024-02-15",
    "2024-02-16",
    "2024-04-04",
    "2024-04-05",
    "2024-05-01",
    "2024-05-02",
    "2024-05-03",
    "2024-06-10",
    "2024-09-16",
    "2024-09-17",
    "2024-10-01",
    "2024-10-02",
    "2024-10-03",
    "2024-10-04",
    "2024-10-07",
    "2025-01-01",
    "2025-01-28",
    "2025-01-29",
    "2025-01-30",
    "2025-01-31",
    "2025-02-03",
    "2025-02-04",
    "2025-04-04",
    "2025-05-01",
    "2025-05-02",
    "2025-05-05",
    "2025-06-02",
    "2025-10-01",
    "2025-10-02",
    "2025-10-03",
    "2025-10-06",
    "2025-10-07",
    "2025-10-08",
    "2026-01-01",
    "2026-01-02",
    "2026-02-17",
    "2026-02-18",
    "2026-02-19",
    "2026-02-20",
    "2026-04-06",
    "2026-04-07",
    "2026-05-01",
    "2026-05-04",
    "2026-05-05",
    "2026-06-19",
    "2026-09-25",
    "2026-10-01",
    "2026-10-02",
    "2026-10-05",
    "2026-10-06",
    "2026-10-07",
    "2027-01-01",
    "2027-02-05",
    "2027-02-08",
    "2027-02-09",
    "2027-02-10",
    "2027-02-11",
    "2027-04-05",
    "2027-04-06",
    "2027-05-03",
    "2027-05-04",
    "2027-05-05",
    "2027-06-09",
    "2027-09-15",
    "2027-10-01",
    "2027-10-04",
    "2027-10-05",
    "2027-10-06",
    "2027-10-07",
}

# 申万行业分类
SW_L1_INDUSTRIES = [
    "农林牧渔",
    "基础化工",
    "钢铁",
    "有色金属",
    "电子",
    "家用电器",
    "食品饮料",
    "纺织服饰",
    "轻工制造",
    "医药生物",
    "公用事业",
    "交通运输",
    "房地产",
    "商贸零售",
    "社会服务",
    "银行",
    "非银金融",
    "综合",
    "建筑材料",
    "建筑装饰",
    "电力设备",
    "国防军工",
    "计算机",
    "传媒",
    "通信",
    "煤炭",
    "石油石化",
    "环保",
    "美容护理",
    "机械设备",
    "汽车",
    "纺织",
]

SW_L2_INDUSTRIES = [
    "种植业",
    "渔业",
    "化学原料",
    "化学制品",
    "钢铁",
    "工业金属",
    "贵金属",
    "半导体",
    "光学光电子",
    "白色家电",
    "黑色家电",
    "白酒",
    "食品加工",
    "服装家纺",
    "化学制药",
    "生物制品",
    "电力",
    "燃气",
    "港口航运",
    "房地产开发",
    "零售",
    "酒店餐饮",
    "银行",
    "证券",
    "保险",
    "水泥制造",
    "装修装饰",
    "光伏设备",
    "电池",
    "军工装备",
    "软件开发",
    "互联网服务",
    "通信设备",
    "煤炭开采",
    "石油开采",
    "环境治理",
    "美容护理",
    "通用设备",
    "汽车零部件",
    "汽车整车",
]

SW_L3_INDUSTRIES = [
    "粮食种植",
    "海洋捕捞",
    "氮肥",
    "纯碱",
    "普钢",
    "铜",
    "黄金",
    "集成电路",
    "LED",
    "空调",
    "彩电",
    "高端白酒",
    "肉制品",
    "男装",
    "化学原料药",
    "疫苗",
    "火力发电",
    "天然气",
    "港口",
    "住宅开发",
    "百货零售",
    "旅游酒店",
    "国有银行",
    "股份制银行",
    "券商",
    "寿险",
    "水泥",
    "装修工程",
    "光伏组件",
    "锂电池",
]

# 股票代码 -> 真实名称映射（覆盖主要A股）
STOCK_NAME_MAP = {
    "000001": "平安银行",
    "000002": "万科A",
    "000063": "中兴通讯",
    "000100": "TCL科技",
    "000157": "中联重科",
    "000333": "美的集团",
    "000338": "潍柴动力",
    "000425": "徐工机械",
    "000538": "云南白药",
    "000568": "泸州老窖",
    "000596": "古井贡酒",
    "000625": "长安汽车",
    "000651": "格力电器",
    "000661": "长春高新",
    "000725": "京东方A",
    "000768": "中航西飞",
    "000776": "广发证券",
    "000783": "长江证券",
    "000792": "盐湖股份",
    "000799": "酒鬼酒",
    "000858": "五粮液",
    "000895": "双汇发展",
    "000938": "紫光股份",
    "000963": "华东医药",
    "000977": "浪潮信息",
    "000983": "山西焦煤",
    "000999": "华润三九",
    "001979": "招商蛇口",
    "002001": "新和成",
    "002007": "华兰生物",
    "002008": "大族激光",
    "002027": "分众传媒",
    "002028": "思源电气",
    "002032": "苏泊尔",
    "002044": "美年健康",
    "002049": "紫光国微",
    "002050": "三花智控",
    "002074": "国轩高科",
    "002078": "太阳纸业",
    "002129": "TCL中环",
    "002142": "宁波银行",
    "002156": "通富微电",
    "002179": "中航光电",
    "002185": "华天科技",
    "002230": "科大讯飞",
    "002236": "大华股份",
    "002241": "歌尔股份",
    "002252": "上海莱士",
    "002271": "东方雨虹",
    "002273": "水晶光电",
    "002304": "洋河股份",
    "002311": "海大集团",
    "002352": "顺丰控股",
    "002353": "杰瑞股份",
    "002371": "北方华创",
    "002384": "东山精密",
    "002405": "四维图新",
    "002407": "多氟多",
    "002410": "广联达",
    "002415": "海康威视",
    "002422": "科伦药业",
    "002456": "欧菲光",
    "002460": "赣锋锂业",
    "002463": "沪电股份",
    "002466": "天齐锂业",
    "002475": "立讯精密",
    "002493": "荣盛石化",
    "002507": "涪陵榨菜",
    "002508": "老板电器",
    "002555": "三七互娱",
    "002557": "洽洽食品",
    "002558": "巨人网络",
    "002594": "比亚迪",
    "002601": "龙佰集团",
    "002603": "以岭药业",
    "002624": "完美世界",
    "002648": "卫星化学",
    "002714": "牧原股份",
    "002709": "天赐材料",
    "002747": "埃斯顿",
    "002812": "恩捷股份",
    "002821": "凯莱英",
    "002841": "视源股份",
    "002847": "盐津铺子",
    "002916": "深南电路",
    "002920": "德赛西威",
    "002938": "鹏鼎控股",
    "002945": "华林证券",
    "002946": "新乳业",
    "300014": "亿纬锂能",
    "300015": "爱尔眼科",
    "300033": "同花顺",
    "300059": "东方财富",
    "300122": "智飞生物",
    "300124": "汇川技术",
    "300142": "沃森生物",
    "300274": "阳光电源",
    "300347": "泰格医药",
    "300498": "温氏股份",
    "300750": "宁德时代",
    "300760": "迈瑞医疗",
    "600000": "浦发银行",
    "600009": "上海机场",
    "600010": "包钢股份",
    "600011": "华能国际",
    "600015": "华夏银行",
    "600016": "民生银行",
    "600018": "上港集团",
    "600019": "宝钢股份",
    "600025": "华能水电",
    "600027": "华电国际",
    "600028": "中国石化",
    "600029": "南方航空",
    "600030": "中信证券",
    "600031": "三一重工",
    "600036": "招商银行",
    "600038": "中直股份",
    "600039": "川投能源",
    "600048": "保利发展",
    "600050": "中国联通",
    "600056": "中国医药",
    "600061": "国投资本",
    "600066": "宇通客车",
    "600085": "同仁堂",
    "600089": "特变电工",
    "600104": "上汽集团",
    "600111": "北方稀土",
    "600115": "中国东航",
    "600150": "中国船舶",
    "600161": "天坛生物",
    "600176": "中国巨石",
    "600183": "生益科技",
    "600188": "兖矿能源",
    "600196": "复星医药",
    "600219": "南山铝业",
    "600233": "圆通速递",
    "600276": "恒瑞医药",
    "600309": "万华化学",
    "600332": "白云山",
    "600346": "恒力石化",
    "600362": "江西铜业",
    "600372": "中航机载",
    "600406": "国电南瑞",
    "600415": "小商品城",
    "600436": "片仔癀",
    "600438": "通威股份",
    "600489": "中金黄金",
    "600515": "海南机场",
    "600519": "贵州茅台",
    "600547": "山东黄金",
    "600570": "恒生电子",
    "600584": "长电科技",
    "600585": "海螺水泥",
    "600588": "用友网络",
    "600600": "青岛啤酒",
    "600660": "福耀玻璃",
    "600674": "川投能源",
    "600690": "海尔智家",
    "600741": "华域汽车",
    "600745": "闻泰科技",
    "600760": "中航沈飞",
    "600809": "山西汾酒",
    "600837": "海通证券",
    "600845": "宝信软件",
    "600887": "伊利股份",
    "600893": "航发动力",
    "600900": "长江电力",
    "600905": "三峡能源",
    "600918": "中泰证券",
    "600919": "江苏银行",
    "600958": "东方证券",
    "600989": "宝丰能源",
    "600999": "招商证券",
    "601006": "大秦铁路",
    "601012": "隆基绿能",
    "601066": "中信建投",
    "601088": "中国神华",
    "601100": "恒立液压",
    "601111": "中国国航",
    "601117": "中国化学",
    "601138": "工业富联",
    "601166": "兴业银行",
    "601186": "中国铁建",
    "601211": "国泰君安",
    "601225": "陕西煤业",
    "601229": "上海银行",
    "601288": "农业银行",
    "601318": "中国平安",
    "601319": "中国人保",
    "601328": "交通银行",
    "601336": "新华保险",
    "601360": "三六零",
    "601377": "兴业证券",
    "601390": "中国中铁",
    "601398": "工商银行",
    "601600": "中国铝业",
    "601601": "中国太保",
    "601607": "上海医药",
    "601618": "中国中冶",
    "601628": "中国人寿",
    "601633": "长城汽车",
    "601658": "邮储银行",
    "601668": "中国建筑",
    "601669": "中国电建",
    "601688": "华泰证券",
    "601689": "拓普集团",
    "601698": "中国卫通",
    "601699": "潞安环能",
    "601727": "上海电气",
    "601766": "中国中车",
    "601788": "光大证券",
    "601799": "星宇股份",
    "601800": "中国交建",
    "601808": "中海油服",
    "601816": "京沪高铁",
    "601818": "光大银行",
    "601838": "成都银行",
    "601857": "中国石油",
    "601865": "福莱特",
    "601872": "招商轮船",
    "601877": "正泰电器",
    "601878": "浙商证券",
    "601881": "中国银河",
    "601888": "中国中免",
    "601898": "中煤能源",
    "601899": "紫金矿业",
    "601901": "方正证券",
    "601916": "浙商银行",
    "601919": "中远海控",
    "601939": "建设银行",
    "601985": "中国核电",
    "601988": "中国银行",
    "601989": "中国重工",
    "601995": "中金公司",
    "601998": "中信银行",
    "603019": "中科曙光",
    "603195": "公牛集团",
    "603259": "药明康德",
    "603260": "合盛硅业",
    "603288": "海天味业",
    "603296": "华勤技术",
    "603345": "安井食品",
    "603392": "万泰生物",
    "603501": "韦尔股份",
    "603658": "安图生物",
    "603799": "华友钴业",
    "603806": "福斯特",
    "603833": "欧派家居",
    "603899": "晨光股份",
    "603986": "兆易创新",
    "603993": "洛阳钼业",
    "605117": "德业股份",
    "605499": "东鹏饮料",
    "688001": "华兴源创",
    "688012": "中微公司",
    "688036": "传音控股",
    "688111": "金山办公",
    "688126": "沪硅产业",
    "688169": "石头科技",
    "688180": "君实生物",
    "688185": "康希诺",
    "688187": "时代电气",
    "688256": "寒武纪",
    "688396": "华润微",
    "688599": "天合光能",
    "688981": "中芯国际",
}

# 指数代码 -> 名称映射
INDEX_NAME_MAP = {
    "000001": "上证指数",
    "000016": "上证50",
    "000300": "沪深300",
    "000852": "中证1000",
    "000905": "中证500",
    "399001": "深证成指",
    "399006": "创业板指",
    "399673": "创业板50",
}

# 行业典型估值水平
INDUSTRY_VALUATION = {
    "银行": {"pe": 5.5, "pb": 0.6},
    "房地产": {"pe": 8.0, "pb": 0.8},
    "钢铁": {"pe": 10.0, "pb": 0.9},
    "煤炭": {"pe": 7.0, "pb": 1.0},
    "石油石化": {"pe": 9.0, "pb": 0.9},
    "建筑材料": {"pe": 12.0, "pb": 1.5},
    "建筑装饰": {"pe": 11.0, "pb": 1.0},
    "家用电器": {"pe": 14.0, "pb": 3.0},
    "汽车": {"pe": 18.0, "pb": 2.0},
    "食品饮料": {"pe": 30.0, "pb": 8.0},
    "医药生物": {"pe": 35.0, "pb": 5.0},
    "电子": {"pe": 30.0, "pb": 4.0},
    "计算机": {"pe": 45.0, "pb": 5.0},
    "传媒": {"pe": 25.0, "pb": 3.0},
    "通信": {"pe": 22.0, "pb": 2.5},
    "电力设备": {"pe": 25.0, "pb": 3.5},
    "国防军工": {"pe": 50.0, "pb": 4.0},
    "机械设备": {"pe": 22.0, "pb": 2.5},
    "公用事业": {"pe": 18.0, "pb": 1.5},
    "交通运输": {"pe": 15.0, "pb": 1.5},
    "非银金融": {"pe": 16.0, "pb": 1.3},
    "农林牧渔": {"pe": 20.0, "pb": 3.0},
    "基础化工": {"pe": 15.0, "pb": 2.0},
    "有色金属": {"pe": 18.0, "pb": 2.5},
    "纺织服饰": {"pe": 18.0, "pb": 2.0},
    "轻工制造": {"pe": 20.0, "pb": 2.5},
    "商贸零售": {"pe": 22.0, "pb": 2.0},
    "社会服务": {"pe": 35.0, "pb": 4.0},
    "综合": {"pe": 25.0, "pb": 2.0},
    "环保": {"pe": 22.0, "pb": 2.0},
    "美容护理": {"pe": 35.0, "pb": 6.0},
}


class MockDataSource(AbstractDataSource):
    """Mock 数据源，生成随机但合理的数据用于测试

    核心设计原则:
    1. 每个股票有独立的 RNG 种子，保证同一股票每次返回相同数据
    2. 股票特征（价格、波动率、估值）由代码决定，具有持续性
    3. 行情、估值、财务数据之间保持基本逻辑一致性
    4. 数据分布符合A股真实特征
    """

    def __init__(self, seed: int = 42):
        self._global_seed = seed
        self._global_rng = np.random.RandomState(seed)

    def _hash_to_int(self, key: str) -> int:
        """将字符串哈希为正整数，保证确定性"""
        return int(hashlib.md5(key.encode()).hexdigest(), 16) % (2**31)

    def _get_symbol_rng(self, symbol: str, suffix: str = "") -> np.random.RandomState:
        """为指定股票生成独立的 RNG，保证同一股票每次使用相同的随机序列"""
        seed = self._hash_to_int(f"{symbol}_{suffix}_{self._global_seed}")
        return np.random.RandomState(seed)

    def is_available(self) -> bool:
        return True

    def _get_trading_dates(
        self, start_date: str | None, end_date: str | None, count: int | None = None
    ) -> pd.DatetimeIndex:
        """获取交易日序列（排除周末和中国节假日）"""
        if count is not None:
            # 如果指定了 count，从今天往前推
            end = pd.Timestamp.today()
            start = end - pd.Timedelta(days=count * 2)  # 大约两倍天数确保有足够交易日
            all_dates = pd.date_range(start=start, end=end, freq="B")
            holiday_dates = pd.to_datetime(list(_CHINA_HOLIDAYS))
            all_dates = all_dates[~all_dates.isin(holiday_dates)]
            return pd.DatetimeIndex(all_dates[-count:])
        if start_date is not None and end_date is not None:
            all_dates = pd.date_range(start=start_date, end=end_date, freq="B")
        else:
            default_start = "2020-01-01" if start_date is None else start_date
            default_end = "2026-12-31" if end_date is None else end_date
            all_dates = pd.date_range(start=default_start, end=default_end, freq="B")

        holiday_dates = pd.to_datetime(list(_CHINA_HOLIDAYS))
        all_dates = all_dates[~all_dates.isin(holiday_dates)]
        return pd.DatetimeIndex(all_dates)

    def _get_stock_characteristics(self, symbol: str) -> dict:
        """获取股票的基本特征（价格区间、波动率、市值等）"""
        code = self._normalize_symbol(symbol)
        rng = self._get_symbol_rng(code, "characteristics")

        # 根据代码前缀判断板块
        is_star = code.startswith(("688", "689"))  # 科创板
        is_gem = code.startswith(("300", "301"))  # 创业板
        is_main = not is_star and not is_gem  # 主板

        # 价格区间（不同板块有不同特征）
        if is_star:
            base_price = rng.uniform(20, 200)
            volatility = rng.uniform(0.025, 0.045)
        elif is_gem:
            base_price = rng.uniform(10, 150)
            volatility = rng.uniform(0.022, 0.040)
        else:
            base_price = rng.uniform(5, 100)
            volatility = rng.uniform(0.015, 0.035)

        # 市值（亿元）
        market_cap = rng.uniform(20, 5000) * 1e8

        # 流通比例
        float_ratio = rng.uniform(0.4, 1.0)

        # 日均成交量（股）
        avg_volume = rng.uniform(1e6, 5e7)

        # 年化收益率漂移
        annual_drift = rng.uniform(-0.05, 0.20)

        return {
            "base_price": base_price,
            "volatility": volatility,
            "market_cap": market_cap,
            "float_ratio": float_ratio,
            "avg_volume": avg_volume,
            "annual_drift": annual_drift,
            "is_star": is_star,
            "is_gem": is_gem,
            "is_main": is_main,
        }

    # ==================== 1. 行情数据 ====================

    def get_stock_daily(
        self,
        symbol: str | list[str],
        start_date: str | None = None,
        end_date: str | None = None,
        count: int | None = None,
        adjust: AdjustType = "qfq",
    ) -> pd.DataFrame | dict[str, pd.DataFrame]:
        if isinstance(symbol, list):
            return {
                s: self.get_stock_daily(s, start_date, end_date, count, adjust)
                for s in symbol
            }
        """获取单只股票的日线行情数据（Mock）

        模拟真实的股价走势:
        - 使用几何布朗运动生成价格序列
        - 包含趋势、波动和均值回归特征
        - 成交量与价格变动相关
        - 换手率与市值相关
        - 未来日期返回空 DataFrame
        """
        dates = self._get_trading_dates(start_date, end_date)
        n = len(dates)
        if n == 0:
            return pd.DataFrame()

        if dates[0] > pd.Timestamp.today():
            return pd.DataFrame()

        code = self._normalize_symbol(symbol)
        rng = self._get_symbol_rng(code, "daily")
        chars = self._get_stock_characteristics(symbol)

        base_price = chars["base_price"]
        volatility = chars["volatility"]
        annual_drift = chars["annual_drift"]
        daily_drift = annual_drift / 252

        returns = np.zeros(n)
        mean_price = base_price
        for i in range(n):
            mean_reversion = -0.01 * (mean_price - base_price) / base_price
            returns[i] = (
                daily_drift + mean_reversion + rng.normal(0, volatility / np.sqrt(252))
            )
            mean_price = base_price + np.sum(returns[: i + 1])

        log_prices = np.log(base_price) + np.cumsum(returns)
        closes = np.exp(log_prices)
        closes = np.clip(closes, base_price * 0.3, base_price * 3.0)

        # 生成 OHLC 数据
        daily_range = rng.uniform(0.01, 0.04, n)
        open_prices = closes * (1 + rng.normal(0, 0.005, n))
        high_prices = np.maximum(open_prices, closes) * (
            1 + rng.uniform(0, daily_range, n)
        )
        low_prices = np.minimum(open_prices, closes) * (
            1 - rng.uniform(0, daily_range, n)
        )

        # 成交量：与价格波动正相关，包含一定的趋势
        base_volume = chars["avg_volume"]
        volume_noise = rng.lognormal(0, 0.5, n)
        volume_trend = 1 + 0.5 * np.abs(returns) / volatility  # 波动大时成交量放大
        volume = (base_volume * volume_noise * volume_trend).astype(int)
        volume = np.clip(volume, int(base_volume * 0.1), int(base_volume * 10))

        # 成交额
        amount = volume * closes

        # 换手率：与流通市值相关
        float_cap = chars["market_cap"] * chars["float_ratio"]
        base_turnover = base_volume * base_price / float_cap if float_cap > 0 else 0.02
        turnover_rate = base_turnover * volume_noise * rng.uniform(0.8, 1.2, n)
        turnover_rate = np.clip(turnover_rate, 0.001, 0.30)

        df = pd.DataFrame(
            {
                "open": np.round(open_prices, 2),
                "high": np.round(high_prices, 2),
                "low": np.round(low_prices, 2),
                "close": np.round(closes, 2),
                "volume": volume,
                "amount": np.round(amount, 2),
                "turnover_rate": np.round(turnover_rate, 4),
            },
            index=dates,
        )

        df.index.name = "date"

        if count is not None:
            df = df.tail(count)

        return df

    def get_stock_minute(
        self,
        symbol: str,
        date: str,
        freq: MinuteFreq = "5min",
    ) -> pd.DataFrame:
        """获取单只股票的分时行情数据（Mock）

        模拟真实的日内走势:
        - 开盘和收盘时段成交量较大（U型）
        - 价格连续变动，不会跳跃太大
        - 不同频率对应不同的K线数量
        """
        code = self._normalize_symbol(symbol)
        rng = self._get_symbol_rng(code, f"minute_{date}")
        chars = self._get_stock_characteristics(symbol)

        # 确定时间段和K线数量
        if freq == "1min":
            n = 240
            times = []
            for i in range(240):
                if i < 120:
                    total_minutes = 9 * 60 + 30 + i
                else:
                    total_minutes = 13 * 60 + (i - 120)
                h, m = divmod(total_minutes, 60)
                times.append(pd.Timestamp(f"{date} {h:02d}:{m:02d}:00"))
        elif freq == "5min":
            n = 48
            times = []
            for i in range(48):
                if i < 24:
                    total_minutes = 9 * 60 + 30 + i * 5
                else:
                    total_minutes = 13 * 60 + (i - 24) * 5
                h, m = divmod(total_minutes, 60)
                times.append(pd.Timestamp(f"{date} {h:02d}:{m:02d}:00"))
        elif freq == "15min":
            n = 16
            times = []
            for i in range(16):
                if i < 8:
                    total_minutes = 9 * 60 + 30 + i * 15
                else:
                    total_minutes = 13 * 60 + (i - 8) * 15
                h, m = divmod(total_minutes, 60)
                times.append(pd.Timestamp(f"{date} {h:02d}:{m:02d}:00"))
        elif freq == "30min":
            n = 8
            times = [
                pd.Timestamp(f"{date} 09:30:00"),
                pd.Timestamp(f"{date} 10:00:00"),
                pd.Timestamp(f"{date} 10:30:00"),
                pd.Timestamp(f"{date} 11:00:00"),
                pd.Timestamp(f"{date} 13:00:00"),
                pd.Timestamp(f"{date} 13:30:00"),
                pd.Timestamp(f"{date} 14:00:00"),
                pd.Timestamp(f"{date} 14:30:00"),
            ]
        else:  # 60min
            n = 4
            times = [
                pd.Timestamp(f"{date} 10:30:00"),
                pd.Timestamp(f"{date} 11:30:00"),
                pd.Timestamp(f"{date} 14:00:00"),
                pd.Timestamp(f"{date} 15:00:00"),
            ]

        # 生成价格序列（日内随机游走）
        base_price = chars["base_price"]
        intraday_vol = chars["volatility"] / np.sqrt(252) * 1.0
        price_changes = rng.normal(0, intraday_vol, n)
        closes = base_price + np.cumsum(price_changes)
        closes = np.clip(closes, base_price * 0.90, base_price * 1.10)

        # OHLC
        opens = closes + rng.normal(0, intraday_vol * 0.3, n)
        highs = np.maximum(opens, closes) + rng.uniform(0, intraday_vol, n)
        lows = np.minimum(opens, closes) - rng.uniform(0, intraday_vol, n)

        # 成交量：U型分布（开盘和收盘时段成交量大）
        u_shape = np.ones(n)
        for i in range(n):
            t = i / max(n - 1, 1)
            u_shape[i] = 1.5 + 2.0 * (t - 0.5) ** 2  # U型
        base_volume = int(chars["avg_volume"] / n)
        volume = (base_volume * u_shape * rng.lognormal(0, 0.3, n)).astype(int)
        volume = np.clip(volume, 100, int(chars["avg_volume"] * 0.1))
        amount = volume * closes

        return pd.DataFrame(
            {
                "open": np.round(opens, 2),
                "high": np.round(highs, 2),
                "low": np.round(lows, 2),
                "close": np.round(closes, 2),
                "volume": volume,
                "amount": np.round(amount, 2),
            },
            index=pd.DatetimeIndex(times),
        )

    def get_call_auction(
        self,
        symbol: str,
        date: str,
    ) -> pd.DataFrame:
        """获取单只股票的集合竞价数据（Mock）

        集合竞价时间: 09:15-09:25
        模拟真实的竞价过程:
        - 价格逐渐收敛
        - 成交量逐渐放大
        """
        code = self._normalize_symbol(symbol)
        rng = self._get_symbol_rng(code, f"auction_{date}")
        chars = self._get_stock_characteristics(symbol)

        # 生成 09:15:00 到 09:25:00 的时间序列（每30秒一个点）
        times = pd.date_range(f"{date} 09:15:00", periods=21, freq="30s")
        n = len(times)

        base_price = chars["base_price"]

        # 价格：初期波动大，后期收敛
        initial_spread = base_price * 0.02
        prices = base_price + initial_spread * (1 - np.arange(n) / n) * rng.normal(
            0, 1, n
        )
        prices = np.clip(prices, base_price * 0.95, base_price * 1.05)

        # 成交量：后期放大
        volume = (rng.uniform(100, 1000, n) * (1 + np.arange(n) / n * 5)).astype(int)
        amount = volume * prices

        # 买卖盘量
        bid_volume = (volume * rng.uniform(0.8, 1.2, n)).astype(int)
        ask_volume = (volume * rng.uniform(0.8, 1.2, n)).astype(int)

        return pd.DataFrame(
            {
                "price": np.round(prices, 2),
                "volume": volume,
                "amount": np.round(amount, 2),
                "bid_volume": bid_volume,
                "ask_volume": ask_volume,
            },
            index=times,
        )

    # ==================== 2. 估值数据 ====================

    def get_valuation(
        self,
        symbol: str | list[str],
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame | dict[str, pd.DataFrame]:
        if isinstance(symbol, list):
            return {s: self.get_valuation(s, start_date, end_date) for s in symbol}
        """获取单只股票的估值数据（Mock）

        估值特征:
        - PE/PB/PS/PCF 之间保持合理比例关系
        - 市值有趋势性变化
        - 估值水平与行业特征相关
        """
        dates = self._get_trading_dates(start_date, end_date)
        n = len(dates)
        if n == 0:
            return pd.DataFrame()

        code = self._normalize_symbol(symbol)
        rng = self._get_symbol_rng(code, "valuation")
        chars = self._get_stock_characteristics(symbol)

        # 获取行业信息确定估值中枢
        info = self.get_stock_info(symbol)
        industry = info.get("industry", "")
        industry_val = INDUSTRY_VALUATION.get(industry, {"pe": 25.0, "pb": 3.0})

        # PE: 围绕行业中枢波动，有均值回归
        target_pe = industry_val["pe"]
        pe_shock = rng.normal(0, 0.02, n)
        pe = np.zeros(n)
        pe[0] = target_pe * rng.uniform(0.8, 1.2)
        for i in range(1, n):
            pe[i] = pe[i - 1] + 0.02 * (target_pe - pe[i - 1]) + target_pe * pe_shock[i]
        pe = np.clip(pe, 3, 150)

        # PB: 与 PE 相关（PB = PE * ROE），假设 ROE 在 5%-25% 之间
        roe = rng.uniform(0.05, 0.25)
        pb = pe * roe * rng.uniform(0.9, 1.1, n)
        pb = np.clip(pb, 0.3, 20)

        # PS: 与 PE 相关（PS = PE * 净利率），假设净利率 3%-25%
        net_margin = rng.uniform(0.03, 0.25)
        ps = pe * net_margin * rng.uniform(0.9, 1.1, n)
        ps = np.clip(ps, 0.2, 30)

        # PCF: 与 PE 相关（通常 PCF < PE，因为折旧）
        pcf = pe * rng.uniform(0.6, 0.9, n)
        pcf = np.clip(pcf, 3, 100)

        # 市值：有趋势性变化
        market_cap = chars["market_cap"] * np.exp(
            np.cumsum(rng.normal(0.0003, 0.015, n))
        )
        market_cap = np.clip(market_cap, 1e9, 1e12)

        # 流通市值
        circulating_cap = market_cap * chars["float_ratio"] * rng.uniform(0.98, 1.02, n)

        return pd.DataFrame(
            {
                "pe_ratio": np.round(pe, 2),
                "pb_ratio": np.round(pb, 2),
                "ps_ratio": np.round(ps, 2),
                "pcf_ratio": np.round(pcf, 2),
                "market_cap": np.round(market_cap, 2),
                "circulating_market_cap": np.round(circulating_cap, 2),
            },
            index=pd.DatetimeIndex(dates),
        )

    def get_index_valuation(
        self,
        index_symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取指数的估值数据（Mock）

        指数估值特征:
        - PE 在 8-30 之间
        - PB 在 0.8-5 之间
        - 有均值回归特征
        """
        dates = self._get_trading_dates(start_date, end_date)
        n = len(dates)
        if n == 0:
            return pd.DataFrame()

        code = self._normalize_symbol(index_symbol)
        rng = self._get_symbol_rng(code, "index_valuation")

        # 不同指数有不同的估值中枢
        index_pe_map = {
            "000300": (12.0, 1.4),  # 沪深300
            "000016": (10.0, 1.2),  # 上证50
            "000905": (22.0, 2.2),  # 中证500
            "000852": (28.0, 2.8),  # 中证1000
            "399006": (35.0, 4.5),  # 创业板指
            "000001": (13.0, 1.3),  # 上证指数
        }
        target_pe, target_pb = index_pe_map.get(code, (18.0, 2.0))

        # PE: 均值回归
        pe_shock = rng.normal(0, 0.015, n)
        pe = np.zeros(n)
        pe[0] = target_pe * rng.uniform(0.9, 1.1)
        for i in range(1, n):
            pe[i] = pe[i - 1] + 0.03 * (target_pe - pe[i - 1]) + target_pe * pe_shock[i]
        pe = np.clip(pe, 5, 60)

        # PB: 与 PE 相关
        pb = pe * (target_pb / target_pe) * rng.uniform(0.95, 1.05, n)
        pb = np.clip(pb, 0.5, 8)

        return pd.DataFrame(
            {
                "pe": np.round(pe, 2),
                "pb": np.round(pb, 2),
            },
            index=pd.DatetimeIndex(dates),
        )

    # ==================== 3. 财务数据 ====================

    def get_financial(
        self,
        symbol: str,
        table: FinancialTable,
        period: ReportPeriod = "quarterly",
    ) -> pd.DataFrame:
        """获取单只股票的财务报表数据（Mock）

        财务数据特征:
        - 有季节性（季度数据）
        - 收入有增长趋势
        - 各项指标之间保持勾稽关系
        - 使用中文列名（与 AKShare 返回一致）
        """
        code = self._normalize_symbol(symbol)
        rng = self._get_symbol_rng(code, "financial")
        chars = self._get_stock_characteristics(symbol)

        # 确定报告期
        # 注意：pd.date_range(periods=n, freq="QE") 可能返回 < n 个日期，
        # 因为 QE 会在边界对齐，导致实际生成日期数 < n
        if period == "quarterly":
            n = 55
            dates = pd.date_range(
                end=datetime.now().strftime("%Y-%m-%d"), periods=n, freq="BQE-DEC"
            )
        elif period == "annual":
            n = 25
            dates = pd.date_range(
                end=datetime.now().strftime("%Y-%m-%d"), periods=n, freq="BAE-DEC"
            )
        else:  # ttm
            n = 55
            dates = pd.date_range(
                end=datetime.now().strftime("%Y-%m-%d"), periods=n, freq="BQE-DEC"
            )

        n = len(dates)

        # 基础营收（根据市值反推，市值 = PE * 净利润，净利润 = 营收 * 净利率）
        info = self.get_stock_info(symbol)
        industry = info.get("industry", "")
        industry_val = INDUSTRY_VALUATION.get(industry, {"pe": 25.0, "pb": 3.0})

        target_pe = industry_val["pe"]
        net_margin = rng.uniform(0.05, 0.20)
        base_net_profit = chars["market_cap"] / target_pe
        base_revenue = base_net_profit / net_margin

        # 营收增长（有趋势）
        revenue_growth = rng.uniform(-0.05, 0.25)
        revenues = base_revenue * np.exp(np.arange(n) * revenue_growth / n)
        revenues = revenues * rng.uniform(0.95, 1.05, n)

        if table == "income":
            # 利润表
            cost_ratio = rng.uniform(0.55, 0.85)
            costs = revenues * cost_ratio * rng.uniform(0.98, 1.02, n)

            # 营业利润 = 营收 - 成本 - 费用
            expense_ratio = rng.uniform(0.05, 0.15)
            operating_profit = (
                revenues * (1 - cost_ratio - expense_ratio) * rng.uniform(0.95, 1.05, n)
            )
            operating_profit = np.maximum(operating_profit, revenues * 0.01)

            # 利润总额
            total_profit = operating_profit * rng.uniform(0.95, 1.02, n)

            # 净利润（所得税率约 15%-25%）
            tax_rate = rng.uniform(0.15, 0.25)
            net_profit = total_profit * (1 - tax_rate)

            # 归母净利润（少数股东损益占 0%-10%）
            minority_ratio = rng.uniform(0, 0.10)
            net_profit_attributable = net_profit * (1 - minority_ratio)

            # EPS（总股本）
            shares = chars["market_cap"] / (
                base_price if (base_price := chars["base_price"]) > 0 else 10
            )
            eps = net_profit_attributable / shares

            # 投资收益（对联营和合营公司的投资收益，通常为利润总额的 0%-10%）
            invest_income_associates = (
                total_profit * rng.uniform(0.01, 0.10) * rng.uniform(0.9, 1.1, n)
            )

            # 营业净收益（营业收入 - 营业成本 - 期间费用）
            net_operate_income = (
                revenues
                - costs
                - (revenues * rng.uniform(0.02, 0.10) * rng.uniform(0.95, 1.05, n))
            )

            # 营业总成本 = 营业成本 + 销售费用 + 管理费用 + 财务费用
            sale_expense_val = (
                revenues * rng.uniform(0.02, 0.10) * rng.uniform(0.95, 1.05, n)
            )
            admin_expense_val = (
                revenues * rng.uniform(0.02, 0.08) * rng.uniform(0.95, 1.05, n)
            )
            financial_expense_val = (
                revenues * rng.uniform(0.005, 0.03) * rng.uniform(0.95, 1.05, n)
            )
            total_operating_cost = (
                costs + sale_expense_val + admin_expense_val + financial_expense_val
            )

            # 营业税金及附加（营收的0.5%-1.5%）
            operating_tax = revenues * rng.uniform(0.005, 0.015)

            # 公允价值变动收益（接近0，有正有负）
            fair_value_change_income = revenues * rng.uniform(-0.005, 0.005)

            # 营业外收支净额（营业利润的-2%到+2%）
            non_operating_net_profit = operating_profit * rng.uniform(-0.02, 0.02)

            # 营业外收入/支出
            non_operating_income_val = np.round(
                np.abs(operating_profit * rng.uniform(0.005, 0.02)), 2
            )
            non_operating_expense_val = np.round(
                np.abs(operating_profit * rng.uniform(0.005, 0.02)), 2
            )

            # 利息支出/收入
            interest_expense_val = np.round(
                revenues * rng.uniform(0.003, 0.02) * rng.uniform(0.95, 1.05, n), 2
            )
            interest_income_val = np.round(
                revenues * rng.uniform(0.001, 0.01) * rng.uniform(0.95, 1.05, n), 2
            )
            net_interest_expense = np.round(
                interest_expense_val - interest_income_val, 2
            )

            df = pd.DataFrame(
                {
                    "营业收入": np.round(revenues, 2),
                    "营业成本": np.round(costs, 2),
                    "营业利润": np.round(operating_profit, 2),
                    "利润总额": np.round(total_profit, 2),
                    "净利润": np.round(net_profit, 2),
                    "净利润(归属母公司股东的净利润)": np.round(
                        net_profit_attributable, 2
                    ),
                    "归属于母公司股东的净利润": np.round(net_profit_attributable, 2),
                    "每股收益": np.round(eps, 4),
                    "营业总收入": np.round(revenues, 2),
                    "营业总成本": np.round(total_operating_cost, 2),
                    "销售费用": np.round(sale_expense_val, 2),
                    "管理费用": np.round(admin_expense_val, 2),
                    "财务费用": np.round(financial_expense_val, 2),
                    "利息支出": interest_expense_val,
                    "利息收入": interest_income_val,
                    "所得税费用": np.round(total_profit * tax_rate, 2),
                    "资产减值损失": np.round(
                        revenues * rng.uniform(0.001, 0.01) * rng.uniform(0.8, 1.2, n),
                        2,
                    ),
                    "扣除非经常性损益后的净利润": np.round(
                        net_profit_attributable * rng.uniform(0.90, 0.99), 2
                    ),
                    "投资收益": np.round(invest_income_associates, 2),
                    "营业净收益": np.round(net_operate_income, 2),
                    "经营活动净收益": np.round(
                        net_operate_income * rng.uniform(0.9, 1.1), 2
                    ),
                    "营业税金及附加": np.round(operating_tax, 2),
                    "公允价值变动收益": np.round(fair_value_change_income, 2),
                    "营业外收支净额": np.round(non_operating_net_profit, 2),
                    "营业外收入": non_operating_income_val,
                    "营业外支出": non_operating_expense_val,
                    "利息净支出": net_interest_expense,
                },
                index=pd.DatetimeIndex(dates),
            )

            col_map = {
                "营业收入": "operating_revenue",
                "营业成本": "operating_cost",
                "营业利润": "operating_profit",
                "利润总额": "total_profit",
                "净利润": "net_profit",
                "净利润(归属母公司股东的净利润)": "net_profit_parent",
                "归属于母公司股东的净利润": "net_profit_parent",
                "每股收益": "eps",
                "营业总收入": "total_revenue",
                "营业总成本": "total_operating_cost",
                "销售费用": "sale_expense",
                "管理费用": "admin_expense",
                "财务费用": "financial_expense",
                "利息支出": "interest_expense",
                "利息收入": "interest_income",
                "所得税费用": "income_tax_expense",
                "资产减值损失": "asset_impairment_loss",
                "扣除非经常性损益后的净利润": "adjusted_net_profit",
                "投资收益": "invest_income_associates",
                "营业净收益": "net_operate_income",
                "经营活动净收益": "operate_net_income",
                "营业税金及附加": "operating_tax",
                "公允价值变动收益": "fair_value_change_income",
                "营业外收支净额": "non_operating_net_profit",
                "营业外收入": "non_operating_income",
                "营业外支出": "non_operating_expense",
                "利息净支出": "net_interest_expense",
            }
            standard_cols = [
                "net_profit",
                "operating_revenue",
                "operating_cost",
                "operating_profit",
                "total_profit",
                "net_profit_parent",
                "sale_expense",
                "admin_expense",
                "financial_expense",
                "interest_expense",
                "interest_income",
                "income_tax_expense",
                "eps",
                "adjusted_net_profit",
                "invest_income_associates",
                "net_operate_income",
                "operate_net_income",
                "total_operating_cost",
                "operating_tax",
                "fair_value_change_income",
                "non_operating_net_profit",
                "total_revenue",
                "asset_impairment_loss",
                "non_operating_income",
                "non_operating_expense",
                "net_interest_expense",
            ]
            renamed = df.rename(columns=col_map)
            renamed = renamed.loc[:, ~renamed.columns.duplicated()]
            return renamed[[c for c in standard_cols if c in renamed.columns]]

        if table == "balance":
            # 资产负债表
            # 总资产 = 营收 * 资产周转率倒数
            asset_turnover = rng.uniform(0.3, 1.5)
            total_assets = revenues / asset_turnover * rng.uniform(0.95, 1.05, n)

            # 流动资产占比
            current_asset_ratio = rng.uniform(0.35, 0.70)
            current_assets = total_assets * current_asset_ratio
            non_current_assets = total_assets - current_assets

            # 负债（资产负债率）
            debt_ratio = rng.uniform(0.25, 0.70)
            total_liabilities = total_assets * debt_ratio

            # 流动负债
            current_debt_ratio = rng.uniform(0.50, 0.85)
            current_liabilities = total_liabilities * current_debt_ratio

            # 股东权益
            total_equity = total_assets - total_liabilities

            accounts_receivable = revenues * rng.uniform(0.05, 0.30)
            accounts_payable = revenues * rng.uniform(0.04, 0.25)
            inventory = revenues * rng.uniform(0.05, 0.35)

            cash_equivalents = total_assets * rng.uniform(0.03, 0.15)
            notes_payable = accounts_payable * rng.uniform(0.05, 0.15)
            advance_receipts = revenues * rng.uniform(0.01, 0.05)

            # 无形资产（通常为非流动资产的5%-20%）
            intangible_assets = non_current_assets * rng.uniform(0.05, 0.20)

            # 商誉（通常为总资产的0%-5%）
            goodwill = total_assets * rng.uniform(0.0, 0.05)

            # 在建工程
            construction_in_progress = non_current_assets * rng.uniform(0.05, 0.15)

            # 工程物资
            engineering_materials = non_current_assets * rng.uniform(0.01, 0.05)

            # 资本公积金（股东投入的超出面值的部分，通常为股本的10%-30%）
            capital_reserve = total_equity * rng.uniform(0.10, 0.30)

            # 盈余公积金（利润提取，通常为净利润的10%累积）
            surplus_reserve = total_equity * rng.uniform(0.05, 0.15)

            # 未分配利润（历年结余，通常为股东权益的20%-50%）
            undistributed_profit = total_equity * rng.uniform(0.20, 0.50)

            # 总股本
            total_shares_val = np.round(
                chars["market_cap"]
                / (base_price if (base_price := chars["base_price"]) > 0 else 10),
                0,
            ).astype(int)

            df = pd.DataFrame(
                {
                    "资产总计": np.round(total_assets, 2),
                    "流动资产合计": np.round(current_assets, 2),
                    "非流动资产合计": np.round(non_current_assets, 2),
                    "负债合计": np.round(total_liabilities, 2),
                    "总负债": np.round(total_liabilities, 2),
                    "流动负债合计": np.round(current_liabilities, 2),
                    "非流动负债合计": np.round(
                        total_liabilities - current_liabilities, 2
                    ),
                    "股东权益合计": np.round(total_equity, 2),
                    "应收账款": np.round(accounts_receivable, 2),
                    "应付账款": np.round(accounts_payable, 2),
                    "存货": np.round(inventory * rng.uniform(0.95, 1.05, n), 2),
                    "应收票据": np.round(
                        accounts_receivable * rng.uniform(0.1, 0.4), 2
                    ),
                    "预付账款": np.round(revenues * rng.uniform(0.01, 0.05), 2),
                    "长期借款": np.round(total_liabilities * rng.uniform(0.1, 0.3), 2),
                    "应付债券": np.round(total_liabilities * rng.uniform(0.0, 0.1), 2),
                    "货币资金": np.round(total_assets * rng.uniform(0.05, 0.20), 2),
                    "固定资产": np.round(non_current_assets * rng.uniform(0.3, 0.7), 2),
                    "总股本": total_shares_val,
                    "现金及现金等价物": np.round(cash_equivalents, 2),
                    "应付票据": np.round(notes_payable, 2),
                    "合同负债": np.round(advance_receipts, 2),
                    "无形资产": np.round(intangible_assets, 2),
                    "商誉": np.round(goodwill, 2),
                    "在建工程": np.round(construction_in_progress, 2),
                    "工程物资": np.round(engineering_materials, 2),
                    "资本公积金": np.round(capital_reserve, 2),
                    "盈余公积金": np.round(surplus_reserve, 2),
                    "未分配利润": np.round(undistributed_profit, 2),
                    "应付职工薪酬": np.round(
                        total_liabilities * rng.uniform(0.02, 0.08), 2
                    ),
                    "应交税费": np.round(
                        total_liabilities * rng.uniform(0.01, 0.05), 2
                    ),
                    "应付利息": np.round(
                        total_liabilities * rng.uniform(0.005, 0.02), 2
                    ),
                    "其他应付款": np.round(
                        total_liabilities * rng.uniform(0.02, 0.08), 2
                    ),
                    "其他流动负债": np.round(
                        total_liabilities * rng.uniform(0.01, 0.05), 2
                    ),
                },
                index=pd.DatetimeIndex(dates),
            )

            col_map = {
                "资产总计": "total_assets",
                "流动资产合计": "current_assets",
                "非流动资产合计": "non_current_assets",
                "负债合计": "total_liabilities",
                "总负债": "total_liability",
                "流动负债合计": "current_liabilities",
                "非流动负债合计": "non_current_liabilities",
                "股东权益合计": "total_equity",
                "应收账款": "accounts_receivable",
                "应付账款": "accounts_payable",
                "存货": "inventory",
                "应收票据": "notes_receivable",
                "预付账款": "prepayments",
                "长期借款": "long_term_debt",
                "应付债券": "bonds_payable",
                "货币资金": "monetary_fund",
                "固定资产": "fixed_assets",
                "总股本": "total_shares",
                "现金及现金等价物": "cash_equivalents",
                "应付票据": "notes_payable",
                "合同负债": "contract_liability",
                "无形资产": "intangible_assets",
                "商誉": "goodwill",
                "在建工程": "construction_in_progress",
                "工程物资": "engineering_materials",
                "资本公积金": "capital_reserve",
                "盈余公积金": "surplus_reserve",
                "未分配利润": "undistributed_profit",
                "应付职工薪酬": "employee_payable",
                "应交税费": "tax_payable",
                "应付利息": "interest_payable",
                "其他应付款": "other_payable",
                "其他流动负债": "other_current_liability",
            }
            standard_cols = [
                "total_assets",
                "total_liabilities",
                "total_liability",
                "total_equity",
                "current_assets",
                "non_current_assets",
                "current_liabilities",
                "inventory",
                "accounts_receivable",
                "accounts_payable",
                "notes_receivable",
                "notes_payable",
                "advance_receipts",
                "cash_equivalents",
                "fixed_assets",
                "total_shares",
                "long_term_debt",
                "bonds_payable",
                "intangible_assets",
                "goodwill",
                "non_current_liabilities",
                "prepayments",
                "monetary_fund",
                "construction_in_progress",
                "engineering_materials",
                "contract_liability",
                "capital_reserve",
                "surplus_reserve",
                "undistributed_profit",
                "employee_payable",
                "tax_payable",
                "interest_payable",
                "other_payable",
                "other_current_liability",
            ]
            renamed = df.rename(columns=col_map)
            return renamed[[c for c in standard_cols if c in renamed.columns]]

        # cashflow
        # 现金流量表
        # 经营现金流 = 净利润 * 经营现金转化率（通常 0.8-1.5）
        cash_conversion = rng.uniform(0.8, 1.5)
        net_profit_base = revenues * rng.uniform(0.05, 0.20)
        operating_cash_flow = net_profit_base * cash_conversion

        # 投资现金流（通常为负，表示资本支出）
        capex_ratio = rng.uniform(0.03, 0.15)
        investing_cash_flow = -revenues * capex_ratio * rng.uniform(0.8, 1.2, n)

        # 筹资现金流
        financing_cash_flow = rng.uniform(-1e8, 1e8, n)

        # 现金净增加额
        net_cash_flow = operating_cash_flow + investing_cash_flow + financing_cash_flow

        # 销售商品提供劳务收到的现金（通常为营业收入的80%-120%）
        goods_sale_cash = (
            revenues * rng.uniform(0.80, 1.20) * rng.uniform(0.95, 1.05, n)
        )

        # 支付给职工以及为职工支付的现金
        employee_cash = revenues * rng.uniform(0.03, 0.08) * rng.uniform(0.95, 1.05, n)

        # 营业利润（基于营收和成本比例）
        cost_ratio = rng.uniform(0.55, 0.85)
        expense_ratio = rng.uniform(0.05, 0.15)
        operating_profit_cf = revenues * (1 - cost_ratio - expense_ratio)

        # 支付的各项税费（基于营业利润估算）
        tax_cash = (
            operating_profit_cf * rng.uniform(0.10, 0.20) * rng.uniform(0.95, 1.05, n)
        )

        df = pd.DataFrame(
            {
                "经营活动产生的现金流量净额": np.round(operating_cash_flow, 2),
                "投资活动产生的现金流量净额": np.round(investing_cash_flow, 2),
                "筹资活动产生的现金流量净额": np.round(financing_cash_flow, 2),
                "现金及现金等价物净增加额": np.round(net_cash_flow, 2),
                "销售商品、提供劳务收到的现金": np.round(goods_sale_cash, 2),
                "支付给职工以及为职工支付的现金": np.round(employee_cash, 2),
                "支付的各项税费": np.round(tax_cash, 2),
            },
            index=pd.DatetimeIndex(dates),
        )

        # 保持中文列名不变，让 _normalize_cashflow 等函数进行标准化映射
        # 同时添加英文别名以便其他代码使用
        df["goods_service_cash"] = df["销售商品、提供劳务收到的现金"]
        df["net_operate_cash_flow"] = df["经营活动产生的现金流量净额"]

        return df

    def get_finance_indicators(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取单只股票的财务指标数据（Mock）

        财务指标特征:
        - ROE/ROA 有持续性（好公司持续好）
        - 毛利率、净利率相对稳定
        - 各行业有不同的指标中枢
        """
        if start_date and end_date:
            dates = pd.date_range(start=start_date, end=end_date, freq="BQE-DEC")
        elif start_date:
            dates = pd.date_range(start=start_date, periods=55, freq="BQE-DEC")
        elif end_date:
            dates = pd.date_range(end=end_date, periods=55, freq="BQE-DEC")
        else:
            dates = pd.date_range(
                end=datetime.now().strftime("%Y-%m-%d"), periods=55, freq="BQE-DEC"
            )

        n = len(dates)
        if n == 0:
            return pd.DataFrame()
        code = self._normalize_symbol(symbol)
        rng = self._get_symbol_rng(code, "indicators")

        # 获取行业确定指标中枢
        info = self.get_stock_info(symbol)
        industry = info.get("industry", "")

        # ROE: 好公司 15%-25%，一般公司 5%-15% (存储为小数 0.05-0.25)
        target_roe = rng.uniform(0.05, 0.25)
        roe = np.zeros(n)
        roe[0] = target_roe * rng.uniform(0.8, 1.2)
        for i in range(1, n):
            roe[i] = (
                roe[i - 1] + 0.02 * (target_roe - roe[i - 1]) + rng.normal(0, 0.015)
            )
        roe = np.clip(roe, -0.10, 0.40)

        # ROA: 通常为 ROE 的 30%-60%
        roa = roe * rng.uniform(0.3, 0.6) * rng.uniform(0.95, 1.05, n)
        roa = np.clip(roa, -0.05, 0.20)

        # 毛利率：不同行业差异大 (存储为小数)
        target_gross = rng.uniform(0.15, 0.70)
        gross_profit_margin = target_gross + rng.normal(0, 0.02, n)
        gross_profit_margin = np.clip(gross_profit_margin, 0.05, 0.90)

        # 净利率：通常为毛利率的 20%-60% (存储为小数)
        net_profit_margin = (
            gross_profit_margin * rng.uniform(0.2, 0.6) * rng.uniform(0.95, 1.05, n)
        )
        net_profit_margin = np.clip(net_profit_margin, -0.10, 0.50)

        # 资产负债率 (存储为小数)
        target_debt = rng.uniform(0.30, 0.70)
        debt_to_asset = target_debt + rng.normal(0, 0.03, n)
        debt_to_asset = np.clip(debt_to_asset, 0.10, 0.90)

        # 流动比率 (保持原值，单位倍数)
        current_ratio = rng.uniform(0.8, 3.0) + rng.normal(0, 0.15, n)
        current_ratio = np.clip(current_ratio, 0.3, 5.0)

        # 速动比率：通常比流动比率低 0.3-0.8
        quick_ratio = current_ratio - rng.uniform(0.3, 0.8)
        quick_ratio = np.clip(quick_ratio, 0.2, 4.0)

        # 总资产周转率 (次)
        asset_turnover = rng.uniform(0.3, 2.0) + rng.normal(0, 0.1, n)
        asset_turnover = np.clip(asset_turnover, 0.1, 4.0)

        # 存货周转率 (次)
        inventory_turnover = rng.uniform(3, 15) + rng.normal(0, 1, n)
        inventory_turnover = np.clip(inventory_turnover, 1, 30)

        # 应收账款周转率 (次)
        receivables_turnover = rng.uniform(4, 20) + rng.normal(0, 1.5, n)
        receivables_turnover = np.clip(receivables_turnover, 2, 40)

        return pd.DataFrame(
            {
                "roe": np.round(roe, 2),
                "roa": np.round(roa, 2),
                "gross_profit_margin": np.round(gross_profit_margin, 2),
                "net_profit_margin": np.round(net_profit_margin, 2),
                "debt_to_asset": np.round(debt_to_asset, 2),
                "current_ratio": np.round(current_ratio, 2),
                "quick_ratio": np.round(quick_ratio, 2),
                "asset_turnover": np.round(asset_turnover, 2),
                "inventory_turnover": np.round(inventory_turnover, 2),
                "receivables_turnover": np.round(receivables_turnover, 2),
            },
            index=pd.DatetimeIndex(dates),
        )

    def get_dividend(
        self,
        symbol: str,
    ) -> pd.DataFrame:
        """获取单只股票的分红送转数据（Mock）

        分红特征:
        - 银行、煤炭等高股息行业分红多
        - 成长型公司分红少或不分红
        - 分红金额有逐年增长趋势
        """
        code = self._normalize_symbol(symbol)
        rng = self._get_symbol_rng(code, "dividend")

        # 生成除权除息日（一般在每年 5-7 月）
        dates = []
        ex_date_options = [
            (5, 15),
            (5, 20),
            (5, 25),
            (5, 30),
            (6, 5),
            (6, 10),
            (6, 15),
            (6, 20),
            (6, 25),
            (6, 30),
            (7, 5),
            (7, 10),
            (7, 15),
        ]
        for year in range(2016, 2026):
            # 不是每年都分红（约 80% 概率）
            if rng.random() < 0.80:
                idx = rng.randint(0, len(ex_date_options))
                m, d = ex_date_options[idx]
                dates.append(pd.Timestamp(year, m, d))

        if not dates:
            return pd.DataFrame()

        dates = sorted(dates)
        n = len(dates)

        # 获取行业信息确定分红水平
        info = self.get_stock_info(symbol)
        industry = info.get("industry", "")
        high_dividend_industries = [
            "银行",
            "煤炭",
            "钢铁",
            "房地产",
            "交通运输",
            "公用事业",
        ]
        is_high_dividend = industry in high_dividend_industries

        # 现金分红（每股）
        if is_high_dividend:
            base_cash = rng.uniform(0.3, 1.5)
        else:
            base_cash = rng.uniform(0.05, 0.8)

        # 分红有增长趋势
        growth = rng.uniform(0, 0.10)
        cash_dividend = (
            base_cash * (1 + growth) ** np.arange(n) * rng.uniform(0.9, 1.1, n)
        )
        cash_dividend = np.round(np.clip(cash_dividend, 0, 5.0), 2)

        # 送股（较少见，多数为 0）
        stock_div_choices = np.array([0.0, 0.0, 0.0, 0.0, 0.0, 0.1, 0.2, 0.3, 0.5])
        stock_dividend = stock_div_choices[rng.randint(0, len(stock_div_choices), n)]

        # 转增（也较少见）
        split_choices = np.array(
            [0.0, 0.0, 0.0, 0.0, 0.0, 0.2, 0.3, 0.4, 0.5, 0.8, 1.0]
        )
        stock_split = split_choices[rng.randint(0, len(split_choices), n)]

        return pd.DataFrame(
            {
                "cash_dividend": cash_dividend,
                "stock_dividend": stock_dividend,
                "stock_split": stock_split,
            },
            index=pd.DatetimeIndex(dates),
        )

    # ==================== 4. 指数与行业数据 ====================

    def get_index_daily(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
        count: int | None = None,
    ) -> pd.DataFrame:
        """获取指数的日线行情数据（Mock）

        指数特征:
        - 不同指数有不同的点位区间
        - 波动率低于个股
        - 成交量更大
        """
        dates = self._get_trading_dates(start_date, end_date)
        n = len(dates)
        if n == 0:
            return pd.DataFrame()

        code = self._normalize_symbol(symbol)
        rng = self._get_symbol_rng(code, "index_daily")

        # 不同指数有不同的点位区间
        index_level_map = {
            "000300": (3500, 5500),  # 沪深300
            "000016": (2200, 3200),  # 上证50
            "000905": (5000, 7500),  # 中证500
            "000852": (5500, 8000),  # 中证1000
            "399006": (1800, 3200),  # 创业板指
            "000001": (2800, 3800),  # 上证指数
            "399001": (9000, 13000),  # 深证成指
        }
        low, high = index_level_map.get(code, (3000, 5000))
        base = rng.uniform(low, high)

        # 指数波动率低于个股
        volatility = rng.uniform(0.010, 0.018)
        daily_drift = rng.uniform(-0.0001, 0.0005)

        returns = daily_drift + rng.normal(0, volatility / np.sqrt(252), n)
        closes = base * np.exp(np.cumsum(returns))
        closes = np.clip(closes, low * 0.7, high * 1.3)

        opens = closes * (1 + rng.normal(0, 0.002, n))
        highs = np.maximum(opens, closes) * (1 + rng.uniform(0, 0.008, n))
        lows = np.minimum(opens, closes) * (1 - rng.uniform(0, 0.008, n))

        # 成交量：指数对应的成交量更大（亿元级别）
        volume = rng.uniform(5e9, 5e10, n).astype(int)
        amount = volume * closes

        df = pd.DataFrame(
            {
                "open": np.round(opens, 2),
                "high": np.round(highs, 2),
                "low": np.round(lows, 2),
                "close": np.round(closes, 2),
                "volume": volume,
                "amount": np.round(amount, 2),
            },
            index=dates,
        )

        df.index.name = "date"

        if count is not None:
            df = df.tail(count)

        return df

    def get_index_components(
        self,
        index_symbol: str,
        date: str,
    ) -> list[str]:
        """获取指数在指定日期的成分股列表（Mock）

        根据 index_symbol 生成 30-300 只股票
        000/600/601/603/605 开头为 XSHG，002/300 开头为 XSHE
        """
        code = self._normalize_symbol(index_symbol)
        seed = self._hash_to_int(f"{code}_{date}_components")
        rng = np.random.RandomState(seed)

        # 不同指数的成分股数量不同
        component_count_map = {
            "000300": 300,  # 沪深300
            "000016": 50,  # 上证50
            "000905": 500,  # 中证500
            "000852": 1000,  # 中证1000
            "399006": 100,  # 创业板指
            "000001": 1800,  # 上证指数（全部上交所）
        }
        n = min(
            component_count_map.get(code, rng.randint(30, 301)), 500
        )  # 限制最多500只

        xshg_prefixes = ["000", "600", "601", "603", "605"]
        xshe_prefixes = ["002", "300"]

        codes = []
        for _ in range(n):
            if code == "000001":
                # 上证指数只包含上交所股票
                prefix = xshg_prefixes[rng.randint(0, len(xshg_prefixes))]
                exchange = "XSHG"
            elif code == "399006":
                # 创业板指只包含创业板
                prefix = "300"
                exchange = "XSHE"
            elif rng.random() < 0.6:
                prefix = xshg_prefixes[rng.randint(0, len(xshg_prefixes))]
                exchange = "XSHG"
            else:
                prefix = xshe_prefixes[rng.randint(0, len(xshe_prefixes))]
                exchange = "XSHE"
            code_num = rng.randint(0, 1000)
            codes.append(f"{prefix}{code_num:03d}.{exchange}")

        return list(set(codes))

    def get_industry_daily(
        self,
        industry_name: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取行业指数的日线行情数据（Mock）

        行业指数特征:
        - 点位 800-3000
        - 波动率低于个股
        - 包含 change_pct 列
        """
        dates = self._get_trading_dates(start_date, end_date)
        n = len(dates)
        if n == 0:
            return pd.DataFrame()

        seed = self._hash_to_int(f"{industry_name}_industry_daily")
        rng = np.random.RandomState(seed)
        base = rng.uniform(1200, 2200)

        # 行业波动率
        volatility = rng.uniform(0.012, 0.022)
        daily_drift = rng.uniform(-0.0001, 0.0005)

        returns = daily_drift + rng.normal(0, volatility / np.sqrt(252), n)
        closes = base * np.exp(np.cumsum(returns))
        closes = np.clip(closes, 800, 3000)

        opens = closes * (1 + rng.normal(0, 0.002, n))
        highs = np.maximum(opens, closes) * (1 + rng.uniform(0, 0.008, n))
        lows = np.minimum(opens, closes) * (1 - rng.uniform(0, 0.008, n))

        volume = rng.uniform(1e7, 1e9, n).astype(int)
        amount = volume * closes

        # 计算涨跌幅（百分比）
        change_pct = np.full(n, np.nan)
        for i in range(1, n):
            change_pct[i] = (closes[i] - closes[i - 1]) / closes[i - 1] * 100

        df = pd.DataFrame(
            {
                "open": np.round(opens, 2),
                "high": np.round(highs, 2),
                "low": np.round(lows, 2),
                "close": np.round(closes, 2),
                "volume": volume,
                "amount": np.round(amount, 2),
                "change_pct": np.round(change_pct, 2),
            },
            index=dates,
        )

        df.index.name = "date"

        return df

    def get_industry_list(
        self,
        level: IndustryLevel = "sw_l1",
    ) -> list[str]:
        """获取行业分类列表（Mock）"""
        if level == "sw_l1":
            return list(SW_L1_INDUSTRIES)
        if level == "sw_l2":
            return list(SW_L2_INDUSTRIES)
        return list(SW_L3_INDUSTRIES)

    def get_industry_classification(
        self,
        symbols: list[str],
        level: IndustryLevel = "sw_l1",
    ) -> pd.DataFrame:
        """获取股票的行业分类信息（Mock）

        同一股票在不同调用中返回相同行业
        行业代码格式如 "801010"（申万行业代码）
        """
        industries = self.get_industry_list(level)
        industry_codes = [f"801{(i + 1):03d}" for i in range(len(industries))]

        data = []
        for symbol in symbols:
            code = self._normalize_symbol(symbol)
            # 使用 symbol + level 作为种子，保证同一股票返回相同行业
            seed = self._hash_to_int(f"{code}_{level}")
            idx = seed % len(industries)
            data.append(
                {
                    "symbol": symbol,
                    "industry": industries[idx],
                    "industry_code": industry_codes[idx],
                }
            )

        return pd.DataFrame(data)

    # ==================== 5. 宏观与情绪数据 ====================

    def get_bond_yield(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取国债收益率曲线数据（Mock）

        国债收益率特征:
        - 收益率曲线通常向上倾斜
        - 变化缓慢，有趋势性
        - 1Y: 1.5-3.0%, 5Y: 2.0-3.5%, 10Y: 2.5-4.0%, 30Y: 3.0-4.5%
        """
        dates = self._get_trading_dates(start_date, end_date)
        n = len(dates)
        if n == 0:
            return pd.DataFrame()

        rng = self._get_symbol_rng("bond_yield", "global")

        # 初始水平（接近当前真实水平）
        base_1y = rng.uniform(1.6, 2.0)
        base_5y = base_1y + rng.uniform(0.4, 0.8)
        base_10y = base_5y + rng.uniform(0.2, 0.5)
        base_30y = base_10y + rng.uniform(0.2, 0.4)

        def random_walk(
            base: float, n: int, volatility: float, mean: float, speed: float
        ) -> np.ndarray:
            """均值回归随机游走"""
            values = np.zeros(n)
            values[0] = base
            for i in range(1, n):
                values[i] = (
                    values[i - 1]
                    + speed * (mean - values[i - 1])
                    + rng.normal(0, volatility)
                )
            return values

        yield_1y = random_walk(base_1y, n, 0.003, 2.0, 0.01)
        yield_5y = random_walk(base_5y, n, 0.004, 2.5, 0.01)
        yield_10y = random_walk(base_10y, n, 0.005, 2.8, 0.01)
        yield_30y = random_walk(base_30y, n, 0.006, 3.0, 0.01)

        # 确保收益率曲线向上倾斜
        for i in range(n):
            if yield_5y[i] <= yield_1y[i]:
                yield_5y[i] = yield_1y[i] + 0.1
            if yield_10y[i] <= yield_5y[i]:
                yield_10y[i] = yield_5y[i] + 0.1
            if yield_30y[i] <= yield_10y[i]:
                yield_30y[i] = yield_10y[i] + 0.1

        yield_1y = np.clip(yield_1y, 1.0, 3.5)
        yield_5y = np.clip(yield_5y, 1.5, 4.0)
        yield_10y = np.clip(yield_10y, 2.0, 4.5)
        yield_30y = np.clip(yield_30y, 2.5, 5.0)

        return pd.DataFrame(
            {
                "yield_1y": np.round(yield_1y, 4),
                "yield_5y": np.round(yield_5y, 4),
                "yield_10y": np.round(yield_10y, 4),
                "yield_30y": np.round(yield_30y, 4),
            },
            index=pd.DatetimeIndex(dates),
        )

    def get_market_spot(
        self,
        date: str,
    ) -> pd.DataFrame:
        """获取指定日期的全市场行情快照（Mock）

        模拟真实的市场快照:
        - 包含 5000+ 只股票（这里简化为 200 只）
        - 涨跌幅分布符合真实特征（涨停/跌停约 2-5%）
        - 市值分布符合真实特征（幂律分布）
        """
        rng = self._get_symbol_rng(f"market_spot_{date}", "global")
        n = 200  # 简化版，实际应为 5000+

        # 生成股票代码
        symbols = []
        for _ in range(n):
            if rng.random() < 0.55:
                prefix = rng.choice(["600", "601", "603", "605", "000"])
                exchange = "XSHG"
            else:
                prefix = rng.choice(["000", "002", "300"])
                exchange = "XSHE"
            code_num = rng.randint(0, 1000)
            symbols.append(f"{prefix}{code_num:03d}.{exchange}")

        # 股票名称
        names = []
        for s in symbols:
            code = self._normalize_symbol(s)
            if code in STOCK_NAME_MAP:
                names.append(STOCK_NAME_MAP[code])
            else:
                names.append(f"模拟股票{code}")

        # 收盘价：幂律分布，多数股票价格较低
        close = rng.lognormal(2.5, 0.8, n)
        close = np.clip(close, 1.5, 500)

        # 涨跌幅：接近正态分布，但有肥尾
        change_pct = rng.normal(0, 2.0, n)
        # 加入一些极端涨跌停
        limit_mask = rng.random(n) < 0.05
        change_pct[limit_mask] = rng.choice(
            [-10.0, -9.9, 9.9, 10.0], size=limit_mask.sum()
        )
        # 创业板/科创板 20% 涨跌停
        gem_star_mask = rng.random(n) < 0.02
        change_pct[gem_star_mask] = rng.choice(
            [-20.0, -19.9, 19.9, 20.0], size=gem_star_mask.sum()
        )
        change_pct = np.clip(change_pct, -20.0, 20.0)

        # 成交量：幂律分布
        volume = rng.lognormal(14, 2.0, n).astype(int)
        volume = np.clip(volume, 100, int(5e8))
        amount = volume * close

        # 市值：幂律分布（少数大公司，多数小公司）
        market_cap = rng.lognormal(22, 2.0, n)
        market_cap = np.clip(market_cap, 1e9, 3e12)

        # PE: 多数在 10-50 之间，有负值（亏损）
        pe_ratio = rng.lognormal(3.0, 0.8, n)
        neg_mask = rng.random(n) < 0.08
        neg_count = neg_mask.sum()
        if neg_count > 0:
            pe_ratio[neg_mask] = -rng.uniform(1, 50, size=neg_count)
        pe_ratio = np.clip(pe_ratio, -100, 500)

        # PB: 多数在 1-5 之间
        pb_ratio = rng.lognormal(0.5, 0.6, n)
        pb_ratio = np.clip(pb_ratio, 0.2, 20)

        # 换手率：多数在 1%-5% 之间
        turnover_rate = rng.lognormal(-2.5, 1.0, n)
        turnover_rate = np.clip(turnover_rate, 0.0001, 0.30)

        return pd.DataFrame(
            {
                "name": names,
                "close": np.round(close, 2),
                "change_pct": np.round(change_pct, 2),
                "volume": volume,
                "amount": np.round(amount, 2),
                "market_cap": np.round(market_cap, 2),
                "pe_ratio": np.round(pe_ratio, 2),
                "pb_ratio": np.round(pb_ratio, 2),
                "turnover_rate": np.round(turnover_rate, 4),
            },
            index=symbols,
        )

    def get_money_flow(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取单只股票的资金流向数据（Mock）

        资金流向特征:
        - 净流入与股价涨跌相关
        - 超大单/大单通常与机构行为相关
        - 小单通常与散户行为相关
        """
        dates = self._get_trading_dates(start_date, end_date)
        n = len(dates)
        if n == 0:
            return pd.DataFrame()

        code = self._normalize_symbol(symbol)
        rng = self._get_symbol_rng(code, "money_flow")
        chars = self._get_stock_characteristics(symbol)

        # 净流入总额：与市值相关，有正有负
        base_flow = chars["market_cap"] * 0.001  # 约为市值的 0.1%
        net_inflow = rng.normal(0, base_flow, n)

        # 资金分配（超大单、大单、中单、小单）
        # 通常机构资金（超大+大）与散户资金（小）方向相反
        for i in range(n):
            total = net_inflow[i]
            # 超大单占比 10-30%
            super_ratio = rng.uniform(0.10, 0.30)
            # 大单占比 20-40%
            large_ratio = rng.uniform(0.20, 0.40)
            # 中单占比 15-30%
            medium_ratio = rng.uniform(0.15, 0.30)
            # 小单占比剩余
            small_ratio = 1 - super_ratio - large_ratio - medium_ratio

            net_inflow_super = total * super_ratio
            net_inflow_large = total * large_ratio
            net_inflow_medium = total * medium_ratio
            net_inflow_small = total * small_ratio

            if i == 0:
                all_super = [net_inflow_super]
                all_large = [net_inflow_large]
                all_medium = [net_inflow_medium]
                all_small = [net_inflow_small]
            else:
                all_super.append(net_inflow_super)
                all_large.append(net_inflow_large)
                all_medium.append(net_inflow_medium)
                all_small.append(net_inflow_small)

        return pd.DataFrame(
            {
                "net_inflow": np.round(net_inflow, 2),
                "net_inflow_small": np.round(all_small, 2),
                "net_inflow_medium": np.round(all_medium, 2),
                "net_inflow_large": np.round(all_large, 2),
                "net_inflow_super": np.round(all_super, 2),
            },
            index=pd.DatetimeIndex(dates),
        )

    def get_north_money(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取北向资金的每日净流入数据（Mock）

        北向资金特征:
        - 日均净流入在 -100亿 到 +100亿 之间
        - 买入/卖出金额通常在 300-600 亿
        - 有趋势性（持续流入或流出）
        """
        dates = self._get_trading_dates(start_date, end_date)
        n = len(dates)
        if n == 0:
            return pd.DataFrame()

        rng = self._get_symbol_rng("north_money", "global")

        # 净流入：均值回归，有趋势性
        net_inflow = np.zeros(n)
        net_inflow[0] = rng.normal(0, 5e9)
        for i in range(1, n):
            # 均值回归到 0
            net_inflow[i] = 0.95 * net_inflow[i - 1] + rng.normal(0, 3e9)
        net_inflow = np.clip(net_inflow, -2e10, 2e10)

        # 买入金额：300-600 亿
        buy_amount = rng.uniform(3e10, 6e10, n)

        # 卖出金额 = 买入金额 - 净流入
        sell_amount = buy_amount - net_inflow
        sell_amount = np.clip(sell_amount, 2e10, 7e10)

        # 重新计算净流入（确保勾稽关系）
        net_inflow = buy_amount - sell_amount

        return pd.DataFrame(
            {
                "net_inflow": np.round(net_inflow, 2),
                "buy_amount": np.round(buy_amount, 2),
                "sell_amount": np.round(sell_amount, 2),
            },
            index=pd.DatetimeIndex(dates),
        )

    def get_north_money_holdings(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取北向资金对单只股票的持仓数据（Mock）

        北向持仓特征:
        - 持仓量有趋势性（持续增加或减少）
        - 持股比例通常在 0.5%-10% 之间
        - 持股市值与持仓量和股价相关
        """
        dates = self._get_trading_dates(start_date, end_date)
        n = len(dates)
        if n == 0:
            return pd.DataFrame()

        code = self._normalize_symbol(symbol)
        rng = self._get_symbol_rng(code, "north_holdings")
        chars = self._get_stock_characteristics(symbol)

        # 北向持股比例：0.5%-10%
        target_ratio = rng.uniform(0.005, 0.10)
        hold_ratio = np.zeros(n)
        hold_ratio[0] = target_ratio * rng.uniform(0.8, 1.2)
        for i in range(1, n):
            hold_ratio[i] = (
                hold_ratio[i - 1]
                + 0.05 * (target_ratio - hold_ratio[i - 1])
                + rng.normal(0, 0.002)
            )
        hold_ratio = np.clip(hold_ratio, 0.001, 0.15)

        # 持股数量 = 总股本 * 持股比例
        total_shares = (
            chars["market_cap"] / chars["base_price"]
            if chars["base_price"] > 0
            else 1e10
        )
        hold_shares = total_shares * hold_ratio

        # 持股市值 = 持股数量 * 股价
        price_trend = np.exp(np.cumsum(rng.normal(0.0002, 0.015, n)))
        hold_amount = hold_shares * chars["base_price"] * price_trend

        return pd.DataFrame(
            {
                "hold_shares": np.round(hold_shares, 0).astype(int),
                "hold_ratio": np.round(hold_ratio, 4),
                "hold_amount": np.round(hold_amount, 2),
            },
            index=pd.DatetimeIndex(dates),
        )

    # ==================== 6. 辅助数据 ====================

    def get_trading_calendar(
        self,
        start_date: str | None = None,
        end_date: str | None = None,
        count: int | None = None,
    ) -> pd.DatetimeIndex:
        """获取交易日历"""
        return self._get_trading_dates(start_date, end_date, count)

    def get_stock_info(
        self,
        symbol: str,
    ) -> dict:
        """获取单只股票的基本信息（Mock）

        返回真实感强的股票信息:
        - 名称从真实映射表中获取
        - 行业与股票代码相关
        - 上市日期合理
        """
        code = self._normalize_symbol(symbol)
        code6 = code[:6].zfill(6)

        # 名称
        if code6 in STOCK_NAME_MAP:
            name = STOCK_NAME_MAP[code6]
        else:
            rng = self._get_symbol_rng(code, "name")
            name = f"模拟股票{code6}"

        # 行业：使用与 get_industry_classification 一致的哈希逻辑
        industry_seed = self._hash_to_int(f"{code6}_sw_l1")
        industry_idx = industry_seed % len(SW_L1_INDUSTRIES)
        industry = SW_L1_INDUSTRIES[industry_idx]

        industry_rng = self._get_symbol_rng(code, "industry")

        # 上市日期：根据代码前缀判断
        if code6.startswith(("688", "689")):
            # 科创板：2019年之后
            list_year = industry_rng.randint(2019, 2025)
        elif code6.startswith("300"):
            # 创业板：2009年之后
            list_year = industry_rng.randint(2009, 2025)
        elif code6.startswith(("600", "000")):
            # 早期上市
            list_year = industry_rng.randint(1990, 2010)
        elif code6.startswith(("601", "002")):
            list_year = industry_rng.randint(2000, 2015)
        elif code6.startswith(("603", "605")):
            list_year = industry_rng.randint(2010, 2024)
        else:
            list_year = industry_rng.randint(1995, 2020)

        list_month = industry_rng.randint(1, 13)
        list_day = industry_rng.randint(1, 29)
        list_date = f"{list_year:04d}-{list_month:02d}-{list_day:02d}"

        # ST 标记（少数股票）
        special_seed = self._hash_to_int(f"{code6}_special")
        special_rng = np.random.RandomState(special_seed)
        special_val = special_rng.random()
        if special_val < 0.02:
            special_name = "*ST"
        elif special_val < 0.05:
            special_name = "ST"
        else:
            special_name = None

        # 退市（极少数）
        delist_seed = self._hash_to_int(f"{code6}_delist")
        delist_rng = np.random.RandomState(delist_seed)
        if delist_rng.random() < 0.01 and list_year < 2020:
            delist_year = list_year + delist_rng.randint(5, 20)
            delist_date = f"{delist_year:04d}-{list_month:02d}-{list_day:02d}"
        else:
            delist_date = None

        return {
            "name": name,
            "industry": industry,
            "list_date": list_date,
            "delist_date": delist_date,
            "special_name": special_name,
        }

    def get_ah_premium(
        self,
        symbol: str | None = None,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取AH股溢价数据（Mock）"""
        df = pd.DataFrame()
        return df

    def get_margin_trading(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取单只股票的融资融券数据（Mock）

        融资融券特征:
        - 融资余额有连续性
        - 与市值和流动性相关
        - 融券量通常远小于融资量
        """
        dates = self._get_trading_dates(start_date, end_date)
        n = len(dates)
        if n == 0:
            return pd.DataFrame()

        code = self._normalize_symbol(symbol)
        rng = self._get_symbol_rng(code, "margin")
        chars = self._get_stock_characteristics(symbol)

        # 融资余额基数（与市值相关，通常为市值的 1%-5%）
        base_margin_balance = chars["market_cap"] * rng.uniform(0.01, 0.05)

        # 融资买入/偿还（每日约为余额的 5%-15%）
        daily_turnover = base_margin_balance * rng.uniform(0.05, 0.15)
        margin_buy = daily_turnover * rng.uniform(0.8, 1.2, n)
        margin_repay = daily_turnover * rng.uniform(0.8, 1.2, n)

        # 融资余额有连续性
        margin_balance = np.zeros(n)
        margin_balance[0] = base_margin_balance
        for i in range(1, n):
            margin_balance[i] = (
                margin_balance[i - 1]
                + margin_buy[i]
                - margin_repay[i]
                + rng.normal(0, base_margin_balance * 0.01)
            )
            margin_balance[i] = np.clip(
                margin_balance[i], base_margin_balance * 0.3, base_margin_balance * 3.0
            )

        # 融券余量：通常远小于融资（约为融资的 1%-10%）
        short_ratio = rng.uniform(0.01, 0.10)
        short_balance = margin_balance * short_ratio * rng.uniform(0.9, 1.1, n)

        # 融券卖出：每日约为余量的 5%-20%
        short_sell = short_balance * rng.uniform(0.05, 0.20, n)

        return pd.DataFrame(
            {
                "margin_balance": np.round(margin_balance, 2),
                "margin_buy": np.round(margin_buy, 2),
                "margin_repay": np.round(margin_repay, 2),
                "short_balance": np.round(short_balance, 2),
                "short_sell": np.round(short_sell, 2),
            },
            index=pd.DatetimeIndex(dates),
        )

    def get_analyst_forecast(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取分析师盈利预测数据（Mock）

        分析师预测特征:
        - 预测机构数通常在 5-30 家
        - EPS 预测有年度递增趋势
        - 预测区间有上下限
        """
        if start_date and end_date:
            dates = pd.date_range(start=start_date, end=end_date, freq="BQE-DEC")
        elif start_date:
            dates = pd.date_range(start=start_date, periods=12, freq="BQE-DEC")
        elif end_date:
            dates = pd.date_range(end=end_date, periods=12, freq="BQE-DEC")
        else:
            dates = pd.date_range(
                end=datetime.now().strftime("%Y-%m-%d"), periods=12, freq="BQE-DEC"
            )

        n = len(dates)
        if n == 0:
            return pd.DataFrame()
        code = self._normalize_symbol(symbol)
        rng = self._get_symbol_rng(code, "analyst_forecast")
        chars = self._get_stock_characteristics(symbol)

        # 预测年度
        current_year = datetime.now().year
        years = np.array([current_year + i for i in range(n)])

        # 预测机构数：5-30 家
        num_analysts = rng.randint(5, 31, n)

        # EPS 预测：基于市值和 PE 反推
        target_pe = 20.0
        base_eps = chars["base_price"] / target_pe
        eps_mean = base_eps * (1 + 0.10 * np.arange(n)) * rng.uniform(0.9, 1.1, n)
        eps_mean = np.clip(eps_mean, -2.0, 10.0)

        # 预测区间
        eps_std = np.abs(eps_mean) * rng.uniform(0.1, 0.3, n)
        eps_min = eps_mean - eps_std
        eps_max = eps_mean + eps_std

        return pd.DataFrame(
            {
                "year": years,
                "num_analysts": num_analysts,
                "eps_mean": np.round(eps_mean, 4),
                "eps_min": np.round(eps_min, 4),
                "eps_max": np.round(eps_max, 4),
            },
            index=pd.DatetimeIndex(dates),
        )

    def get_shareholder_data(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取股东人数及户均持股数据（Mock）

        股东数据特征:
        - 股东人数有趋势性（筹码集中/分散）
        - 户均持股与股东人数成反比
        - 数据通常按季度更新
        """
        if start_date and end_date:
            dates = pd.date_range(start=start_date, end=end_date, freq="BQE-DEC")
        elif start_date:
            dates = pd.date_range(start=start_date, periods=20, freq="BQE-DEC")
        elif end_date:
            dates = pd.date_range(end=end_date, periods=20, freq="BQE-DEC")
        else:
            dates = pd.date_range(
                end=datetime.now().strftime("%Y-%m-%d"), periods=20, freq="BQE-DEC"
            )

        n = len(dates)
        if n == 0:
            return pd.DataFrame()
        code = self._normalize_symbol(symbol)
        rng = self._get_symbol_rng(code, "shareholder")
        chars = self._get_stock_characteristics(symbol)

        # 股东人数：与市值相关，小盘股股东少，大盘股股东多
        base_shareholders = int(chars["market_cap"] / 1e8 * rng.uniform(0.5, 2.0))
        base_shareholders = np.clip(base_shareholders, 10000, 500000)

        # 股东人数有趋势性（筹码集中或分散）
        target_change = rng.uniform(-0.05, 0.05)  # 每季度变化比例
        num_shareholders = np.zeros(n, dtype=int)
        num_shareholders[0] = base_shareholders
        for i in range(1, n):
            change = int(base_shareholders * target_change) + rng.randint(-5000, 5000)
            num_shareholders[i] = max(5000, num_shareholders[i - 1] + change)

        # 股东人数变化比例
        num_shareholders_change = np.zeros(n)
        for i in range(1, n):
            num_shareholders_change[i] = (
                (num_shareholders[i] - num_shareholders[i - 1])
                / num_shareholders[i - 1]
                * 100
            )

        # 户均持股数 = 总股本 / 股东人数
        total_shares = (
            chars["market_cap"] / chars["base_price"]
            if chars["base_price"] > 0
            else 1e10
        )
        avg_hold_shares = total_shares / num_shareholders
        avg_hold_shares = np.clip(avg_hold_shares, 1000, 1000000)

        return pd.DataFrame(
            {
                "num_shareholders": num_shareholders,
                "num_shareholders_change": np.round(num_shareholders_change, 2),
                "avg_hold_shares": np.round(avg_hold_shares, 0).astype(int),
            },
            index=pd.DatetimeIndex(dates),
        )

    def get_macro_indicator(
        self,
        indicator_type: str,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        """获取宏观经济指标数据（Mock）

        宏观指标特征:
        - SHIBOR: 货币市场利率，1.5%-3.5%（日度数据）
        - CPI: 消费者物价指数，同比变化 -1% 到 3%（月度数据）
        - PPI: 生产者物价指数，同比变化 -5% 到 8%（月度数据）
        - PMI: 采购经理指数，45-55（50 为荣枯线）（月度数据）
        """
        if indicator_type == "shibor":
            if start_date and end_date:
                dates = pd.date_range(start=start_date, end=end_date, freq="B")
            elif start_date:
                dates = pd.date_range(start=start_date, periods=500, freq="B")
            elif end_date:
                dates = pd.date_range(end=end_date, periods=500, freq="B")
            else:
                dates = pd.date_range(
                    end=datetime.now().strftime("%Y-%m-%d"), periods=500, freq="B"
                )
            n = len(dates)
            rng = self._get_symbol_rng(f"macro_{indicator_type}", "global")
            base = rng.uniform(1.8, 2.5)
            values = np.zeros(n)
            values[0] = base
            for i in range(1, n):
                values[i] = (
                    values[i - 1] + 0.1 * (2.2 - values[i - 1]) + rng.normal(0, 0.02)
                )
            values = np.clip(values, 1.0, 4.0)
            return pd.DataFrame(
                {"shibor": np.round(values, 4)}, index=pd.DatetimeIndex(dates)
            )

        if start_date and end_date:
            dates = pd.date_range(start=start_date, end=end_date, freq="ME")
        elif start_date:
            dates = pd.date_range(start=start_date, periods=60, freq="ME")
        elif end_date:
            dates = pd.date_range(end=end_date, periods=60, freq="ME")
        else:
            dates = pd.date_range(
                end=datetime.now().strftime("%Y-%m-%d"), periods=60, freq="ME"
            )

        n = len(dates)
        rng = self._get_symbol_rng(f"macro_{indicator_type}", "global")

        if indicator_type == "cpi":
            # CPI 同比
            base = rng.uniform(0.5, 2.0)
            values = np.zeros(n)
            values[0] = base
            for i in range(1, n):
                values[i] = (
                    values[i - 1] + 0.05 * (1.5 - values[i - 1]) + rng.normal(0, 0.15)
                )
            values = np.clip(values, -1.0, 4.0)
            return pd.DataFrame(
                {"cpi_yoy": np.round(values, 2)}, index=pd.DatetimeIndex(dates)
            )

        if indicator_type == "ppi":
            # PPI 同比
            base = rng.uniform(-2.0, 3.0)
            values = np.zeros(n)
            values[0] = base
            for i in range(1, n):
                values[i] = (
                    values[i - 1] + 0.08 * (0.5 - values[i - 1]) + rng.normal(0, 0.3)
                )
            values = np.clip(values, -5.0, 10.0)
            return pd.DataFrame(
                {"ppi_yoy": np.round(values, 2)}, index=pd.DatetimeIndex(dates)
            )

        if indicator_type == "pmi":
            # PMI
            base = rng.uniform(48, 52)
            values = np.zeros(n)
            values[0] = base
            for i in range(1, n):
                values[i] = (
                    values[i - 1] + 0.1 * (50.5 - values[i - 1]) + rng.normal(0, 0.5)
                )
            values = np.clip(values, 45.0, 55.0)
            return pd.DataFrame(
                {"pmi": np.round(values, 2)}, index=pd.DatetimeIndex(dates)
            )

        # 未知指标，返回空
        return pd.DataFrame()

    # ==================== 扩展方法 ====================

    def get_dragon_tiger_list(self, date: str) -> pd.DataFrame:
        return pd.DataFrame()

    def get_dragon_tiger_summary(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        return pd.DataFrame()

    def get_limit_up_pool(self, date: str, pool_type: str = "today") -> pd.DataFrame:
        return pd.DataFrame()

    def get_limit_up_pool_detailed(
        self, date: str, pool_type: str = "today"
    ) -> pd.DataFrame:
        return pd.DataFrame()

    def get_limit_down_pool(self, date: str) -> pd.DataFrame:
        return pd.DataFrame()

    def get_limit_stats(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        return pd.DataFrame()

    def get_limit_list(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        return pd.DataFrame()

    def get_block_deal(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        return pd.DataFrame()

    def get_block_deal_summary(self, date: str) -> pd.DataFrame:
        return pd.DataFrame()

    def get_equity_pledge(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        return pd.DataFrame()

    def get_restricted_release(
        self,
        symbol: str | None = None,
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        return pd.DataFrame()

    def get_goodwill_data(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        return pd.DataFrame()

    def get_repurchase_data(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        return pd.DataFrame()

    def get_performance_forecast(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        return pd.DataFrame()

    def get_performance_express(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        return pd.DataFrame()

    def get_institutional_research(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        """机构调研（Mock）

        生成模拟的机构调研数据。
        """
        dates = self._get_trading_dates(start_date, end_date)
        n = min(len(dates), 20)
        if n == 0:
            return pd.DataFrame()
        dates = dates[-n:]
        code = self._normalize_symbol(symbol)
        rng = self._get_symbol_rng(code, "institutional_research")
        institutions = [
            f"{name}证券"
            for name in [
                "中信",
                "华泰",
                "国泰",
                "招商",
                "广发",
                "海通",
                "申万",
                "兴业",
                "东方",
                "方正",
            ]
        ]
        reasons = ["现场调研", "电话会议", "视频会议", "业绩说明会"]
        data = []
        for d in dates:
            inst = rng.choice(institutions)
            data.append(
                {
                    "调研日期": d,
                    "调研机构": inst,
                    "调研对象": code,
                    "股票代码": code,
                    "调研方式": rng.choice(reasons),
                }
            )
        df = pd.DataFrame(data)
        df = df.set_index("调研日期")
        return df

    def get_concept_list(self) -> pd.DataFrame:
        """概念板块列表（Mock）

        使用申万行业分类作为概念板块的模拟数据。
        """
        rng = self._get_symbol_rng("global", "concept_list")
        n = rng.randint(200, 500)
        codes = [f"bk{r:04d}" for r in range(n)]
        names = [f"概念板块{r}" for r in range(n)]
        return pd.DataFrame(
            {
                "板块名称": names,
                "板块代码": codes,
            }
        )

    def get_concept_constituents(self, concept_code: str) -> pd.DataFrame:
        """概念成分股（Mock）

        根据 concept_code 生成固定的成分股列表。
        """
        code = self._normalize_symbol(concept_code)
        seed = self._hash_to_int(f"{code}_constituents")
        rng = np.random.RandomState(seed)
        n = rng.randint(10, 100)
        prefixes = ["000", "002", "300", "600", "601", "603"]
        stocks = []
        for _ in range(n):
            prefix = prefixes[rng.randint(0, len(prefixes))]
            num = rng.randint(0, 1000)
            symbol = f"{prefix}{num:03d}"
            name = f"股票{symbol}"
            stocks.append({"股票代码": symbol, "股票简称": name})
        return pd.DataFrame(stocks)

    def get_stock_industry(self, symbol: str) -> dict:
        """个股行业信息（Mock）

        返回模拟的行业信息。
        """
        code = self._normalize_symbol(symbol)
        rng = self._get_symbol_rng(code, "stock_industry")
        info = self.get_stock_info(symbol)
        industries = [
            "银行",
            "证券",
            "保险",
            "房地产",
            "医药生物",
            "电子",
            "计算机",
            "机械设备",
            "化工",
            "汽车",
        ]
        return {
            "symbol": code,
            "name": info.get("name"),
            "industry": rng.choice(industries),
            "concept": [],
        }

    def get_name_history(self, symbol: str) -> pd.DataFrame:
        """股票更名历史（Mock）

        生成模拟的股票更名记录。
        """
        code = self._normalize_symbol(symbol)
        rng = self._get_symbol_rng(code, "name_history")
        n = rng.randint(0, 3)
        if n == 0:
            return pd.DataFrame()
        info = self.get_stock_info(symbol)
        current_name = info.get("name", f"股票{code}")
        dates = pd.date_range(end=datetime.now(), periods=n, freq="YE")
        data = []
        for i, d in enumerate(dates):
            old_name = f"原名{i + 1}"
            new_name = current_name if i == n - 1 else f"中间名{i + 1}"
            data.append(
                {
                    "变更日期": d,
                    "变更前": old_name,
                    "变更后": new_name,
                    "股票代码": code,
                }
            )
        df = pd.DataFrame(data).set_index("变更日期")
        return df

    def get_st_stocks(self) -> list[str]:
        """ST股票列表（Mock）

        生成模拟的ST股票代码列表。
        """
        rng = self._get_symbol_rng("global", "st_stocks")
        n = rng.randint(50, 150)
        prefixes = ["000", "002", "300", "600", "601", "603", "688"]
        st_codes = []
        for _ in range(n):
            prefix = prefixes[rng.randint(0, len(prefixes))]
            num = rng.randint(0, 1000)
            st_codes.append(f"{prefix}{num:03d}")
        return st_codes

    def get_etf_list(self) -> pd.DataFrame:
        """ETF列表（Mock）

        生成模拟的ETF列表数据。
        """
        rng = self._get_symbol_rng("global", "etf_list")
        n = rng.randint(200, 400)
        data = []
        for i in range(n):
            symbol = f"15{i:03d}"
            name = f"ETF{i}"
            data.append(
                {
                    "基金代码": symbol,
                    "基金简称": name,
                    "类型": rng.choice(["ETF", "LOF", "分级"]),
                }
            )
        return pd.DataFrame(data)

    def get_etf_hist(
        self,
        symbol: str,
        start_date: str | None = None,
        end_date: str | None = None,
        count: int | None = None,
    ) -> pd.DataFrame:
        """ETF历史行情（Mock）

        生成模拟的ETF日线行情数据。
        """
        dates = self._get_trading_dates(start_date, end_date, count)
        n = len(dates)
        if n == 0:
            return pd.DataFrame()
        code = self._normalize_symbol(symbol)
        rng = self._get_symbol_rng(code, "etf_hist")
        base_price = rng.uniform(0.5, 5.0)
        volatility = rng.uniform(0.01, 0.02)
        prices = base_price * np.exp(np.cumsum(rng.normal(0, volatility, n)))
        opens = prices * (1 + rng.uniform(-0.005, 0.005, n))
        highs = np.maximum(opens, prices) * (1 + rng.uniform(0, 0.01, n))
        lows = np.minimum(opens, prices) * (1 - rng.uniform(0, 0.01, n))
        volumes = rng.uniform(1e6, 1e8, n).astype(int)
        return pd.DataFrame(
            {
                "date": dates,
                "open": np.round(opens, 3),
                "high": np.round(highs, 3),
                "low": np.round(lows, 3),
                "close": np.round(prices, 3),
                "volume": volumes,
                "amount": np.round(volumes * prices, 2),
            },
            index=pd.DatetimeIndex(dates),
        )

    def get_fund_nav(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        """基金净值历史（Mock）

        生成模拟的基金净值数据。
        """
        dates = self._get_trading_dates(start_date, end_date)
        n = len(dates)
        if n == 0:
            return pd.DataFrame()
        code = self._normalize_symbol(symbol)
        rng = self._get_symbol_rng(code, "fund_nav")
        base_nav = rng.uniform(0.5, 3.0)
        volatility = rng.uniform(0.005, 0.015)
        navs = base_nav * np.exp(np.cumsum(rng.normal(0, volatility, n)))
        changes = rng.uniform(-0.03, 0.03, n)
        return pd.DataFrame(
            {
                "净值日期": dates,
                "单位净值": np.round(navs, 4),
                "累计净值": np.round(navs * (1 + rng.uniform(0, 0.5, n)), 4),
                "日增长率": np.round(changes * 100, 2),
            }
        ).set_index("净值日期")

    def get_convert_bond_list(self) -> pd.DataFrame:
        """可转债列表（Mock）

        生成模拟的可转债列表数据。
        """
        rng = self._get_symbol_rng("global", "convert_bond_list")
        n = rng.randint(200, 400)
        data = []
        for i in range(n):
            code = f"11{rng.randint(1000, 9999)}"
            name = f"转债{i + 1:03d}"
            data.append(
                {
                    "债券代码": code,
                    "债券名称": name,
                    "正股代码": f"{rng.choice(['000', '002', '300', '600', '601'])}{rng.randint(0, 1000):03d}",
                    "正股名称": f"正股{i}",
                    "转债价格": np.round(rng.uniform(100, 150), 2),
                    "转股溢价率": np.round(rng.uniform(-10, 30), 2),
                }
            )
        return pd.DataFrame(data)

    def get_convert_bond_hist(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        """可转债历史行情（Mock）

        生成模拟的可转债价格历史。
        """
        dates = self._get_trading_dates(start_date, end_date)
        n = len(dates)
        if n == 0:
            return pd.DataFrame()
        code = self._normalize_symbol(symbol)
        rng = self._get_symbol_rng(code, "convert_bond_hist")
        base_price = rng.uniform(100, 130)
        volatility = rng.uniform(0.005, 0.02)
        prices = base_price * np.exp(np.cumsum(rng.normal(0, volatility, n)))
        return pd.DataFrame(
            {
                "date": dates,
                "open": np.round(prices * (1 + rng.uniform(-0.005, 0.005, n)), 2),
                "high": np.round(prices * (1 + rng.uniform(0, 0.01, n)), 2),
                "low": np.round(prices * (1 - rng.uniform(0, 0.01, n)), 2),
                "close": np.round(prices, 2),
                "volume": rng.randint(1000, 100000, n),
                "amount": np.round(prices * rng.randint(1000, 100000, n), 2),
            }
        ).set_index("date")

    def get_fund_portfolio(self, fund_code: str) -> pd.DataFrame:
        """基金持仓（Mock）

        生成模拟的基金持仓数据。
        """
        code = self._normalize_symbol(fund_code)
        rng = self._get_symbol_rng(code, "fund_portfolio")
        n = rng.randint(5, 20)
        stock_prefixes = ["000", "002", "300", "600", "601", "603"]
        data = []
        for _ in range(n):
            prefix = stock_prefixes[rng.randint(0, len(stock_prefixes))]
            stock_code = f"{prefix}{rng.randint(0, 1000):03d}"
            data.append(
                {
                    "股票代码": stock_code,
                    "股票名称": f"持仓股{rng.randint(1, 100)}",
                    "持仓市值": np.round(rng.uniform(1e6, 1e8), 2),
                    "持仓比例": np.round(rng.uniform(1, 10), 2),
                    "季度": "2024Q4",
                }
            )
        return pd.DataFrame(data)

    def get_lof_list(self) -> pd.DataFrame:
        """LOF基金列表（Mock）

        生成模拟的LOF基金列表数据。
        """
        rng = self._get_symbol_rng("global", "lof_list")
        n = rng.randint(100, 300)
        data = []
        for i in range(n):
            code = f"16{rng.randint(1000, 9999)}"
            name = f"LOF{i + 1:03d}"
            data.append(
                {
                    "基金代码": code,
                    "基金简称": name,
                    "基金类型": rng.choice(["股票型", "混合型", "债券型"]),
                    "成立日期": f"20{rng.randint(10, 24)}-{rng.randint(1, 12):02d}-{rng.randint(1, 28):02d}",
                }
            )
        return pd.DataFrame(data)

    def get_fund_list(self) -> pd.DataFrame:
        """全量公募基金列表（Mock）

        生成模拟的公募基金列表数据。
        """
        rng = self._get_symbol_rng("global", "fund_list")
        n = rng.randint(200, 500)
        data = []
        for i in range(n):
            code = f"{rng.choice(['00', '16', '50'])}{rng.randint(1000, 9999)}"
            name = f"基金{i + 1:03d}"
            data.append(
                {
                    "基金代码": code,
                    "基金简称": name,
                    "基金类型": rng.choice(
                        ["股票型", "混合型", "债券型", "货币型", "指数型"]
                    ),
                    "成立日期": f"20{rng.randint(10, 24)}-{rng.randint(1, 12):02d}-{rng.randint(1, 28):02d}",
                }
            )
        return pd.DataFrame(data)

    def get_cpi_data(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        logger.warning(
            "Mock adapter does not support get_cpi_data, use get_macro_indicator instead"
        )
        return pd.DataFrame()

    def get_ppi_data(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        logger.warning(
            "Mock adapter does not support get_ppi_data, use get_macro_indicator instead"
        )
        return pd.DataFrame()

    def get_pmi_index(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        logger.warning(
            "Mock adapter does not support get_pmi_index, use get_macro_indicator instead"
        )
        return pd.DataFrame()

    def get_m2_supply(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        logger.warning(
            "Mock adapter does not support get_m2_supply, use get_macro_indicator instead"
        )
        return pd.DataFrame()

    def get_gdp(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        logger.warning(
            "Mock adapter does not support get_gdp, use get_macro_indicator instead"
        )
        return pd.DataFrame()

    def get_gold_price(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        logger.warning("Mock adapter does not support get_gold_price")
        return pd.DataFrame()

    def get_crude_oil(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        logger.warning("Mock adapter does not support get_crude_oil")
        return pd.DataFrame()

    def get_shibor_rate(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        logger.warning(
            "Mock adapter does not support get_shibor_rate, use get_macro_indicator instead"
        )
        return pd.DataFrame()

    def get_social_financing(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        logger.warning("Mock adapter does not support get_social_financing")
        return pd.DataFrame()

    def get_foreign_trade(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        logger.warning("Mock adapter does not support get_foreign_trade")
        return pd.DataFrame()

    def get_currency_exchange_rate(
        self, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        logger.warning("Mock adapter does not support get_currency_exchange_rate")
        return pd.DataFrame()

    def get_macro_series(
        self,
        indicators: list[str],
        start_date: str | None = None,
        end_date: str | None = None,
    ) -> pd.DataFrame:
        logger.warning("Mock adapter does not support get_macro_series")
        return pd.DataFrame()

    def get_top_shareholders(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        """前十大股东（Mock）

        生成模拟的前十大股东数据。
        """
        dates = self._get_trading_dates(start_date, end_date)
        n = min(len(dates), 8)
        if n == 0:
            return pd.DataFrame()
        dates = dates[-n:]
        code = self._normalize_symbol(symbol)
        rng = self._get_symbol_rng(code, "top_shareholders")
        shareholder_names = [
            f"{name}资产"
            for name in [
                "公募",
                "私募",
                "社保",
                "保险",
                "券商",
                "QFII",
                "RQFII",
                "信托",
                "财务公司",
                "自然人",
            ]
        ]
        data = []
        for d in dates:
            total_ratio = 0
            for i in range(10):
                ratio = rng.uniform(0.1, 15)
                total_ratio += ratio
                data.append(
                    {
                        "更新日期": d,
                        "股东名称": shareholder_names[i],
                        "持股数量": np.round(rng.uniform(1e6, 1e9), 0),
                        "持股比例": np.round(ratio, 2),
                        "持股变化": np.round(rng.uniform(-5, 5), 2),
                        "股票代码": code,
                    }
                )
        df = pd.DataFrame(data).set_index("更新日期")
        return df.sort_index()

    def get_top10_float_shareholders(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        """前十大流通股东（Mock）

        生成模拟的前十大流通股东数据。
        """
        dates = self._get_trading_dates(start_date, end_date)
        n = min(len(dates), 8)
        if n == 0:
            return pd.DataFrame()
        dates = dates[-n:]
        code = self._normalize_symbol(symbol)
        rng = self._get_symbol_rng(code, "top10_float_shareholders")
        shareholder_names = [
            f"{name}资本"
            for name in [
                "公募",
                "私募",
                "社保",
                "保险",
                "券商",
                "QFII",
                "RQFII",
                "信托",
                "财务公司",
                "自然人",
            ]
        ]
        data = []
        for d in dates:
            for i in range(10):
                ratio = rng.uniform(0.1, 20)
                data.append(
                    {
                        "更新日期": d,
                        "股东名称": shareholder_names[i],
                        "持股数量": np.round(rng.uniform(5e5, 5e8), 0),
                        "持股比例": np.round(ratio, 2),
                        "持股变化": np.round(rng.uniform(-8, 8), 2),
                        "股票代码": code,
                    }
                )
        df = pd.DataFrame(data).set_index("更新日期")
        return df.sort_index()

    def get_institution_holdings(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        """机构持仓（Mock）

        生成模拟的机构持仓数据。
        """
        dates = self._get_trading_dates(start_date, end_date)
        n = min(len(dates), 12)
        if n == 0:
            return pd.DataFrame()
        dates = dates[-n:]
        code = self._normalize_symbol(symbol)
        rng = self._get_symbol_rng(code, "institution_holdings")
        data = []
        for d in dates:
            data.append(
                {
                    "报告期": d,
                    "机构数": rng.randint(10, 500),
                    "机构持股比例": np.round(rng.uniform(1, 80), 2),
                    "机构持股数量": np.round(rng.uniform(1e7, 1e9), 0),
                    "机构持股变化": np.round(rng.uniform(-10, 20), 2),
                    "股票代码": code,
                }
            )
        df = pd.DataFrame(data).set_index("报告期")
        return df.sort_index()

    def get_shareholder_changes(
        self, symbol: str, start_date: str | None = None, end_date: str | None = None
    ) -> pd.DataFrame:
        """股东增减持（Mock）

        生成模拟的股东增减持数据。
        """
        dates = self._get_trading_dates(start_date, end_date)
        n = min(len(dates), 20)
        if n == 0:
            return pd.DataFrame()
        dates = dates[-n:]
        code = self._normalize_symbol(symbol)
        rng = self._get_symbol_rng(code, "shareholder_changes")
        change_types = ["增持", "减持", "不变"]
        data = []
        for d in dates:
            data.append(
                {
                    "公告日期": d,
                    "股票代码": code,
                    "股东名称": f"股东{rng.randint(1, 100)}",
                    "变动类型": rng.choice(change_types),
                    "变动数量": np.round(rng.uniform(1e4, 1e8), 0),
                    "变动比例": np.round(rng.uniform(0.01, 5), 3),
                }
            )
        df = pd.DataFrame(data).set_index("公告日期")
        return df.sort_index()

    def get_below_net_asset_stat(self) -> pd.DataFrame:
        return pd.DataFrame()

    def get_dividend_plan(self, symbol=None, year=None) -> pd.DataFrame:
        return pd.DataFrame()

    def get_esg_rating(self, source: str = "sina") -> pd.DataFrame:
        return pd.DataFrame()

    def get_management_holdings(self, symbol: str) -> pd.DataFrame:
        return pd.DataFrame()

    def get_market_anomalies(self) -> pd.DataFrame:
        return pd.DataFrame()

    def get_new_high_low_stat(self) -> pd.DataFrame:
        return pd.DataFrame()

    def get_peer_comparison(
        self, symbol: str, comparison_type: str = "growth"
    ) -> pd.DataFrame:
        return pd.DataFrame()

    def get_share_structure(self, symbol: str) -> pd.DataFrame:
        return pd.DataFrame()

    def get_stock_comment(self, symbol: str | None = None) -> pd.DataFrame:
        return pd.DataFrame()

    def get_stock_hot_rank(self, date: str | None = None) -> pd.DataFrame:
        return pd.DataFrame()

    def get_technical_ranking(self, ranking_type: str = "cxg") -> pd.DataFrame:
        return pd.DataFrame()


def init_mock_data_source(seed: int = 42) -> None:
    """
    初始化 Mock 数据源

    使用示例:
        from qdata.data.mock_adapter import init_mock_data_source
        init_mock_data_source()
    """
    from .abstract_data_source import DataSourceContext

    adapter = MockDataSource(seed=seed)
    DataSourceContext.set_data_source(adapter)
