"""
实体链接模块 - 新闻 → 股票

从新闻标题中识别 A 股股票名称，映射到标准股票代码。

用法:
    from alt_data_pipeline.data.entity_linking import stock_name_to_code, link_news_to_stocks
    codes = stock_name_to_code("贵州茅台业绩超预期")
    df = link_news_to_stocks(news_df)
"""

from __future__ import annotations

import logging
import threading

import pandas as pd

logger = logging.getLogger(__name__)

_dict_lock = threading.Lock()

# ── 硬编码股票词典 (名称/别名 → 标准代码) ──────────────────────
# 覆盖沪深 300 主要成分股 + 常见中证 500 成分股，共 300+ 只
STOCK_DICT: dict[str, str] = {
    # ── 白酒 / 食品饮料 ──
    "贵州茅台": "600519.XSHG",
    "茅台": "600519.XSHG",
    "五粮液": "000858.XSHE",
    "泸州老窖": "000568.XSHE",
    "老窖": "000568.XSHE",
    "山西汾酒": "600809.XSHG",
    "汾酒": "600809.XSHG",
    "洋河股份": "002304.XSHE",
    "洋河": "002304.XSHE",
    "古井贡酒": "000596.XSHE",
    "古井贡": "000596.XSHE",
    "青岛啤酒": "600600.XSHG",
    "伊利股份": "600887.XSHG",
    "伊利": "600887.XSHG",
    "海天味业": "603288.XSHG",
    "海天": "603288.XSHG",
    "双汇发展": "000895.XSHE",
    "双汇": "000895.XSHE",
    "安井食品": "603345.XSHG",
    "桃李面包": "603866.XSHG",
    "中炬高新": "600872.XSHG",
    "舍得酒业": "600702.XSHG",
    "舍得": "600702.XSHG",
    "酒鬼酒": "000799.XSHE",
    "水井坊": "600779.XSHG",
    "今世缘": "603369.XSHG",
    "顺鑫农业": "000860.XSHE",
    "养元饮品": "603156.XSHG",
    "绝味食品": "603517.XSHG",
    "绝味": "603517.XSHG",
    "涪陵榨菜": "002507.XSHE",
    "洽洽食品": "002557.XSHE",
    "洽洽": "002557.XSHE",
    "三全食品": "002216.XSHE",
    "汤臣倍健": "300146.XSHE",
    # ── 银行 ──
    "招商银行": "600036.XSHG",
    "招行": "600036.XSHG",
    "工商银行": "601398.XSHG",
    "工行": "601398.XSHG",
    "建设银行": "601939.XSHG",
    "建行": "601939.XSHG",
    "农业银行": "601288.XSHG",
    "农行": "601288.XSHG",
    "中国银行": "601988.XSHG",
    "中行": "601988.XSHG",
    "交通银行": "601328.XSHG",
    "交行": "601328.XSHG",
    "邮储银行": "601658.XSHG",
    "邮储": "601658.XSHG",
    "兴业银行": "601166.XSHG",
    "兴业": "601166.XSHG",
    "浦发银行": "600000.XSHG",
    "浦发": "600000.XSHG",
    "中信银行": "601998.XSHG",
    "民生银行": "600016.XSHG",
    "平安银行": "000001.XSHE",
    "宁波银行": "002142.XSHE",
    "江苏银行": "600919.XSHG",
    "北京银行": "601169.XSHG",
    "光大银行": "601818.XSHG",
    "南京银行": "601009.XSHG",
    "上海银行": "601229.XSHG",
    "杭州银行": "600926.XSHG",
    "华夏银行": "600015.XSHG",
    # ── 保险 ──
    "中国平安": "601318.XSHG",
    "平安": "601318.XSHG",
    "中国人寿": "601628.XSHG",
    "人寿": "601628.XSHG",
    "中国太保": "601601.XSHG",
    "太保": "601601.XSHG",
    "中国人保": "601319.XSHG",
    "新华保险": "601336.XSHG",
    "新华": "601336.XSHG",
    # ── 券商 ──
    "中信证券": "600030.XSHG",
    "中信建投": "601066.XSHG",
    "华泰证券": "601688.XSHG",
    "华泰": "601688.XSHG",
    "国泰君安": "601211.XSHG",
    "国君": "601211.XSHG",
    "海通证券": "600837.XSHG",
    "海通": "600837.XSHG",
    "广发证券": "000776.XSHE",
    "广发": "000776.XSHE",
    "东方财富": "300059.XSHE",
    "东财": "300059.XSHE",
    "东方证券": "600958.XSHG",
    "招商证券": "600999.XSHG",
    "中金公司": "601995.XSHG",
    "中金": "601995.XSHG",
    "中国银河": "601881.XSHG",
    "申万宏源": "000166.XSHE",
    "国信证券": "002736.XSHE",
    "国金证券": "600109.XSHG",
    "兴业证券": "601377.XSHG",
    "长江证券": "000783.XSHE",
    "光大证券": "601788.XSHG",
    # ── 新能源车 / 锂电 ──
    "比亚迪": "002594.XSHE",
    "宁德时代": "300750.XSHE",
    "宁德": "300750.XSHE",
    "亿纬锂能": "300014.XSHE",
    "亿纬": "300014.XSHE",
    "国轩高科": "002074.XSHE",
    "赣锋锂业": "002460.XSHE",
    "赣锋": "002460.XSHE",
    "天齐锂业": "002466.XSHE",
    "天齐": "002466.XSHE",
    "华友钴业": "600516.XSHG",
    "华友": "600516.XSHG",
    "恩捷股份": "002812.XSHE",
    "恩捷": "002812.XSHE",
    "先导智能": "300450.XSHE",
    "先导": "300450.XSHE",
    "璞泰来": "603659.XSHG",
    "天赐材料": "002709.XSHE",
    "新宙邦": "300037.XSHE",
    "当升科技": "300073.XSHE",
    "杉杉股份": "600884.XSHG",
    "科达利": "002850.XSHE",
    "德方纳米": "300769.XSHE",
    "容百科技": "688005.XSHG",
    # ── 光伏 / 新能源 ──
    "隆基绿能": "601012.XSHG",
    "隆基": "601012.XSHG",
    "通威股份": "600438.XSHG",
    "通威": "600438.XSHG",
    "阳光电源": "300274.XSHE",
    "阳光": "300274.XSHE",
    "天合光能": "688599.XSHG",
    "晶澳科技": "002459.XSHE",
    "晶澳": "002459.XSHE",
    "晶科能源": "688223.XSHG",
    "TCL中环": "002129.XSHE",
    "中环": "002129.XSHE",
    "爱旭股份": "600732.XSHG",
    "福斯特": "603806.XSHG",
    "福莱特": "601865.XSHG",
    "捷佳伟创": "300724.XSHE",
    "迈为股份": "300751.XSHE",
    "金博股份": "688598.XSHG",
    "固德威": "688390.XSHG",
    "锦浪科技": "300763.XSHE",
    "美畅股份": "300861.XSHE",
    # ── 半导体 / 芯片 ──
    "中芯国际": "688981.XSHG",
    "中芯": "688981.XSHG",
    "北方华创": "002371.XSHE",
    "中微公司": "688012.XSHG",
    "中微": "688012.XSHG",
    "长电科技": "600584.XSHG",
    "兆易创新": "603986.XSHG",
    "澜起科技": "688008.XSHG",
    "华大九天": "301269.XSHE",
    "寒武纪": "688256.XSHG",
    "紫光国微": "002049.XSHE",
    "紫光": "002049.XSHE",
    "韦尔股份": "603501.XSHG",
    "韦尔": "603501.XSHG",
    "卓胜微": "300782.XSHE",
    "圣邦股份": "300661.XSHE",
    "圣邦": "300661.XSHE",
    "斯达半导": "603290.XSHG",
    "士兰微": "600460.XSHG",
    "晶晨股份": "688099.XSHG",
    "晶晨": "688099.XSHG",
    "汇顶科技": "603160.XSHG",
    "三安光电": "600703.XSHG",
    "三安": "600703.XSHG",
    "传音控股": "688036.XSHG",
    "传音": "688036.XSHG",
    "华天科技": "002185.XSHE",
    "通富微电": "002156.XSHE",
    "北京君正": "300223.XSHE",
    "中颖电子": "300327.XSHE",
    "芯原股份": "688521.XSHG",
    "沪硅产业": "688126.XSHG",
    "纳芯微": "688052.XSHG",
    "龙芯中科": "688047.XSHG",
    # ── 消费电子 / TMT ──
    "立讯精密": "002475.XSHE",
    "立讯": "002475.XSHE",
    "京东方": "000725.XSHE",
    "歌尔股份": "002241.XSHE",
    "歌尔": "002241.XSHE",
    "大华股份": "002236.XSHE",
    "海康威视": "002415.XSHE",
    "海康": "002415.XSHE",
    "中兴通讯": "000063.XSHE",
    "中兴": "000063.XSHE",
    "中科曙光": "603019.XSHG",
    "曙光": "603019.XSHG",
    "科大讯飞": "002230.XSHE",
    "讯飞": "002230.XSHE",
    "紫光股份": "000938.XSHE",
    "浪潮信息": "000977.XSHE",
    "浪潮": "000977.XSHE",
    "中国长城": "000066.XSHE",
    "深南电路": "002916.XSHE",
    "鹏鼎控股": "002938.XSHE",
    "蓝思科技": "300433.XSHE",
    "蓝思": "300433.XSHE",
    "领益智造": "002600.XSHE",
    "工业富联": "601138.XSHG",
    "环旭电子": "601231.XSHG",
    # ── 互联网 / 软件 ──
    "同花顺": "300033.XSHE",
    "恒生电子": "600570.XSHG",
    "恒生": "600570.XSHG",
    "金山办公": "688111.XSHG",
    "用友网络": "600588.XSHG",
    "用友": "600588.XSHG",
    "广联达": "002410.XSHE",
    "宝信软件": "600845.XSHG",
    "中科创达": "300496.XSHE",
    "中科": "300496.XSHE",
    "深信服": "300454.XSHE",
    "启明星辰": "002439.XSHE",
    "奇安信": "688561.XSHG",
    "三六零": "601360.XSHG",
    "360": "601360.XSHG",
    "人民网": "603000.XSHG",
    "新华网": "603888.XSHG",
    # ── 医药 ──
    "药明康德": "603259.XSHG",
    "药明": "603259.XSHG",
    "恒瑞医药": "600276.XSHG",
    "恒瑞": "600276.XSHG",
    "迈瑞医疗": "300760.XSHE",
    "迈瑞": "300760.XSHE",
    "片仔癀": "600436.XSHG",
    "云南白药": "000538.XSHE",
    "爱尔眼科": "300015.XSHE",
    "爱尔": "300015.XSHE",
    "通策医疗": "600763.XSHG",
    "智飞生物": "300122.XSHE",
    "智飞": "300122.XSHE",
    "长春高新": "000661.XSHE",
    "复星医药": "600196.XSHG",
    "复星": "600196.XSHG",
    "沃森生物": "300142.XSHE",
    "沃森": "300142.XSHE",
    "华大基因": "300676.XSHE",
    "康龙化成": "300759.XSHE",
    "凯莱英": "002821.XSHE",
    "泰格医药": "300347.XSHE",
    "泰格": "300347.XSHE",
    "以岭药业": "002603.XSHE",
    "以岭": "002603.XSHE",
    "同仁堂": "600085.XSHG",
    "东阿阿胶": "000423.XSHE",
    "白云山": "600332.XSHG",
    "康泰生物": "300601.XSHE",
    "康泰": "300601.XSHE",
    "科伦药业": "002422.XSHE",
    "科伦": "002422.XSHE",
    "新和成": "002001.XSHE",
    "华兰生物": "002007.XSHE",
    "华兰": "002007.XSHE",
    "天坛生物": "600161.XSHG",
    "达安基因": "002030.XSHE",
    "万泰生物": "603392.XSHG",
    "万泰": "603392.XSHG",
    "康希诺": "688185.XSHG",
    "君实生物": "688180.XSHG",
    "信达生物": "01801.HK",
    "百济神州": "688235.XSHG",
    "百济": "688235.XSHG",
    "荣昌生物": "688331.XSHG",
    "爱美客": "300896.XSHE",
    "华熙生物": "688363.XSHG",
    "华熙": "688363.XSHG",
    "我武生物": "300357.XSHE",
    # ── 军工 ──
    "航发动力": "600893.XSHG",
    "航发": "600893.XSHG",
    "中航沈飞": "600760.XSHG",
    "沈飞": "600760.XSHG",
    "中航西飞": "000768.XSHE",
    "西飞": "000768.XSHE",
    "中航光电": "002179.XSHE",
    "航天电器": "002025.XSHE",
    "航天彩虹": "002389.XSHE",
    "中国卫星": "600118.XSHG",
    "中国船舶": "600150.XSHG",
    "中船": "600150.XSHG",
    "中国重工": "601989.XSHG",
    "中直股份": "600038.XSHG",
    "内蒙一机": "600967.XSHG",
    "海格通信": "002465.XSHE",
    "北斗星通": "002151.XSHE",
    "中国动力": "600482.XSHG",
    "振华科技": "000733.XSHE",
    # ── 有色 / 资源 ──
    "紫金矿业": "601899.XSHG",
    "紫金": "601899.XSHG",
    "山东黄金": "600547.XSHG",
    "中金黄金": "600489.XSHG",
    "赤峰黄金": "600988.XSHG",
    "洛阳钼业": "603993.XSHG",
    "洛阳钼": "603993.XSHG",
    "江西铜业": "600362.XSHG",
    "江西铜": "600362.XSHG",
    "铜陵有色": "000630.XSHE",
    "中国铝业": "601600.XSHG",
    "中铝": "601600.XSHG",
    "南山铝业": "600219.XSHG",
    "西部矿业": "601168.XSHG",
    "宝钢股份": "600019.XSHG",
    "宝钢": "600019.XSHG",
    "鞍钢股份": "000898.XSHE",
    "包钢股份": "600010.XSHG",
    "神火股份": "000933.XSHE",
    "云铝股份": "000807.XSHE",
    "中国稀土": "000831.XSHE",
    "北方稀土": "600111.XSHG",
    "盛和资源": "600392.XSHG",
    "厦门钨业": "600549.XSHG",
    "中矿资源": "002738.XSHE",
    # ── 地产 ──
    "万科A": "000002.XSHE",
    "万科": "000002.XSHE",
    "保利发展": "600048.XSHG",
    "保利": "600048.XSHG",
    "招商蛇口": "001979.XSHE",
    "绿地控股": "600606.XSHG",
    "新城控股": "601155.XSHG",
    "金地集团": "600383.XSHG",
    "华侨城A": "000069.XSHE",
    "华侨城": "000069.XSHE",
    "华发股份": "600325.XSHG",
    "滨江集团": "002244.XSHE",
    "滨江": "002244.XSHE",
    "金科股份": "000656.XSHE",
    "中南建设": "000961.XSHE",
    "阳光城": "000671.XSHE",
    # ── 基建 / 建筑 ──
    "中国建筑": "601668.XSHG",
    "中国交建": "601800.XSHG",
    "中国中铁": "601390.XSHG",
    "中国铁建": "601186.XSHG",
    "中国电建": "601669.XSHG",
    "中国中冶": "601618.XSHG",
    "中材国际": "600970.XSHG",
    "中国化学": "601117.XSHG",
    "中国核建": "601611.XSHG",
    "葛洲坝": "600068.XSHG",
    # ── 化工 / 材料 ──
    "万华化学": "600309.XSHG",
    "万华": "600309.XSHG",
    "华鲁恒升": "600426.XSHG",
    "恒力石化": "600346.XSHG",
    "恒力": "600346.XSHG",
    "荣盛石化": "002493.XSHE",
    "荣盛": "002493.XSHE",
    "卫星化学": "002648.XSHE",
    "卫星": "002648.XSHE",
    "宝丰能源": "600989.XSHG",
    "龙佰集团": "002601.XSHE",
    "合盛硅业": "603260.XSHG",
    "合盛": "603260.XSHG",
    "中泰化学": "002092.XSHE",
    "兴发集团": "600141.XSHG",
    "新安股份": "600596.XSHG",
    "浙江龙盛": "600352.XSHG",
    "巨化股份": "600160.XSHG",
    "多氟多": "002407.XSHE",
    "方大炭素": "600516.XSHG",
    "中国巨石": "600176.XSHG",
    "巨石": "600176.XSHG",
    "北新建材": "000786.XSHE",
    "东方雨虹": "002271.XSHE",
    "雨虹": "002271.XSHE",
    "三棵树": "603737.XSHG",
    "凯赛生物": "688065.XSHG",
    # ── 机械设备 ──
    "汇川技术": "300124.XSHE",
    "汇川": "300124.XSHE",
    "三一重工": "600031.XSHG",
    "三一": "600031.XSHG",
    "中联重科": "000157.XSHE",
    "中联": "000157.XSHE",
    "徐工机械": "000425.XSHE",
    "徐工": "000425.XSHE",
    "恒立液压": "601100.XSHG",
    "恒立": "601100.XSHG",
    "艾迪精密": "603638.XSHG",
    "杰瑞股份": "002353.XSHE",
    "杰瑞": "002353.XSHE",
    "杭氧股份": "002430.XSHE",
    "豪迈科技": "002595.XSHE",
    "美亚光电": "002690.XSHE",
    "浙江鼎力": "603338.XSHG",
    "晶盛机电": "300316.XSHE",
    "晶盛": "300316.XSHE",
    # ── 家电 ──
    "美的集团": "000333.XSHE",
    "美的": "000333.XSHE",
    "格力电器": "000651.XSHE",
    "格力": "000651.XSHE",
    "海尔智家": "600690.XSHG",
    "海尔": "600690.XSHG",
    "TCL科技": "000100.XSHE",
    "TCL": "000100.XSHE",
    "苏泊尔": "002032.XSHE",
    "九阳股份": "002242.XSHE",
    "老板电器": "002508.XSHE",
    "老板": "002508.XSHE",
    "科沃斯": "603486.XSHG",
    "石头科技": "688169.XSHG",
    "石头": "688169.XSHG",
    "新宝股份": "002705.XSHE",
    # ── 电力 / 公用事业 ──
    "长江电力": "600900.XSHG",
    "长江电": "600900.XSHG",
    "华能国际": "600011.XSHG",
    "华能": "600011.XSHG",
    "国电电力": "600795.XSHG",
    "国电": "600795.XSHG",
    "中国核电": "601985.XSHG",
    "核电": "601985.XSHG",
    "中国广核": "003816.XSHE",
    "三峡能源": "600905.XSHG",
    "龙源电力": "001289.XSHE",
    "华电国际": "600027.XSHG",
    "浙能电力": "600023.XSHG",
    "国投电力": "600886.XSHG",
    "川投能源": "600674.XSHG",
    "申能股份": "600642.XSHG",
    "上海电力": "600021.XSHG",
    "桂冠电力": "600236.XSHG",
    # ── 交通运输 ──
    "中远海控": "601919.XSHG",
    "中远": "601919.XSHG",
    "顺丰控股": "002352.XSHE",
    "顺丰": "002352.XSHE",
    "圆通速递": "600233.XSHG",
    "韵达股份": "002120.XSHE",
    "申通快递": "002468.XSHE",
    "大秦铁路": "601006.XSHG",
    "大秦": "601006.XSHG",
    "京沪高铁": "601816.XSHG",
    "中国国航": "601111.XSHG",
    "国航": "601111.XSHG",
    "南方航空": "600029.XSHG",
    "南航": "600029.XSHG",
    "中国东航": "600115.XSHG",
    "东航": "600115.XSHG",
    "上海机场": "600009.XSHG",
    "上机": "600009.XSHG",
    "白云机场": "600004.XSHG",
    "宁波港": "601018.XSHG",
    "上港集团": "600018.XSHG",
    "青岛港": "601298.XSHG",
    # ── 汽车完整 ──
    "上汽集团": "600104.XSHG",
    "上汽": "600104.XSHG",
    "长城汽车": "601633.XSHG",
    "长城": "601633.XSHG",
    "长安汽车": "000625.XSHE",
    "长安": "000625.XSHE",
    "广汽集团": "601238.XSHG",
    "广汽": "601238.XSHG",
    "赛力斯": "601127.XSHG",
    "江淮汽车": "600418.XSHG",
    "江淮": "600418.XSHG",
    "宇通客车": "600066.XSHG",
    "宇通": "600066.XSHG",
    "福田汽车": "600166.XSHG",
    "福田": "600166.XSHG",
    "东风汽车": "600006.XSHG",
    "东风": "600006.XSHG",
    "中国重汽": "000951.XSHE",
    "重汽": "000951.XSHE",
    # ── 零售 / 商贸 ──
    "中国中免": "601888.XSHG",
    "中免": "601888.XSHG",
    "永辉超市": "601933.XSHG",
    "永辉": "601933.XSHG",
    "王府井": "600859.XSHG",
    "小商品城": "600415.XSHG",
    "苏宁易购": "002024.XSHE",
    "苏宁": "002024.XSHE",
    # ── 通信 / 运营商 ──
    "中国移动": "600941.XSHG",
    "移动": "600941.XSHG",
    "中国电信": "601728.XSHG",
    "中国联通": "600050.XSHG",
    "联通": "600050.XSHG",
    "中际旭创": "300308.XSHE",
    "中际": "300308.XSHE",
    "新易盛": "300502.XSHE",
    "天孚通信": "300394.XSHE",
    "亨通光电": "600487.XSHG",
    # ── 传媒 ──
    "分众传媒": "002027.XSHE",
    "分众": "002027.XSHE",
    "芒果超媒": "300413.XSHE",
    "芒果": "300413.XSHE",
    "光线传媒": "300251.XSHE",
    "光线": "300251.XSHE",
    "华谊兄弟": "300027.XSHE",
    "华谊": "300027.XSHE",
    "中国电影": "600977.XSHG",
    "中影": "600977.XSHG",
    "万达电影": "002739.XSHE",
    "万达": "002739.XSHE",
    "视觉中国": "000681.XSHE",
    "视觉": "000681.XSHE",
    "三七互娱": "002555.XSHE",
    "三七": "002555.XSHE",
    "完美世界": "002624.XSHE",
    "完美": "002624.XSHE",
    "世纪华通": "002602.XSHE",
    "世纪": "002602.XSHE",
    "吉比特": "603444.XSHG",
    "昆仑万维": "300418.XSHE",
    "昆仑": "300418.XSHE",
    # ── 农林牧渔 ──
    "牧原股份": "002714.XSHE",
    "牧原": "002714.XSHE",
    "温氏股份": "300498.XSHE",
    "温氏": "300498.XSHE",
    "新希望": "000876.XSHE",
    "海大集团": "002311.XSHE",
    "海大": "002311.XSHE",
    "大北农": "002385.XSHE",
    "圣农发展": "002299.XSHE",
    "圣农": "002299.XSHE",
    "隆平高科": "000998.XSHE",
    "隆平": "000998.XSHE",
    "登海种业": "002041.XSHE",
    "中粮糖业": "600737.XSHG",
    "中粮": "600737.XSHG",
    # ── 综合 / 其他 ──
    "中国神华": "601088.XSHG",
    "神华": "601088.XSHG",
    "中煤能源": "601898.XSHG",
    "兖矿能源": "600188.XSHG",
    "兖矿": "600188.XSHG",
    "陕西煤业": "601225.XSHG",
    "陕煤": "601225.XSHG",
    "中国石油": "601857.XSHG",
    "中国石化": "600028.XSHG",
    "中石油": "601857.XSHG",
    "中石化": "600028.XSHG",
    "中海油服": "601808.XSHG",
    "海油": "601808.XSHG",
    "中航重机": "600765.XSHG",
    "中国通号": "688009.XSHG",
    "华测检测": "300012.XSHE",
    "华测": "300012.XSHE",
    "国电南瑞": "600406.XSHG",
    "南瑞": "600406.XSHG",
    "正泰电器": "601877.XSHG",
    "正泰": "601877.XSHG",
    "特变电工": "600089.XSHG",
    "特变": "600089.XSHG",
    "大全能源": "688303.XSHG",
    "中控技术": "688777.XSHG",
    "中控": "688777.XSHG",
    "光威复材": "300699.XSHE",
    "光威": "300699.XSHE",
    "中简科技": "300489.XSHE",
    "福耀玻璃": "600660.XSHG",
    "福耀": "600660.XSHG",
    "信义光能": "00968.HK",
    "信义玻璃": "00868.HK",
    "金山软件": "03888.HK",
    "小米集团": "01810.HK",
}

# ── 高频别名（市场俗称，非正式名称）─────────────────────────────
_ALIAS_DICT: dict[str, str] = {
    "宁王": "300750.XSHE",
    "迪王": "002594.XSHE",
    "券茅": "300059.XSHE",
    "猪茅": "002714.XSHE",
    "眼茅": "300015.XSHE",
    "药茅": "600276.XSHG",
    "械茅": "300760.XSHE",
    "锂王": "002460.XSHE",
    "钴爷": "600516.XSHG",
    "油茅": "300999.XSHE",
}

# ── 动态词典加载 ───────────────────────────────────────────────
_DYNAMIC_DICT: dict[str, str] | None = None


def load_stock_dict_from_cache(
    cache_dir: str | None = None,
) -> dict[str, str]:
    """从本地 stock_info parquet 加载股票名称→代码映射

    Args:
        cache_dir: Parquet 缓存根目录, None 表示默认

    Returns:
        {股票名称: 标准代码} dict
    """
    try:
        if cache_dir is None:
            from ...core.config import MARKET_DATA_DIR

            cache_dir = str(MARKET_DATA_DIR)
        from pathlib import Path

        import pyarrow.parquet as pq

        base = Path(cache_dir)
        candidates = list(base.rglob("stock_info/*.parquet"))
        if not candidates:
            candidates = list(base.rglob("**/stock_info*.parquet"))
        if not candidates:
            return {}
        newest = max(candidates, key=lambda p: p.stat().st_mtime)
        # BUG-29 fix (2026-07-31): pq.read_table(fp) auto-discovers hive partition col,
        # conflicts with in-file date32[day]. Use ParquetFile + explicit column list.
        table = pq.ParquetFile(str(newest)).read()
        df = table.to_pandas()
        if "name" not in df.columns or "symbol" not in df.columns:
            return {}
        result: dict[str, str] = {}
        for _, row in df.iterrows():
            name = str(row.get("name", "")).strip()
            sym = str(row.get("symbol", "")).strip()
            if name and sym and len(name) <= 8:
                result[name] = sym
        return result
    except Exception:
        return {}


def load_stock_dict_from_api() -> dict[str, str]:
    """通过 AKShare 获取全市场 A 股列表，生成名称→代码映射。

    使用 ak.stock_info_a_code_name()，返回所有 A 股的简称。
    作为 Parquet 缓存为空时的回退方案。

    Returns:
        {股票名称: 标准代码} dict，约 5000+ 条
    """
    try:
        import akshare as ak

        df = ak.stock_info_a_code_name()
        if (
            df is None
            or df.empty
            or "code" not in df.columns
            or "name" not in df.columns
        ):
            return {}
        result: dict[str, str] = {}
        for _, row in df.iterrows():
            code = str(row["code"]).zfill(6)
            name = str(row["name"]).strip()
            if not name or not code:
                continue
            if code.startswith("6"):
                sym = f"{code}.XSHG"
            elif code.startswith(("0", "3")):
                sym = f"{code}.XSHE"
            elif code.startswith(("8", "43", "83", "87", "92")):
                sym = f"{code}.BJSE"
            else:
                continue
            result[name] = sym
        return result
    except Exception:
        return {}


_SUFFIX_FILTERS = (
    "股份",
    "科技",
    "集团",
    "电子",
    "医药",
    "生物",
    "能源",
    "材料",
    "化工",
    "机械",
    "控股",
    "实业",
    "国际",
    "发展",
    "投资",
    "有限",
)


def _generate_short_aliases(full_dict: dict[str, str]) -> dict[str, str]:
    """从全名生成简称别名。

    对以《SUFFIX_FILTERS》结尾的名称，尝试去掉后两个字作为别名。
    例如 "金地集团" → "金地"。

    Returns:
        {简称: 代码} dict
    """
    aliases: dict[str, str] = {}
    for name, code in full_dict.items():
        if len(name) >= 4:
            for sfx in _SUFFIX_FILTERS:
                if name.endswith(sfx) and len(name) > len(sfx):
                    short = name[: -len(sfx)]
                    if len(short) >= 2 and short not in aliases:
                        aliases[short] = code
    return aliases


def _get_combined_dict() -> dict[str, str]:
    """合并硬编码词典 + 动态词典 + API 回退 + 别名, 按优先级覆盖"""
    global _DYNAMIC_DICT
    if _DYNAMIC_DICT is not None:
        return _DYNAMIC_DICT
    combined: dict[str, str] = {}

    # 优先级从低到高: API → 别名 → Parquet → 硬编码 → 高频别名
    api_dict = load_stock_dict_from_api()
    combined.update(api_dict)

    short_aliases = _generate_short_aliases(api_dict)
    combined.update(short_aliases)

    try:
        parquet_dict = load_stock_dict_from_cache()
        combined.update(parquet_dict)
    except Exception:
        pass

    combined.update(STOCK_DICT)
    combined.update(_ALIAS_DICT)

    _DYNAMIC_DICT = combined
    return combined


# ── 按名称长度降序排列（长匹配优先）──────────────────────────────
_COMBINED_DICT: dict[str, str] = {}
_NAMES_SORTED: list[str] = []


def _ensure_loaded() -> None:
    """确保词典已加载。延迟加载避免 import 时调用 API。"""
    global _COMBINED_DICT, _NAMES_SORTED
    with _dict_lock:
        if not _COMBINED_DICT:
            combined = _get_combined_dict()
            _COMBINED_DICT.clear()
            _COMBINED_DICT.update(combined)
            _NAMES_SORTED.clear()
            _NAMES_SORTED.extend(sorted(combined.keys(), key=len, reverse=True))


# 部分不太可能出现在财经新闻中作为股票指代的高频词前缀排除
# 注：当前子串匹配逻辑未使用此列表；保留注释说明意图，避免误删后重新引入。

# ── 公开函数 ─────────────────────────────────────────────────────


def stock_name_to_code(title: str) -> list[str]:
    """从标题中提取 A 股股票代码

    Args:
        title: 新闻标题

    Returns:
        匹配到的股票代码列表（已去重，长匹配优先）
    """
    if not title or not isinstance(title, str):
        return []

    _ensure_loaded()
    matched: list[str] = []
    seen_codes: set = set()

    for name in _NAMES_SORTED:
        if name in title:
            code = _COMBINED_DICT[name]
            if code not in seen_codes:
                matched.append(code)
                seen_codes.add(code)

    return matched


def name_to_code_direct(stock_name: str) -> str | None:
    """直接通过股票名称查词典（精确匹配）

    用于 xueqiu-hotstock 这类 title 就是股票名的场景。
    如果精确匹配失败，尝试模糊匹配。

    Args:
        stock_name: 股票名称（可能是全名或别名）

    Returns:
        股票代码，未找到返回 None
    """
    _ensure_loaded()
    return _COMBINED_DICT.get(stock_name)


def link_news_to_stocks(
    news_df: pd.DataFrame, source_id_col: str | None = None
) -> pd.DataFrame:
    """给新闻数据标注命中的股票

    输入 DataFrame 需包含列: id, title, ...
    如果包含 source_id 列或传入 source_id_col，对 xueqiu-hotstock 做特殊处理。

    输出新增列:
        symbols: List[str]  匹配到的股票代码列表
        symbol_str: str      逗号分隔的股票代码字符串

    Args:
        news_df: 新闻 DataFrame
        source_id_col: 指定 source_id 列名（如果不存在则自动检测）

    Returns:
        新增两列后的 DataFrame
    """
    df = news_df.copy()

    # 自动检测 source_id 列
    src_col = source_id_col or ("source_id" if "source_id" in df.columns else None)

    symbols_list: list[list[str]] = []
    for _idx, row in df.iterrows():
        title = row.get("title", "")
        if not title or pd.isna(title):
            symbols_list.append([])
            continue

        # xueqiu-hotstock 特殊处理：title 就是股票名
        is_xueqiu = False
        if src_col and src_col in row:
            is_xueqiu = str(row[src_col]) == "xueqiu-hotstock"

        if is_xueqiu:
            code = name_to_code_direct(str(title).strip())
            symbols_list.append([code] if code else [])
        else:
            symbols_list.append(stock_name_to_code(str(title)))

    df["symbols"] = symbols_list
    df["symbol_str"] = df["symbols"].apply(
        lambda codes: ",".join(codes) if codes else ""
    )

    return df


# ── 直接运行测试 ─────────────────────────────────────────────────
if __name__ == "__main__":
    _ensure_loaded()
    unique_codes = set(_COMBINED_DICT.values())
    print(f"词典条目总数（含别名+API+Parquet）: {len(_COMBINED_DICT)}")
    print(f"唯一股票代码数: {len(unique_codes)}")
    print()

    # 模拟真实新闻标题测试
    test_titles = [
        "贵州茅台业绩超预期，股价创历史新高",
        "宁德时代与特斯拉签订供货协议",
        "药明康德业绩快报：2024年净利润同比增长25%",
        "中国平安、招商银行领涨金融板块",
        "比亚迪第500万辆新能源汽车下线",
        "隆基绿能：光伏行业供需格局有望改善",
        "寒武纪发布新一代AI芯片",
        "东方财富：市场交投活跃，经纪业务受益",
        "北方华创：半导体设备订单饱满",
        "恒瑞医药：创新药临床试验取得重要进展",
        "三一重工、中联重科机械板块走强",
        "中国中免：离岛免税销售持续回暖",
        "万科A：房地产市场企稳回升",
        "牧原股份：猪周期拐点已至",
        "紫金矿业：铜金价格双涨",
    ]

    print(f"{'标题':<50} {'匹配代码':<30}")
    print("-" * 80)
    for t in test_titles:
        codes = stock_name_to_code(t)
        print(f"{t:<50} {','.join(codes):<30}")
