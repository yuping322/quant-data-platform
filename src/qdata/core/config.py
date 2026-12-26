"""核心配置 - 全局共享的基础配置

只保留被多处引用的基础配置。
各业务模块（factor_compute, data_download, signals, risk, factors）的参数在各自模块中管理。

配置分类:
- 路径与存储: 项目路径、缓存目录
- 交易日历: 年/月/季交易日数
- 指数与标的: 默认指数、默认股票、指数映射
- 数据源: 默认数据源、复权类型、行业分类级别

环境变量自动注入:
    所有配置项自动从环境变量读取，前缀为 ANALYSIS_
    例如: ANALYSIS_DATA_CACHE_MAX_ITEMS=500
         ANALYSIS_LOG_LEVEL=DEBUG
         ANALYSIS_DUCKDB_THREADS=8

路径配置（打包安装后必读）:
    PROJECT_ROOT 及其派生路径（CACHE_DIR/LOG_DIR/OUTPUT_DIR 等）的解析顺序：
    1. 环境变量 ANALYSIS_HOME 显式指定（打包安装场景下应设置此项，
       否则数据/日志/输出会写到本仓库源码目录之外的位置）
    2. 源码 checkout（本文件上溯 3 层含本仓库 pyproject.toml）——开发环境自动识别
    3. 都不满足（已安装到 site-packages 且未设 ANALYSIS_HOME）：回退到
       ~/.qdata，绝不写入 site-packages
    .env 文件查找：ANALYSIS_ENV_FILE 显式指定 > 从当前工作目录向上查找 .env
"""

from __future__ import annotations

import os
from pathlib import Path
from typing import Any

from dotenv import find_dotenv, load_dotenv

ENV_PREFIX = "ANALYSIS_"  # preserved for migration compatibility
QDATA_ENV_PREFIX = "QDATA_"


def get_env(name: str, default: Any) -> Any:
    """Read QDATA settings, falling back to legacy ANALYSIS settings."""
    return os.getenv(
        f"{QDATA_ENV_PREFIX}{name}",
        os.getenv(f"{ENV_PREFIX}{name}", default),
    )


def _looks_like_repo_root(candidate: Path) -> bool:
    """candidate 是否是 qdata 自己的源码仓库根目录。

    判据：存在 pyproject.toml 且声明 name = "qdata"——只看文件是否存在
    不够，安装到 site-packages 后其上层目录偶然存在别的 pyproject.toml 也会
    误判为仓库根。
    """
    pyproject = candidate / "pyproject.toml"
    if not pyproject.exists():
        return False
    try:
        head = pyproject.read_text(encoding="utf-8")[:2000]
    except OSError:
        return False
    return 'name = "quant-data-platform"' in head


def _resolve_project_root(
    module_file: str | Path | None = None,
    home: Path | None = None,
) -> Path:
    """解析 PROJECT_ROOT。module_file/home 仅供测试注入，正常调用不传。"""
    override = os.getenv(
        f"{QDATA_ENV_PREFIX}HOME", os.getenv(f"{ENV_PREFIX}HOME", "")
    )
    if override:
        return Path(override).expanduser().resolve()
    candidate = Path(module_file if module_file is not None else __file__).resolve()
    for parent in (candidate, *candidate.parents):
        if _looks_like_repo_root(parent):
            return parent
    return (home if home is not None else Path.home()) / ".qdata"


PROJECT_ROOT = _resolve_project_root()

_env_file_override = os.getenv(
    f"{QDATA_ENV_PREFIX}ENV_FILE", os.getenv(f"{ENV_PREFIX}ENV_FILE", "")
)
if _env_file_override:
    load_dotenv(_env_file_override, override=True)
else:
    _found_env_file = find_dotenv(usecwd=True)
    if _found_env_file:
        load_dotenv(_found_env_file, override=True)

# =====================================================================
# 0. 环境配置
# =====================================================================

ENV = get_env("ENV", "prod")
IS_DEV = ENV == "dev"
IS_PROD = ENV == "prod"

# requests 库信任环境变量（代理设置）
# 设置为 false 可绕过系统代理
TRUST_ENV = get_env("TRUST_ENV", "true").lower() == "true"

if not TRUST_ENV:
    for _key in ("http_proxy", "https_proxy", "HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY"):
        os.environ.pop(_key, None)

# =====================================================================
# 1. 路径与存储
# =====================================================================

CACHE_DIR = PROJECT_ROOT / "data_cache"
FACTOR_CACHE_DIR = CACHE_DIR / "factors"
def _resolve_market_data_override() -> str:
    direct = os.getenv("QDATA_MARKET_DATA_DIR", "").strip()
    if direct:
        return direct
    qroot = os.getenv("QDATA_ROOT", "").strip()
    if qroot:
        p = Path(qroot).expanduser()
        md = p / "market_data"
        return str(md if md.is_dir() else p)
    return os.getenv("ANALYSIS_V2_MARKET_DATA_DIR", "").strip()


_MARKET_DATA_OVERRIDE = _resolve_market_data_override()
MARKET_DATA_DIR = (
    Path(_MARKET_DATA_OVERRIDE).expanduser().resolve()
    if _MARKET_DATA_OVERRIDE
    else CACHE_DIR / "market_data"
)
INDEX_DATA_DIR = MARKET_DATA_DIR / "daily" / "index_daily"
FAMILY_MAP_PATH = CACHE_DIR / "config" / "family_map.json"

# Champion registry — single source of truth.
# Used by factors/champion_factors.py (auto-sync on import) and
# cli_commands/research.py::_cmd_champions_sync. Don't duplicate this path.
CHAMPIONS_REGISTRY_PATH = CACHE_DIR / "champions" / "champions_registry.json"

# 外部因子默认导入路径（由 register_external_factors 在模块加载时自动读取）
# 可通过环境变量 ANALYSIS_EXTERNAL_FACTORS_PATH 覆盖
EXTERNAL_FACTORS_DEFAULT_PATH = get_env("EXTERNAL_FACTORS_PATH", "")

# 因子读取优先级：低 → 高，列表中的后续文件覆盖前文件的同名列
# e.g. ["other.parquet", "qlib.parquet", "factors.parquet"]
#      表示 other/qlib 的列被 factors 的同名列覆盖
# 自动包含 FACTOR_CATEGORY_FILE_MAP 中所有文件 + factors.parquet（放在最后，最高优先级）
_FACTOR_BASE_FILE = "factors.parquet"

# 因子写入目标文件名（不含 .parquet 后缀），默认 "factors" 即写入 factors.parquet
FACTOR_WRITE_CATEGORY: str = "factors"

# 因子 category → 输出文件名映射（不含 .parquet）
# 匹配的 category 写入对应文件，不匹配的写入 FACTOR_WRITE_CATEGORY
# 读取时自动加入 FACTOR_READ_ORDER
FACTOR_CATEGORY_FILE_MAP: dict[str, str] = {
    "qlib": "qlib",
    "ai_gen": "other",
    "multi_factor": "other",
    "macro": "macro_factors",
    "northbound": "other",
    "sentiment": "sentiment",
    "synergy": "synergy",
    "strategy_a": "strategy_a",
    "sector": "sector",
}

# NOTE: Standalone scripts (scripts/compute_and_cache_*.py) write directly to
# data_cache/factors/YYYY/YYYY-MM-DD/factors_{category}.parquet,
# while FactorStore.put() writes {category}.parquet.
# The glob fallback in read_multi() covers both naming conventions.


FACTOR_READ_ORDER: list[str] = []


def _update_read_order() -> None:
    global FACTOR_READ_ORDER
    extra = sorted({f"{v}.parquet" for v in FACTOR_CATEGORY_FILE_MAP.values()})
    FACTOR_READ_ORDER = [
        *extra,
        _FACTOR_BASE_FILE,
        "factors_strategy_a.parquet",
        "factors_sector.parquet",
    ]


_update_read_order()

# 日志目录
LOG_DIR = PROJECT_ROOT / "logs"

# 临时文件目录（进程内短期使用）
TMP_DIR = PROJECT_ROOT / "tmp"

# data_cache/temp/ 子目录（实验性/临时输出，禁止硬编码）
TEMP_DIR = CACHE_DIR / "temp"
TEMP_BACKTEST_DIR = TEMP_DIR / "backtest"
TEMP_CALIBRATION_DIR = TEMP_DIR / "calibration"
TEMP_EVALUATION_DIR = TEMP_DIR / "evaluation"
TEMP_REPORTS_DIR = TEMP_DIR / "reports"
TEMP_ML_DIR = TEMP_DIR / "ml"
TEMP_MINING_DIR = TEMP_DIR / "mining"
TEMP_AUDIT_DIR = TEMP_DIR / "audit"
TEMP_PIPELINE_DIR = TEMP_DIR / "pipeline"
TEMP_PLUGINS_RUN_DIR = TEMP_DIR / "plugins_run"  # 真实数据 plugin runner 输出
TEMP_STAGING_DIR = TEMP_DIR / "staging"  # 数据暂存：先下载到此目录，校验通过再移入正式目录

# Sync manifest & webhook（每次 data sync 自动写 manifest，失败可上报 webhook）
SYNC_WEBHOOK_URL = get_env("SYNC_WEBHOOK_URL", "")
# fail | always | never：fail 只在失败时上报；always 每次都上报；never 关闭
SYNC_WEBHOOK_LEVEL = get_env("SYNC_WEBHOOK_LEVEL", "fail")

# 专项分析目录（Bug 19：补全缺失的常量定义）
TEMP_BETA_DIR = TEMP_DIR / "beta"
TEMP_THEME_DIR = TEMP_DIR / "theme"
TEMP_VIZ_DIR = TEMP_DIR / "viz"
TEMP_OPTIMIZATION_DIR = TEMP_DIR / "optimization"
TEMP_ETF_DIR = TEMP_DIR / "etf"
TEMP_LLM_CACHE_DIR = TEMP_DIR / "llm_cache"
TEMP_HSN300_INDUSTRY = TEMP_DIR / "hs300_industry.parquet"

# 市场状态 & 分析
TEMP_MARKET_STATE_DIR = TEMP_DIR / "market_state"
TEMP_MARKET_ANALYSIS_DIR = TEMP_DIR / "market_analysis"

# 因子池扫描 & 聚类
TEMP_FACTOR_POOL_SCAN_DIR = TEMP_DIR / "factor_pool_scan"
TEMP_STOCK_CLUSTERS_DIR = TEMP_DIR / "stock_clusters"


# ML 实验目录（v2/v3 版本）
TEMP_ML_V2_DIR = TEMP_ML_DIR / "v2"
TEMP_ML_V3_DIR = TEMP_ML_DIR / "v3"

# 数据质量与验证
TEMP_QA_DIR = TEMP_DIR / "qa"
TEMP_VALIDATION_DIR = TEMP_DIR / "validation"
TEMP_COMPARE_DIR = TEMP_DIR / "compare"
TEMP_IC_ANALYSIS_DIR = TEMP_DIR / "ic_analysis"

# 因子回测与评估
TEMP_FACTOR_VERIFICATION_DIR = TEMP_DIR / "factor_verification"
TEMP_FACTORS_2020_2024_DIR = TEMP_DIR / "factors_2020_2024"
TEMP_WALK_FORWARD_DIR = TEMP_DIR / "walk_forward"

# ML 实验目录
TEMP_ML_ENSEMBLE_DIR = TEMP_DIR / "ml_ensemble"
TEMP_ML_FACTOR_DAILY_DIR = TEMP_DIR / "ml_factor_daily"
TEMP_ML_V2_RESEARCH_DIR = TEMP_ML_V2_DIR / "research"
TEMP_ML_V2_RULE_SEARCH_DIR = TEMP_ML_V2_DIR / "rule_search"

# 因子组合配置
TEMP_PROFILES_DIR = TEMP_DIR / "profiles"

# 稳定数据目录（正式数据）
ML_DATA_DIR = CACHE_DIR / "ml_data"
ML_MODELS_DIR = CACHE_DIR / "ml_models"

# 因子面板缓存（ml/platform/data/panel_loader.py 使用；alpha_lab 管道
# 已退役，此目录名保留是为了不破坏磁盘上已有的缓存路径）
TEMP_ALPHA_LAB_DIR = TEMP_DIR / "alpha_lab"
TEMP_ALPHA_LAB_CACHE_DIR = TEMP_ALPHA_LAB_DIR / "cache"

# factors_all 路径（273列商业因子 CSV）
ML_FACTORS_ALL_DIR = ML_DATA_DIR / "factors_all"
CALIBRATION_DIR = CACHE_DIR / "calibration"

# ── 主题验证系统 ──
CONSENSUS_SNAPSHOT_DIR = CACHE_DIR / "consensus_snapshots"
THEME_DATA_DIR = CACHE_DIR / "themes"
JUDGMENT_LOG_PATH = CACHE_DIR / "judgment_log.duckdb"

# 信号账本（paper trading 触发记录 + 事后归因，见 attribution/signal_ledger.py）
SIGNAL_LEDGER_PATH = CACHE_DIR / "signal_ledger.duckdb"


# 通用输出目录
OUTPUT_DIR = PROJECT_ROOT / "output"
# EVALUATION_DIR removed — use TEMP_EVALUATION_DIR instead (Bug 19)

# 全量股票列表
ALL_SYMBOLS_FILE = Path(
    get_env("ALL_SYMBOLS_FILE", str(Path(__file__).with_name("all_symbols.txt")))
)

# =====================================================================
# 2. 交易日历
# =====================================================================

TRADING_DAYS_PER_YEAR = 252
TRADING_DAYS_PER_MONTH = 21
TRADING_DAYS_PER_QUARTER = 63

# 时区设置（中国A股市场）
TIMEZONE = "Asia/Shanghai"

# =====================================================================
# 3. 指数与标的
# =====================================================================

# 默认基准指数（沪深300）
DEFAULT_BENCHMARK_INDEX = "000300.SH"

# 主要指数列表
INDICES = [
    "000300.SH",  # 沪深300
    "000016.SH",  # 上证50
    "000905.SH",  # 中证500
    "000852.SH",  # 中证1000
    "399006.SZ",  # 创业板指
    "000001.SH",  # 上证指数
    "399001.SZ",  # 深证成指
    "000688.SH",  # 科创50
    "399673.SZ",  # 创业板50
    "000906.SH",  # 中证800
    "000985.SH",  # 中证全指
    "000002.SH",  # 上证A指
    "399107.SZ",  # 深证A指
    "399005.SZ",  # 中小板指
    "399101.SZ",  # 中小板综
    "399102.SZ",  # 创业板综
    "399303.SZ",  # 国证2000
]

# 指数代码映射（universe -> index code）
INDEX_MAP = {
    "hs300": "000300.SH",
    "csi500": "000905.SH",
    "csi1000": "000852.SH",
    "zz800": "000906.SH",
    "zzqz": "000985.SH",
    "sz50": "000016.SH",
    "cybz": "399006.SZ",
    "kc50": "000688.SH",
    "cyb50": "399673.SZ",
    "szcz": "399001.SZ",
    "szzs": "000001.SH",
    "cybz_all": "399102.SZ",
    "gz2000": "399303.SZ",
}

# 指数中文名称映射（用于 stock_index_pe_lg / stock_index_pb_lg 等需要中文名的 API）
INDEX_NAME_MAP = {
    "000001": "上证指数",
    "000016": "上证50",
    "000300": "沪深300",
    "000688": "科创50",
    "000852": "中证1000",
    "000905": "中证500",
    "000906": "中证800",
    "000985": "中证全指",
    "399001": "深证成指",
    "399006": "创业板指",
    "399330": "深证100",
    "399005": "中小100",
    "399673": "创业板50",
    "399812": "中证养老",
    "000009": "上证380",
    "000010": "上证180",
    "000015": "红利指数",
    "000002": "上证A指",
    "399107": "深证A指",
    "399101": "中小板综",
    "399102": "创业板综",
    "399303": "国证2000",
}

# 商品期货连续合约配置
# AKShare: futures_hist_em(symbol=aks_code), Tushare: pro.futures_daily(ts_code)
COMMODITY_FUTURES_SYMBOLS: dict[str, dict[str, str]] = {
    # SHFE 上海期货交易所
    "CU": {
        "aks_code": "沪铜主连",
        "name": "沪铜",
        "exchange": "SHFE",
        "ts_code": "CU9999.XSGE",
    },
    "AL": {
        "aks_code": "沪铝主连",
        "name": "沪铝",
        "exchange": "SHFE",
        "ts_code": "AL9999.XSGE",
    },
    "ZN": {
        "aks_code": "沪锌主连",
        "name": "沪锌",
        "exchange": "SHFE",
        "ts_code": "ZN9999.XSGE",
    },
    "PB": {
        "aks_code": "沪铅主连",
        "name": "沪铅",
        "exchange": "SHFE",
        "ts_code": "PB9999.XSGE",
    },
    "NI": {
        "aks_code": "沪镍主连",
        "name": "沪镍",
        "exchange": "SHFE",
        "ts_code": "NI9999.XSGE",
    },
    "SN": {
        "aks_code": "沪锡主连",
        "name": "沪锡",
        "exchange": "SHFE",
        "ts_code": "SN9999.XSGE",
    },
    "AU": {
        "aks_code": "沪金主连",
        "name": "沪金",
        "exchange": "SHFE",
        "ts_code": "AU9999.XSGE",
    },
    "AG": {
        "aks_code": "沪银主连",
        "name": "沪银",
        "exchange": "SHFE",
        "ts_code": "AG9999.XSGE",
    },
    "RB": {
        "aks_code": "螺纹钢主连",
        "name": "螺纹钢",
        "exchange": "SHFE",
        "ts_code": "RB9999.XSGE",
    },
    "HC": {
        "aks_code": "热轧卷板主连",
        "name": "热轧卷板",
        "exchange": "SHFE",
        "ts_code": "HC9999.XSGE",
    },
    "SS": {
        "aks_code": "不锈钢主连",
        "name": "不锈钢",
        "exchange": "SHFE",
        "ts_code": "SS9999.XSGE",
    },
    "BU": {
        "aks_code": "石油沥青主连",
        "name": "沥青",
        "exchange": "SHFE",
        "ts_code": "BU9999.XSGE",
    },
    "RU": {
        "aks_code": "天然橡胶主连",
        "name": "天然橡胶",
        "exchange": "SHFE",
        "ts_code": "RU9999.XSGE",
    },
    # DCE 大连商品交易所
    "I": {
        "aks_code": "铁矿石主连",
        "name": "铁矿石",
        "exchange": "DCE",
        "ts_code": "I9999.XDCE",
    },
    "J": {
        "aks_code": "焦炭主连",
        "name": "焦炭",
        "exchange": "DCE",
        "ts_code": "J9999.XDCE",
    },
    "JM": {
        "aks_code": "焦煤主连",
        "name": "焦煤",
        "exchange": "DCE",
        "ts_code": "JM9999.XDCE",
    },
    "M": {
        "aks_code": "豆粕主连",
        "name": "豆粕",
        "exchange": "DCE",
        "ts_code": "M9999.XDCE",
    },
    "Y": {
        "aks_code": "豆油主连",
        "name": "豆油",
        "exchange": "DCE",
        "ts_code": "Y9999.XDCE",
    },
    "A": {
        "aks_code": "豆一主连",
        "name": "豆一",
        "exchange": "DCE",
        "ts_code": "A9999.XDCE",
    },
    "C": {
        "aks_code": "玉米主连",
        "name": "玉米",
        "exchange": "DCE",
        "ts_code": "C9999.XDCE",
    },
    "P": {
        "aks_code": "棕榈油主连",
        "name": "棕榈油",
        "exchange": "DCE",
        "ts_code": "P9999.XDCE",
    },
    "L": {
        "aks_code": "塑料主连",
        "name": "聚乙烯",
        "exchange": "DCE",
        "ts_code": "L9999.XDCE",
    },
    "PP": {
        "aks_code": "聚丙烯主连",
        "name": "聚丙烯",
        "exchange": "DCE",
        "ts_code": "PP9999.XDCE",
    },
    "V": {
        "aks_code": "PVC主连",
        "name": "PVC",
        "exchange": "DCE",
        "ts_code": "V9999.XDCE",
    },
    "LH": {
        "aks_code": "生猪主连",
        "name": "生猪",
        "exchange": "DCE",
        "ts_code": "LH9999.XDCE",
    },
    # CZCE 郑州商品交易所
    "CF": {
        "aks_code": "棉花主连",
        "name": "棉花",
        "exchange": "CZCE",
        "ts_code": "CF9999.XZCE",
    },
    "SR": {
        "aks_code": "白糖主连",
        "name": "白糖",
        "exchange": "CZCE",
        "ts_code": "SR9999.XZCE",
    },
    "OI": {
        "aks_code": "菜籽油主连",
        "name": "菜籽油",
        "exchange": "CZCE",
        "ts_code": "OI9999.XZCE",
    },
    "RM": {
        "aks_code": "菜籽粕主连",
        "name": "菜籽粕",
        "exchange": "CZCE",
        "ts_code": "RM9999.XZCE",
    },
    "TA": {
        "aks_code": "PTA主连",
        "name": "PTA",
        "exchange": "CZCE",
        "ts_code": "TA9999.XZCE",
    },
    "MA": {
        "aks_code": "甲醇主连",
        "name": "甲醇",
        "exchange": "CZCE",
        "ts_code": "MA9999.XZCE",
    },
    "FG": {
        "aks_code": "玻璃主连",
        "name": "玻璃",
        "exchange": "CZCE",
        "ts_code": "FG9999.XZCE",
    },
    "SA": {
        "aks_code": "纯碱主连",
        "name": "纯碱",
        "exchange": "CZCE",
        "ts_code": "SA9999.XZCE",
    },
    "UR": {
        "aks_code": "尿素主连",
        "name": "尿素",
        "exchange": "CZCE",
        "ts_code": "UR9999.XZCE",
    },
    "AP": {
        "aks_code": "苹果主连",
        "name": "苹果",
        "exchange": "CZCE",
        "ts_code": "AP9999.XZCE",
    },
    "PF": {
        "aks_code": "短纤主连",
        "name": "短纤",
        "exchange": "CZCE",
        "ts_code": "PF9999.XZCE",
    },
    "PK": {
        "aks_code": "花生主连",
        "name": "花生",
        "exchange": "CZCE",
        "ts_code": "PK9999.XZCE",
    },
    # INE 上海国际能源交易中心
    "SC": {
        "aks_code": "原油主连",
        "name": "原油",
        "exchange": "INE",
        "ts_code": "SC9999.XINE",
    },
    "LU": {
        "aks_code": "低硫燃油主连",
        "name": "低硫燃油",
        "exchange": "INE",
        "ts_code": "LU9999.XINE",
    },
    "NR": {
        "aks_code": "20号胶主连",
        "name": "20号胶",
        "exchange": "INE",
        "ts_code": "NR9999.XINE",
    },
    "BC": {
        "aks_code": "国际铜主连",
        "name": "国际铜",
        "exchange": "INE",
        "ts_code": "BC9999.XINE",
    },
}

# AKShare 可用的商品期货代码列表（futures_hist_em symbol 参数）
COMMODITY_FUTURES_AKS_CODES: list[str] = [
    v["aks_code"] for v in COMMODITY_FUTURES_SYMBOLS.values()
]

# Tushare 可用的商品期货 ts_code 列表
COMMODITY_FUTURES_TS_CODES: list[str] = [
    v["ts_code"] for v in COMMODITY_FUTURES_SYMBOLS.values()
]

# =====================================================================
# 4. 数据源
# =====================================================================

# 默认数据源: "akshare" | "eastmoney" | "baostock" | "tushare" | "efinance" | "jk2bt" | "lixinger" | "joinquant" | "storage" | "session" | "auto"
DEFAULT_DATA_SOURCE = get_env("DEFAULT_DATA_SOURCE", "storage")

# 默认复权类型
DEFAULT_ADJUST_TYPE = "qfq"

# 默认行业分类级别
DEFAULT_INDUSTRY_LEVEL = "sw_l1"

# Tushare Pro API Token (仅在 DEFAULT_DATA_SOURCE="tushare" 时需要)
TUSHARE_TOKEN = get_env("TUSHARE_TOKEN", "")

# =====================================================================
# 5. API 配置
# =====================================================================

# API 超时配置（秒）
API_CONNECT_TIMEOUT = int(get_env("API_CONNECT_TIMEOUT", "10"))
API_READ_TIMEOUT = int(get_env("API_READ_TIMEOUT", "30"))
API_REQUEST_TIMEOUT = int(get_env("API_REQUEST_TIMEOUT", "15"))

# API 重试配置
API_RETRY_MAX_ATTEMPTS = int(get_env("API_RETRY_MAX_ATTEMPTS", "3"))
API_RETRY_DELAY = float(get_env("API_RETRY_DELAY", "1.0"))

# API 速率限制（秒）
API_RATE_LIMIT_DELAY = float(get_env("API_RATE_LIMIT_DELAY", "0.1"))

# API 批次大小
API_BATCH_SIZE = int(get_env("API_BATCH_SIZE", "50"))

# =====================================================================
# 6. DuckDB 配置
# =====================================================================

DUCKDB_THREADS = int(get_env("DUCKDB_THREADS", "4"))
DUCKDB_MEMORY = get_env("DUCKDB_MEMORY", "1GB")
DUCKDB_DATABASE_MODE = get_env("DUCKDB_DATABASE_MODE", ":memory:")

# =====================================================================
# 7. 文件锁配置
# =====================================================================

FILE_LOCK_TIMEOUT = float(get_env("FILE_LOCK_TIMEOUT", "120.0"))
MERGE_LOCK_TIMEOUT = float(get_env("MERGE_LOCK_TIMEOUT", "180.0"))

# =====================================================================
# 8. 缓存配置
# =====================================================================

DATA_CACHE_MAX_ITEMS = int(get_env("DATA_CACHE_MAX_ITEMS", "2000"))
DATA_CACHE_TTL_SECONDS = int(get_env("DATA_CACHE_TTL_SECONDS", "7200"))

# =====================================================================
# 9. 日志配置
# =====================================================================

LOG_LEVEL = get_env("LOG_LEVEL", "INFO")
LOG_FORMAT = "%(asctime)s [%(levelname)s] %(name)s: %(message)s"
LOG_DATE_FORMAT = "%Y-%m-%d %H:%M:%S"
LOG_TO_CONSOLE = True
LOG_TO_FILE = get_env("LOG_TO_FILE", "false").lower() == "true"
LOG_MAX_BYTES = 10 * 1024 * 1024
LOG_BACKUP_COUNT = 5

# =====================================================================
# 10. Feature Flags
# =====================================================================

# Winsorize 是否在 Standardize 之前执行
WINSORIZE_FIRST = True

# Qlib 支持（Python < 3.13）
import sys

QLIB_ENABLED = (
    sys.version_info < (3, 13) and get_env("QLIB_ENABLED", "true").lower() == "true"
)

# =====================================================================
# 11. 商业数据源配置 (jk2bt)
# =====================================================================

JK2BT_API_KEY = get_env("JK2BT_API_KEY", "")
JK2BT_DATA_LICENSE = get_env("JK2BT_DATA_LICENSE", "")

# =====================================================================
# 11b. JoinQuant (聚宽) 数据源配置
# =====================================================================

JOINQUANT_USERNAME = get_env("JOINQUANT_USERNAME", "")
JOINQUANT_PASSWORD = get_env("JOINQUANT_PASSWORD", "")

# =====================================================================
# 11c. 理杏仁数据源配置 (lixinger)
# =====================================================================

LIXINGER_TOKEN = get_env("LIXINGER_TOKEN", "")

# AI-Gen 插件因子输出目录
# 环境变量: ANALYSIS_AI_GEN_DIR
# 默认: (回退: 空字符串)
AI_GEN_OUTPUT_DIR = get_env("AI_GEN_DIR", "")

# =====================================================================
# 11c. Tushare 数据源配置
# =====================================================================

# =====================================================================
# 11d. TickFlow 数据源配置
# =====================================================================

TICKFLOW_API_KEY = get_env("TICKFLOW_API_KEY", "")

# =====================================================================
# 11e. Mootdx (通达信) 数据源配置
# =====================================================================

# 是否启用自动最优服务器探测
MOOTDX_BESTIP = get_env("MOOTDX_BESTIP", "true").lower() == "true"
# 连接超时（秒）
MOOTDX_TIMEOUT = int(get_env("MOOTDX_TIMEOUT", "15"))

# =====================================================================
# 12. Daily Job 配置
# =====================================================================

# 因子计算回溯天数（交易日）
LOOKBACK_DAYS = 250

# 因子计算数据预拉余量（warmup margin，用于滚动窗口的额外数据天数）
WARMUP_MARGIN = 50

# 因子计算默认数据量（未指定 count 时的默认值）
DEFAULT_COUNT = 300

# 因子 count fallback（count 未指定或为 0 时使用的较大默认值）
FACTOR_FALLBACK_COUNT = 300

# 单次数据获取最大条数限制
MAX_FETCH_COUNT = 10000

MAX_WORKERS = 4

# =====================================================================
# 13. 默认时间配置（统一管理，避免代码中硬编码日期）
# =====================================================================

# 默认最早回溯日期（YYYY-MM-DD），未指定时间时数据最多追溯到该日
DEFAULT_EARLIEST_DATE = get_env("DEFAULT_EARLIEST_DATE", "2024-01-01")

# 同上，YYYYMMDD 格式（用于 akshare / 东方财富等数据源 API）
DEFAULT_EARLIEST_DATE_YMD = get_env("DEFAULT_EARLIEST_DATE_YMD", "20240101")

# 因子重算默认起始日期
DEFAULT_RECOMPUTE_START = get_env("DEFAULT_RECOMPUTE_START", "2022-06-01")

# 因子重算默认结束日期
DEFAULT_RECOMPUTE_END = get_env("DEFAULT_RECOMPUTE_END", "2026-05-04")

# 默认回测结束日期
DEFAULT_BACKTEST_END = get_env("DEFAULT_BACKTEST_END", "2025-12-31")

# 默认因子池/研究评估起止日期
DEFAULT_POOL_START = get_env("DEFAULT_POOL_START", "2025-05-01")
DEFAULT_POOL_END = get_env("DEFAULT_POOL_END", "2026-04-30")

# 默认测试股票列表（用于子Agent并行计算）
DEFAULT_TEST_STOCKS = [
    "002001.SZ",
    "002003.SZ",
    "002004.SZ",
    "002006.SZ",
    "002007.SZ",
    "002008.SZ",
    "002009.SZ",
    "002010.SZ",
    "002011.SZ",
    "002012.SZ",
]

# 默认因子校验/审计日期（通常是最近交易日）
DEFAULT_VERIFY_DATE = get_env("DEFAULT_VERIFY_DATE", "2026-04-29")

# 默认回看起始日期（用于 compare/lookback 场景）
DEFAULT_LOOKBACK_DATE = get_env("DEFAULT_LOOKBACK_DATE", "2025-06-01")

# 默认批量回填起止日期
DEFAULT_BATCH_BACKFILL_START = get_env("DEFAULT_BATCH_BACKFILL_START", "2026-02-08")
DEFAULT_BATCH_BACKFILL_END = get_env("DEFAULT_BATCH_BACKFILL_END", "2026-05-08")

# 基金持仓默认年份
DEFAULT_FUND_PORTFOLIO_YEAR = get_env("DEFAULT_FUND_PORTFOLIO_YEAR", "2024")

# 计算目标日期（如 run_all.py 等入口脚本用到的默认日期）
DEFAULT_COMPUTE_DATE = get_env("DEFAULT_COMPUTE_DATE", "2024-06-03")

# =====================================================================
# 导出列表
# =====================================================================

# =====================================================================
# 14. 因子家族配置
# =====================================================================

FACTOR_FAMILY_MAP: dict[str, list[str]] = {
    "basics": [
        "administration_expense_ttm",
        "asset_impairment_loss_ttm",
        "financial_expense_ttm",
        "financial_assets",
        "financial_liability",
        "goods_sale_and_service_render_cash_ttm",
        "goods_service_cash_to_operating_revenue_ttm",
        "gross_profit_ttm",
        "market_cap",
        "net_debt",
        "net_finance_cash_flow_ttm",
        "net_invest_cash_flow_ttm",
        "net_non_operating_income_to_total_profit",
        "net_operate_cash_flow_ttm",
        "net_profit_ttm",
        "non_operating_net_profit_ttm",
        "non_recurring_gain_loss",
        "np_parent_company_owners_ttm",
        "operating_assets",
        "operating_cost_ttm",
        "operating_liability",
        "operating_profit_ttm",
        "operating_revenue_ttm",
        "retained_earnings",
        "sale_expense_ttm",
        "total_operating_cost_ttm",
        "total_operating_revenue_ttm",
        "total_profit_ttm",
        "value_change_profit_ttm",
        "EBIT",
        "EBITDA",
        "circulating_market_cap",
        "net_working_capital",
        "invest_income_associates_to_total_profit",
        "net_interest_expense",
        "operating_profit_per_share_ttm",
        "operating_revenue_per_share_ttm",
    ],
    "emotion": [
        "AR",
        "BR",
        "ARBR",
        "DAVOL5",
        "DAVOL10",
        "DAVOL20",
        "MFI14",
        "TVMA6",
        "TVMA20",
        "TVSTD6",
        "TVSTD20",
        "VDEA",
        "VDIFF",
        "VEMA5",
        "VEMA10",
        "VEMA12",
        "VEMA26",
        "VMACD",
        "VOL5",
        "VOL10",
        "VOL20",
        "VOL60",
        "VOL120",
        "VOL240",
        "VOSC",
        "VR",
        "VROC6",
        "VROC12",
        "VSTD10",
        "VSTD20",
        "WVAD",
        "MAWVAD",
        "bear_power",
        "bull_power",
        "money_flow_20",
        "turnover_volatility",
    ],
    "growth": [
        "earnings_growth",
        "net_asset_growth_rate",
        "net_operate_cashflow_growth_rate",
        "net_profit_growth_rate",
        "np_parent_company_owners_growth_rate",
        "operating_profit_growth_rate",
        "operating_revenue_growth_rate",
        "sales_growth",
        "total_asset_growth_rate",
    ],
    "momentum": [
        "BIAS5",
        "BIAS10",
        "BIAS20",
        "BIAS60",
        "CCI10",
        "CCI15",
        "CCI20",
        "CCI88",
        "CR20",
        "MASS",
        "PLRC6",
        "PLRC12",
        "PLRC24",
        "Price1M",
        "Price3M",
        "Price1Y",
        "PSY",
        "ROC6",
        "ROC12",
        "ROC20",
        "ROC60",
        "ROC120",
        "Rank1M",
        "TRIX5",
        "TRIX10",
        "Volume1M",
        "cumulative_range",
        "fifty_two_week_close_rank",
        "momentum",
        "relative_strength",
        "single_day_VPT",
        "single_day_VPT_6",
        "single_day_VPT_12",
        "long_term_predicted_earnings_growth",
    ],
    "pershare": [
        "capital_reserve_fund_per_share",
        "cash_and_equivalents_per_share",
        "cashflow_per_share_ttm",
        "eps_ttm",
        "net_asset_per_share",
        "net_operate_cash_flow_per_share",
        "operating_profit_per_share",
        "operating_revenue_per_share",
        "retained_earnings_per_share",
        "retained_profit_per_share",
        "surplus_reserve_fund_per_share",
        "total_operating_revenue_per_share",
        "total_operating_revenue_per_share_ttm",
        "short_term_predicted_earnings_growth",
        "total_profit_growth_rate",
    ],
    "quality": [
        "ACCA",
        "DEGM",
        "DEGM_8y",
        "DSRI",
        "GMI",
        "LVGI",
        "MLEV",
        "SGAI",
        "SGI",
        "account_receivable_turnover_days",
        "account_receivable_turnover_rate",
        "accounts_payable_turnover_days",
        "accounts_payable_turnover_rate",
        "adjusted_profit_to_total_profit",
        "admin_expense_rate",
        "asset_turnover_ttm",
        "book_leverage",
        "cash_rate_of_sales",
        "cash_to_current_liability",
        "cfo_to_ev",
        "current_asset_turnover_rate",
        "current_ratio",
        "debt_to_asset_ratio",
        "debt_to_assets",
        "debt_to_equity_ratio",
        "debt_to_tangible_equity_ratio",
        "equity_to_asset_ratio",
        "equity_to_fixed_asset_ratio",
        "equity_turnover_rate",
        "financial_expense_rate",
        "fixed_asset_ratio",
        "fixed_assets_turnover_rate",
        "gross_income_ratio",
        "intangible_asset_ratio",
        "inventory_turnover_days",
        "inventory_turnover_rate",
        "long_debt_to_asset_ratio",
        "long_debt_to_working_capital_ratio",
        "long_term_debt_to_asset_ratio",
        "market_leverage",
        "net_operating_cash_flow_coverage",
        "net_operate_cash_flow_to_asset",
        "net_operate_cash_flow_to_net_debt",
        "net_operate_cash_flow_to_operate_income",
        "net_operate_cash_flow_to_total_current_liability",
        "net_operate_cash_flow_to_total_liability",
        "net_profit_ratio",
        "net_profit_to_total_operate_revenue_ttm",
        "non_current_asset_ratio",
        "operating_cost_to_operating_revenue_ratio",
        "operating_profit_ratio",
        "operating_profit_to_operating_revenue",
        "operating_profit_to_total_profit",
        "operating_tax_to_operating_revenue_ratio_ttm",
        "PEG",
        "profit_margin_ttm",
        "quick_ratio",
        "rnoa_ttm",
        "roa_parent_ttm",
        "roa_ttm",
        "roa_ttm_8y",
        "roe_ttm",
        "roe_ttm_ni",
        "roe_ttm_8y",
        "roic_operating_ttm",
        "roic_ttm",
        "ROAEBITTTM",
        "sale_expense_to_operating_revenue",
        "super_quick_ratio",
        "total_asset_turnover_rate",
        "total_profit_to_cost_ratio",
        "financing_cash_growth_rate",
        "margin_stability",
        "maximum_margin",
    ],
    "risk": [
        "ATR6",
        "ATR14",
        "Kurtosis20",
        "Kurtosis60",
        "Kurtosis120",
        "Skewness20",
        "Skewness60",
        "Skewness120",
        "Variance20",
        "Variance60",
        "Variance120",
        "historical_sigma",
    ],
    "style": [
        "average_share_turnover_annual",
        "average_share_turnover_quarterly",
        "beta",
        "book_to_price_ratio",
        "cash_earnings_to_price_ratio",
        "cash_flow_to_price_ratio",
        "cube_of_size",
        "cube_of_size_barra",
        "daily_standard_deviation",
        "earnings_to_price_ratio",
        "earnings_yield",
        "growth",
        "leverage",
        "liquidity",
        "natural_log_of_market_cap",
        "non_linear_size",
        "non_linear_size_cs",
        "predicted_earnings_to_price_ratio",
        "price_no_fq",
        "beta_raw",
        "residual_volatility",
        "sales_to_price_ratio",
        "share_turnover_monthly",
        "size",
        "sharpe_ratio_20",
        "sharpe_ratio_60",
        "sharpe_ratio_120",
        "interest_carry_current_liability",
        "interest_free_current_liability",
        "OperateNetIncome",
        "OperatingCycle",
    ],
    "technical": [
        "BBIC",
        "EMAC10",
        "EMAC12",
        "EMAC20",
        "EMAC26",
        "EMAC120",
        "EMA5",
        "MAC5",
        "MAC10",
        "MAC20",
        "MAC60",
        "MAC120",
        "MACDC",
        "arron_down_25",
        "arron_up_25",
        "boll_down",
        "boll_up",
    ],
    "ai_gen": [
        "ai_val_upside_pct",
        "ai_val_confidence",
        "ai_reg_state_id",
        "ai_reg_confidence",
        "ai_reg_liquidity_prob",
        "ai_reg_earnings_prob",
        "ai_reg_riskoff_prob",
        "ai_reg_policy_prob",
        "ai_reg_shock_prob",
        "ai_earn_surprise",
        "ai_earn_undertraded",
        "ai_earn_continuation",
        "ai_earn_grade_id",
        "ai_foren_fragility",
        "ai_foren_band_id",
        "ai_foren_fq",
        "ai_foren_gv",
        "ai_foren_receivables_risk",
        "ai_foren_ocf_risk",
        "ai_foren_goodwill_risk",
        "ai_foren_pledge_risk",
        "ai_flow_quality",
        "ai_flow_regime_id",
        "ai_flow_source_quality",
        "ai_flow_stability",
        "ai_flow_structure_health",
        "ai_flow_crowding_risk",
        "ai_flow_fragility_risk",
    ],
}


def get_all_factors() -> list[str]:
    """获取所有因子列表（去重）。"""
    return list(dict.fromkeys(f for fs in FACTOR_FAMILY_MAP.values() for f in fs))


def get_factors_by_family(family: str) -> list[str]:
    """获取指定家族的因子列表。"""
    return FACTOR_FAMILY_MAP.get(family, [])


def get_family_names() -> list[str]:
    """获取所有因子家族名称。"""
    return list(FACTOR_FAMILY_MAP.keys())


__all__ = [
    # 环境
    "ENV",
    "IS_DEV",
    "IS_PROD",
    # 路径
    "PROJECT_ROOT",
    "CACHE_DIR",
    "FACTOR_CACHE_DIR",
    "MARKET_DATA_DIR",
    "ML_DATA_DIR",
    "ML_MODELS_DIR",
    "CALIBRATION_DIR",
    "LOG_DIR",
    "TMP_DIR",
    "TEMP_DIR",
    "TEMP_BACKTEST_DIR",
    "TEMP_CALIBRATION_DIR",
    "TEMP_EVALUATION_DIR",
    "TEMP_REPORTS_DIR",
    "TEMP_ML_DIR",
    "TEMP_MINING_DIR",
    "TEMP_AUDIT_DIR",
    "TEMP_PIPELINE_DIR",
    "TEMP_STAGING_DIR",
    "SYNC_WEBHOOK_URL",
    "SYNC_WEBHOOK_LEVEL",
    "TEMP_ML_V2_DIR",
    "TEMP_ML_V3_DIR",
    "TEMP_ML_V2_RESEARCH_DIR",
    "TEMP_ML_V2_RULE_SEARCH_DIR",
    "TEMP_QA_DIR",
    "TEMP_VALIDATION_DIR",
    "TEMP_COMPARE_DIR",
    "TEMP_IC_ANALYSIS_DIR",
    "TEMP_FACTOR_VERIFICATION_DIR",
    "TEMP_FACTORS_2020_2024_DIR",
    "TEMP_WALK_FORWARD_DIR",
    "TEMP_ML_ENSEMBLE_DIR",
    "TEMP_ML_FACTOR_DAILY_DIR",
    "TEMP_PROFILES_DIR",
    "TEMP_ALPHA_LAB_DIR",
    "TEMP_ALPHA_LAB_CACHE_DIR",
    "ML_FACTORS_ALL_DIR",
    "OUTPUT_DIR",
    "TEMP_BETA_DIR",
    "TEMP_THEME_DIR",
    "TEMP_VIZ_DIR",
    "TEMP_OPTIMIZATION_DIR",
    "TEMP_ETF_DIR",
    "TEMP_LLM_CACHE_DIR",
    "TEMP_MARKET_STATE_DIR",
    "TEMP_MARKET_ANALYSIS_DIR",
    "TEMP_VALIDATION_DIR",
    "TEMP_QA_DIR",
    "TEMP_FACTOR_POOL_SCAN_DIR",
    "TEMP_STOCK_CLUSTERS_DIR",
    "CONSENSUS_SNAPSHOT_DIR",
    "THEME_DATA_DIR",
    "JUDGMENT_LOG_PATH",
    "SIGNAL_LEDGER_PATH",
    "ALL_SYMBOLS_FILE",
    # 交易日历
    "TRADING_DAYS_PER_YEAR",
    "TRADING_DAYS_PER_MONTH",
    "TRADING_DAYS_PER_QUARTER",
    "TIMEZONE",
    # 指数与标的
    "COMMODITY_FUTURES_AKS_CODES",
    "COMMODITY_FUTURES_SYMBOLS",
    "COMMODITY_FUTURES_TS_CODES",
    "DEFAULT_BENCHMARK_INDEX",
    "INDICES",
    "INDEX_MAP",
    "INDEX_NAME_MAP",
    # 数据源
    "DEFAULT_DATA_SOURCE",
    "DEFAULT_ADJUST_TYPE",
    "DEFAULT_INDUSTRY_LEVEL",
    "TUSHARE_TOKEN",
    # API 配置
    "API_CONNECT_TIMEOUT",
    "API_READ_TIMEOUT",
    "API_REQUEST_TIMEOUT",
    "API_RETRY_MAX_ATTEMPTS",
    "API_RETRY_DELAY",
    "API_RATE_LIMIT_DELAY",
    "API_BATCH_SIZE",
    # DuckDB
    "DUCKDB_THREADS",
    "DUCKDB_MEMORY",
    "DUCKDB_DATABASE_MODE",
    # 文件锁
    "FILE_LOCK_TIMEOUT",
    "MERGE_LOCK_TIMEOUT",
    # 缓存
    "DATA_CACHE_MAX_ITEMS",
    "DATA_CACHE_TTL_SECONDS",
    # 日志
    "LOG_LEVEL",
    "LOG_FORMAT",
    "LOG_DATE_FORMAT",
    "LOG_TO_CONSOLE",
    "LOG_TO_FILE",
    "LOG_MAX_BYTES",
    "LOG_BACKUP_COUNT",
    # Feature Flags
    "WINSORIZE_FIRST",
    "QLIB_ENABLED",
    # 商业数据源
    "JK2BT_API_KEY",
    "JK2BT_DATA_LICENSE",
    "LIXINGER_TOKEN",
    "AI_GEN_OUTPUT_DIR",
    "TICKFLOW_API_KEY",
    # Mootdx
    "MOOTDX_BESTIP",
    "MOOTDX_TIMEOUT",
    # Daily Job
    "LOOKBACK_DAYS",
    "DEFAULT_COUNT",
    "FACTOR_FALLBACK_COUNT",
    "MAX_FETCH_COUNT",
    "MAX_WORKERS",
    # 默认时间
    "DEFAULT_EARLIEST_DATE",
    "DEFAULT_EARLIEST_DATE_YMD",
    "DEFAULT_RECOMPUTE_START",
    "DEFAULT_RECOMPUTE_END",
    "DEFAULT_BACKTEST_END",
    "DEFAULT_POOL_START",
    "DEFAULT_POOL_END",
    "DEFAULT_VERIFY_DATE",
    "DEFAULT_LOOKBACK_DATE",
    "DEFAULT_BATCH_BACKFILL_START",
    "DEFAULT_BATCH_BACKFILL_END",
    "DEFAULT_FUND_PORTFOLIO_YEAR",
    "DEFAULT_COMPUTE_DATE",
    # 因子家族
    "FACTOR_FAMILY_MAP",
    "get_all_factors",
    "get_factors_by_family",
    "get_family_names",
    # 因子存储
    "FACTOR_READ_ORDER",
    "FACTOR_WRITE_CATEGORY",
    "FACTOR_CATEGORY_FILE_MAP",
]

# ── 主题缓存目录 ──────────────────────────────────────────────────
THEME_CACHE_DIR = CACHE_DIR / "theme"
