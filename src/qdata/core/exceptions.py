"""Analysis V2 共享异常基类"""


class AnalysisV2Error(Exception):
    """所有 qdata 自定义异常的基类"""


class DataSourceError(AnalysisV2Error):
    """数据源错误"""


class DataSourceUnavailableError(DataSourceError):
    """数据源不可用"""


class FactorError(AnalysisV2Error):
    """因子计算错误"""


class CacheError(AnalysisV2Error):
    """缓存错误"""


class LockTimeoutError(CacheError):
    """文件锁超时"""
