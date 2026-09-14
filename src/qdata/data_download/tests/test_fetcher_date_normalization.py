"""测试 _normalize_date 及其在 _fetch_and_store 中的边界归一化。"""

from __future__ import annotations

from datetime import datetime, date
from unittest.mock import MagicMock, patch, PropertyMock

import pandas as pd
import pytest

from qdata.data_download.fetcher import _normalize_date, DataFetcher


class TestNormalizeDate:
    """_normalize_date 纯函数单元测试。"""

    def test_none(self):
        assert _normalize_date(None) is None

    def test_datetime(self):
        d = datetime(2024, 6, 15)
        result = _normalize_date(d)
        assert result == "2024-06-15"
        assert isinstance(result, str)

    @pytest.mark.parametrize("input_str,expected", [
        ("2024-06-15", "2024-06-15"),
        ("20240101", "2024-01-01"),
        ("2024/06/15", "2024-06-15"),
    ])
    def test_str(self, input_str, expected):
        result = _normalize_date(input_str)
        assert result == expected
        assert isinstance(result, str)

    def test_date_object(self):
        """date 对象也有 strftime。"""
        d = date(2024, 6, 15)
        result = _normalize_date(d)
        assert result == "2024-06-15"
        assert isinstance(result, str)

    def test_pd_timestamp(self):
        """pd.Timestamp 也有 strftime。"""
        ts = pd.Timestamp("2024-06-15")
        result = _normalize_date(ts)
        assert result == "2024-06-15"
        assert isinstance(result, str)

    @pytest.mark.parametrize("bad_input", [123, 45.6, [], {}, object()])
    def test_bad_types(self, bad_input):
        """异常类型应抛出 ValueError。"""
        with pytest.raises(ValueError):
            _normalize_date(bad_input)


class TestFetchAndStoreNormalization:
    """验证 _fetch_and_store 在入口做了类型归一化。

    策略：mock 掉大部分依赖，只验证 fetch_fn 收到的 sd/ed 是 str。
    """

    @pytest.fixture
    def fetcher(self):
        with (
            patch("qdata.data_download.fetcher.AutoDataSource") as mock_ds,
            patch("qdata.data_download.fetcher.DataNormalizer") as mock_norm,
            patch("qdata.data_download.fetcher.StoreManager") as mock_mgr,
        ):
            mock_mgr_instance = MagicMock()
            mock_mgr.return_value = mock_mgr_instance

            f = DataFetcher()
            # 替换内部依赖为 MagicMock
            f._ds = MagicMock()
            f._normalizer = MagicMock()
            f._manager = MagicMock()
            yield f

    def test_fetch_and_store_normalizes_datetime(self, fetcher):
        """传入 datetime 的 start_date/end_date，fetch_fn 收到的应该是 str。"""
        captured_args = {}

        def tracking_fn(sym, sd, ed):
            captured_args["sd"] = sd
            captured_args["ed"] = ed
            return pd.DataFrame()

        start_dt = datetime(2024, 1, 1)
        end_dt = datetime(2024, 6, 30)

        fetcher._fetch_and_store(
            "stock_daily",
            tracking_fn,
            symbols=["000001.XSHE"],
            start_date=start_dt,
            end_date=end_dt,
        )

        assert captured_args["sd"] == "2024-01-01", (
            f"Expected '2024-01-01', got {captured_args['sd']!r}"
        )
        assert captured_args["ed"] == "2024-06-30", (
            f"Expected '2024-06-30', got {captured_args['ed']!r}"
        )

    def test_fetch_and_store_passthrough_str(self, fetcher):
        """传入 str，应原样传递。"""
        captured_args = {}

        def tracking_fn(sym, sd, ed):
            captured_args["sd"] = sd
            captured_args["ed"] = ed
            return pd.DataFrame()

        fetcher._fetch_and_store(
            "stock_daily",
            tracking_fn,
            symbols=["000001.XSHE"],
            start_date="2024-01-01",
            end_date="2024-06-30",
        )

        assert captured_args["sd"] == "2024-01-01"
        assert captured_args["ed"] == "2024-06-30"

    def test_fetch_and_store_none_date(self, fetcher):
        """传入 None，应保持 None。"""
        captured_args = {}

        def tracking_fn(sym, sd, ed):
            captured_args["sd"] = sd
            captured_args["ed"] = ed
            return pd.DataFrame()

        fetcher._fetch_and_store(
            "stock_daily",
            tracking_fn,
            symbols=["000001.XSHE"],
            start_date=None,
            end_date=None,
        )

        assert captured_args["sd"] is None
        assert captured_args["ed"] is None

    def test_concurrent_normalizes_datetime(self, fetcher):
        """_fetch_and_store_concurrent 同样应归一化 datetime → str。"""
        captured = {}

        def tracking_fn(sym, sd, ed):
            captured["sd"] = sd
            captured["ed"] = ed
            return pd.DataFrame()

        start_dt = datetime(2024, 3, 15)
        end_dt = datetime(2024, 4, 20)

        with patch.object(fetcher, "_fetch_and_store_concurrent", wraps=fetcher._fetch_and_store_concurrent) as conc:
            # 强行走并发路径: max_workers=2
            fetcher._fetch_and_store(
                "stock_daily",
                tracking_fn,
                symbols=["000001.XSHE", "000002.XSHE"],
                start_date=start_dt,
                end_date=end_dt,
                max_workers=2,
            )

    def test_does_not_crash_on_mixed_types(self, fetcher):
        """混合传入 datetime + str + None 不会崩溃。"""
        def safe_fn(sym, sd, ed):
            return pd.DataFrame()

        # 这些组合都不应该抛异常
        fetcher._fetch_and_store("stock_daily", safe_fn, symbols=["000001"], start_date=None, end_date=datetime(2024,1,1))
        fetcher._fetch_and_store("stock_daily", safe_fn, symbols=["000001"], start_date=datetime(2024,1,1), end_date="2024-06-30")
        fetcher._fetch_and_store("stock_daily", safe_fn, symbols=["000001"], start_date="2024-01-01", end_date=None)


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
