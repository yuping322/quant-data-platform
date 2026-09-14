"""OutputNormalizer.resolve_date_column 回归测试。

背景：docs/reference/adapter_change_retrospective.md 事件 2 —— tushare_adapter
中 end_date/ann_date→date 重命名链在 21 个方法里复制粘贴，含死代码与
pandas 语义误用（`if "date" in df.index.names` 保护 rename(columns=...) 无效）。
本测试锁定 helper 语义后，21 处调用点统一替换为一行调用。
"""

from __future__ import annotations

import pandas as pd

from qdata.data.normalize import OutputNormalizer

resolve = OutputNormalizer.resolve_date_column


class TestBasicResolution:
    def test_only_end_date(self) -> None:
        df = pd.DataFrame({"end_date": ["2024-01-01"], "x": [1]})
        out = resolve(df)
        assert list(out.columns) == ["date", "x"]

    def test_only_ann_date(self) -> None:
        df = pd.DataFrame({"ann_date": ["2024-01-01"], "x": [1]})
        out = resolve(df)
        assert list(out.columns) == ["date", "x"]

    def test_only_trade_date(self) -> None:
        df = pd.DataFrame({"trade_date": ["2024-01-01"], "x": [1]})
        out = resolve(df)
        assert list(out.columns) == ["date", "x"]

    def test_no_candidate_returns_unchanged(self) -> None:
        df = pd.DataFrame({"foo": [1], "bar": [2]})
        out = resolve(df)
        assert list(out.columns) == ["foo", "bar"]

    def test_date_already_exists_returns_unchanged(self) -> None:
        """date 已存在时不动——防止 rename 产生重名列（原链式代码的隐患）。"""
        df = pd.DataFrame({"date": ["2024-01-01"], "end_date": ["2024-02-01"]})
        out = resolve(df)
        assert list(out.columns) == ["date", "end_date"]

    def test_empty_and_none(self) -> None:
        assert resolve(pd.DataFrame()).empty


class TestPriorityAndCoexistence:
    def test_end_date_wins_over_ann_date(self) -> None:
        """事件 2 场景：end_date + ann_date 同时存在时 end_date 优先，
        ann_date 默认保留（调用方决定 drop 与否）。"""
        df = pd.DataFrame(
            {"end_date": ["2024-01-01"], "ann_date": ["2024-01-02"], "x": [1]}
        )
        out = resolve(df)
        assert list(out.columns) == ["date", "ann_date", "x"]
        assert out["date"].iloc[0] == "2024-01-01"

    def test_drop_ann_date_when_end_date_wins(self) -> None:
        """tushare 标准链语义：end_date→date 时丢弃 ann_date。"""
        df = pd.DataFrame(
            {"end_date": ["2024-01-01"], "ann_date": ["2024-01-02"], "x": [1]}
        )
        out = resolve(df, drop=("ann_date",))
        assert list(out.columns) == ["date", "x"]

    def test_drop_is_noop_when_ann_date_selected(self) -> None:
        """ann_date 被选中为 date 源时已不存在，drop 为 no-op。"""
        df = pd.DataFrame({"ann_date": ["2024-01-02"], "x": [1]})
        out = resolve(df, drop=("ann_date",))
        assert list(out.columns) == ["date", "x"]
        assert out["date"].iloc[0] == "2024-01-02"

    def test_custom_prefer_trade_date_first(self) -> None:
        """hk_hold 等接口 trade_date 优先（get_north_money_holdings 场景）。"""
        df = pd.DataFrame(
            {"trade_date": ["2024-03-01"], "end_date": ["2024-01-01"], "x": [1]}
        )
        out = resolve(df, prefer=("trade_date", "end_date", "ann_date"))
        assert out["date"].iloc[0] == "2024-03-01"
        assert "end_date" in out.columns


class TestIndexInteraction:
    def test_date_in_index_not_confused_with_column(self) -> None:
        """事件 2 的 pandas 误用场景：date 在 index 而非 columns 时，
        仍应把 end_date 归一为 date 列（原代码用 index.names 保护 columns
        rename，两者语义无关）。"""
        df = pd.DataFrame({"end_date": ["2024-02-01"], "x": [1]})
        df.index = pd.DatetimeIndex(["2024-01-01"], name="date")
        out = resolve(df)
        assert "date" in out.columns
        assert out["date"].iloc[0] == "2024-02-01"
        assert out.index.name == "date"
