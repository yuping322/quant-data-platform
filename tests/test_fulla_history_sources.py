"""Offline source-contract coverage for SW histories, with no SDK or credentials."""

import pandas as pd
import pytest

from scripts import fulla_history_sources as history

A, B = "801010.SI", "801020.SI"


@pytest.fixture(autouse=True)
def _offline(monkeypatch):
    monkeypatch.setattr(history.time, "sleep", lambda seconds: None)


def member(name="银行", start="20200201", end=None, symbol="000001.SZ"):
    return {"ts_code": symbol, "l1_name": name, "in_date": start, "out_date": end}


class Source:
    def __init__(self, data):
        self.data = data
        self.calls = []

    def index_classify(self, *, src):
        assert src == "SW2021"
        return pd.DataFrame({"index_code": [B, A, "other", A], "level": ["L1", "L1", "L2", "L1"]})

    def index_member_all(self, *, l1_code, is_new, limit, offset):
        self.calls.append((l1_code, is_new, offset))
        assert limit == 2000
        return pd.DataFrame(self.data.get((l1_code, is_new), [])[offset : offset + limit])


def test_all_codes_and_both_vintages_return_complete_intervals():
    source = Source(
        {
            (A, "N"): [
                member("甲", 20100101, 20211231),
                member("甲", 20100101, 20211231),
                member("甲", 20160101, 20191231, "000002.SZ"),
            ],
            (B, "Y"): [member("乙", "2022-06-01", ""), member("乙", 20250101, None, "000002.SZ")],
        }
    )
    frame = history.industries(source, "2020-01-01", "2022-12-31")
    assert source.calls == [(A, "Y", 0), (A, "N", 0), (B, "Y", 0), (B, "N", 0)]
    assert frame.columns.tolist() == ["symbol", "industry_l1", "in_date", "out_date"]
    assert frame.symbol.tolist() == ["000001.SZ"] * 2
    assert frame.industry_l1.tolist() == ["甲", "乙"]
    assert frame.iloc[0].in_date == pd.Timestamp("2010-01-01")
    assert frame.iloc[0].out_date == pd.Timestamp("2021-12-31")
    assert frame.iloc[1].in_date == pd.Timestamp("2022-06-01")
    assert pd.isna(frame.iloc[1].out_date)
    assert str(frame.in_date.dtype) == str(frame.out_date.dtype) == "datetime64[ns]"


def test_bounded_evidence_and_ambiguous_gaps():
    source = Source(
        {
            (A, "N"): [member("甲", "20200101", "20211231"), member("甲", "20230101", "20231231")],
            (B, "Y"): [member("乙", "20200101")],
            (B, "N"): [member("丙", "20230101", "20230630")],
        }
    )
    frame = history.industries(source, "2019-01-01", "2025-01-01")
    assert frame.industry_l1.tolist() == ["甲", "乙", "甲", "乙"]
    assert frame.in_date.dt.strftime("%Y%m%d").tolist() == ["20200101", "20220101", "20230701", "20240101"]
    assert frame.out_date.iloc[1] == pd.Timestamp("2022-12-31")
    assert pd.isna(frame.out_date.iloc[-1])
    assert history.industries(source, "2023-01-01", "2023-06-30").empty


def test_no_current_list_backfill():
    frame = history.industries(Source({(A, "Y"): [member()]}), "2010-01-01", "2020-01-31")
    assert frame.empty and str(frame.out_date.dtype) == "datetime64[ns]"


def test_pages_and_retry():
    class Retry(Source):
        def index_member_all(self, **kwargs):
            if not self.calls:
                self.calls.append("retry")
                raise RuntimeError("每分钟访问频率受限")
            return super().index_member_all(**kwargs)

    page = [member(symbol=f"{i:06d}.SZ") for i in range(2001)]
    source = Retry({(A, "Y"): page})
    result = history.industries(source, "2020-01-01", "2020-12-31")
    assert source.calls[:3] == ["retry", (A, "Y", 0), (A, "Y", 2000)]
    assert len(result) == 2001


def test_reject_ignored_offset_and_missing_page():
    class Repeated(Source):
        def index_member_all(self, **kwargs):
            return pd.DataFrame([member()] * 2000)

    class Missing(Source):
        def index_member_all(self, **kwargs):
            return None

    with pytest.raises(ValueError, match="repeated"):
        history.industries(Repeated({}), "2020-01-01", "2020-01-01")
    with pytest.raises(ValueError, match="response"):
        history.industries(Missing({}), "2020-01-01", "2020-01-01")


@pytest.mark.parametrize(
    "row",
    [
        member(start=None),
        member(end="invalid"),
        member(end="20190101"),
        member(symbol="000001"),
        member(name=""),
        dict(member(), l1_code=B),
    ],
)
def test_bad_rows_fail_closed(row):
    with pytest.raises(ValueError):
        history.industries(Source({(A, "Y"): [row]}), "2010-01-01", "2025-12-31")


def test_quarantine_non_equities_and_unreliable_spells():
    source = Source(
        {
            (A, "Y"): [member(), member(symbol="00001.HK"), member(symbol="000002.SZ")],
            (B, "N"): [member(end="bad")],
        }
    )
    result = history.industries(source, "2020-01-01", "2025-12-31")
    assert result.symbol.tolist() == ["000002.SZ"]
    assert result.attrs["quarantined_rows"] == 3


def test_l2_effective_changes_and_ambiguous_children():
    source = Source(
        {
            (A, "N"): [
                {**member(start="20150101", end="20191231"), "l2_name": "甲"},
                {**member(start="20200101", end="20210501"), "l2_name": "乙"},
                {**member(start="20200101", end="20210501"), "l2_name": "丙"},
            ],
            (A, "Y"): [{**member(start="20210502"), "l2_name": "丁"}],
        }
    )
    frame = history.industries(source, "2016-01-01", "2026-01-01")
    assert frame.industry_l1.tolist() == ["银行"] * 3
    assert frame.industry_l2.fillna("").tolist() == ["甲", "", "丁"]
    assert frame.out_date.iloc[1] == pd.Timestamp("2021-05-01")
    assert frame.in_date.iloc[2] == pd.Timestamp("2021-05-02")
