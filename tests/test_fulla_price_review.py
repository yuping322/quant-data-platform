from datetime import date, timedelta

import pandas as pd
import pytest

from scripts import fulla_review as review

DAY = date(2026, 12, 29)


def openings():
    old = pd.DataFrame(
        {
            "date": DAY,
            "symbol": ["600000.SH", "600001.SH", "688001.SH"],
            "time": "09:25:02",
            "price": 10.0,
            "volume": [1000.0, 2015.0, 2015.0],
            "amount": [10000.0, 20150.0, 20150.0],
            "_source": "tencent.opening_print",
        }
    )
    new = old.assign(time="09:30:00", volume=[1000.0, 2000.0, 2015.0], amount=[10000.0, 20000.0, 20150.0])
    return old, new


def test_auction_requires_unique_exact_replay_and_preserves_other_fields():
    old, new = openings()
    assert review.reconciled("call_auction", new.iloc[::-1], old)
    assert not review.reconciled("call_auction", old, new)
    assert not review.reconciled("call_auction", new, pd.concat([old, old.iloc[:1]]))
    assert not review.reconciled("call_auction", pd.concat([new, new.iloc[:1]]), old)
    assert not review.reconciled("call_auction", new.assign(bid_volume=100), old)
    assert not review.reconciled("call_auction", new.assign(unknown=1), old)
    assert review.reconciled("call_auction", new.assign(bid_volume=100), old.assign(bid_volume=100))
    assert not review.reconciled("call_auction", new.assign(bid_volume=101), old.assign(bid_volume=100))


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("time", "09:25:00"),
        ("volume", 2000.0),
        ("amount", 20150.02),
        ("price", 10.01),
        ("_source", "other"),
        ("symbol", "688001.SZ"),
        ("price", float("inf")),
        ("amount", None),
    ],
)
def test_one_bad_claim_rejects_entire_opening_file(field, value):
    old, new = openings()
    new.loc[2, field] = value
    assert not review.reconciled("call_auction", new, old)


def test_opening_overlap_in_other_private_file_blocks_all_claimants():
    _, new = openings()
    files = {
        "A": new,
        "B": new.iloc[:1].assign(date=str(DAY), time="09:25:01"),
        "C": new.assign(date=DAY - timedelta(days=1)),
    }
    assert review.ambiguous_auction_files(files) == {"A", "B"}
    broken = {**files, "D": new.drop(columns="date")}
    assert review.ambiguous_auction_files(broken) == set(broken)


def test_chip_distribution_only_accepts_exact_published_claims():
    data = pd.DataFrame({"date": [DAY], "symbol": "X", "winner_rate": 0.1234, "weight_avg": 10.0})
    assert review.reconciled("chip_distribution", data, data)
    assert not review.reconciled("chip_distribution", data.assign(weight_avg=10.00001), data)
    assert not review.reconciled("chip_distribution", data.assign(winner_rate=0.123), data)


def test_nav_same_feed_is_diagnostic_only():
    nav = pd.DataFrame(
        {
            "date": [DAY],
            "ann_date": DAY,
            "fund_code": "F.SH",
            "nav": 2.0,
            "acc_nav": 2.1,
            "_source": "fund_nav",
        }
    )
    etf = nav.rename(columns={"fund_code": "etf_code", "nav": "unit_nav", "acc_nav": "accum_nav"}).assign(
        close=2.5, premium_rate=0.25
    )

    def summary(frame):
        return review.nav_pair_summary({"fund_nav": [nav], "etf_nav_premium": [frame]})

    assert summary(etf) == {
        "unique_shared_keys": 1,
        "same_source_values": 1,
        "different_or_unverified": 0,
        "verified_premium_formula": 1,
    }
    assert summary(etf.assign(ann_date=DAY + timedelta(days=1)))["unique_shared_keys"] == 0
    assert summary(etf.assign(etf_code="F.OF"))["unique_shared_keys"] == 0
    assert summary(pd.concat([etf, etf]))["unique_shared_keys"] == 0
    assert summary(etf.assign(accum_nav=2.2))["different_or_unverified"] == 1
    assert summary(etf.assign(premium_rate=0.0))["verified_premium_formula"] == 0
    assert not review.reconciled("fund_nav", nav, nav.assign(nav=2.1))
    assert not review.reconciled("etf_nav_premium", etf, etf.assign(unit_nav=2.1))
