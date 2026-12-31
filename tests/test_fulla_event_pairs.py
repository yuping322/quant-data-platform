"""Evidence, ambiguity and order invariance in historical and routine event reconciliation."""

from datetime import date
from itertools import permutations

import pandas as pd
import pytest

from scripts import fulla_coverage as coverage
from scripts.fulla_backfill import _merge_events
from scripts.fulla_seats import _forced_pairs, reconcile

DAY = date(2025, 5, 8)
PLEDGES = ("equity_pledge", "stock_pledge_detail")
CHANGES = "shareholder_changes"


def _copies(name):
    shared = {"symbol": "600001.SH", "announce_date": DAY}
    if name == CHANGES:
        return pd.DataFrame(
            {
                **shared,
                "direction": "DE",
                "shareholder": "A",
                "after_shares": 3500.0,
                "change_shares": -500.0,
                "avg_price": 12.0,
                "change_ratio": [None, 0.002],
            }
        )
    return pd.DataFrame(
        {
            **shared,
            "pledgor": "A",
            "pledgee": "B",
            "start_date": date(2025, 5, 1),
            "is_release": "N",
            "pledge_shares": 10000.0,
            "holding_shares": 120000.0,
            "holding_ratio": [None, 0.2],
        }
    )


def _merge(name, rows, old=None):
    ranked = coverage.event_identity(name, rows)
    return _merge_events(name, ranked.iloc[:0] if old is None else old, ranked)


@pytest.mark.parametrize("name", [*PLEDGES, CHANGES])
def test_verified_copy_same_for_backfill_and_routine(name, tmp_path):
    source = tmp_path / "market_data"
    values = _copies(name)
    metric = "change_ratio" if name == CHANGES else "holding_ratio"
    previous = None
    for reverse in (False, True):
        rows = values.iloc[::-1] if reverse else values
        saved, stats = _merge(name, rows, previous)
        assert len(saved) == 1 and stats["verified_event_projections"] == 1
        assert stats["existing_key_conflicts"] == stats["conflicting_rows_held"] == 0
        assert saved[metric].item() == values[metric].iloc[-1]
        previous = saved
        report = coverage.append(source, name, rows, "test")
        assert report["state"] == "ok" and report["added"] == int(not reverse)
        assert report["verified_event_projections"] == 1
        assert coverage.read(source, name)[metric].item() == values[metric].iloc[-1]


@pytest.mark.parametrize("name", [*PLEDGES, CHANGES])
def test_actual_disagreement_not_hidden_by_old_missing_value(name, tmp_path):
    source = tmp_path / "market_data"
    values = _copies(name)
    metric = "change_ratio" if name == CHANGES else "holding_ratio"
    old = values.iloc[:1]
    assert coverage.append(source, name, old, "test")["added"] == 1
    changed = values.assign(**{metric: [0.2, 0.1]})
    report = coverage.append(source, name, changed, "test")
    assert report["state"] == "conflict" and report["held"] == 2 and report["added"] == 0
    assert len(pd.read_parquet(tmp_path / report["ambiguous_review_file"])) == 2
    saved, stats = _merge(name, changed, coverage.read(source, name))
    assert stats["conflicting_rows_held"] == 2
    assert len(saved) == 1 and saved[metric].isna().all()


@pytest.mark.parametrize("name", PLEDGES)
@pytest.mark.parametrize(
    "case",
    ["complementary", "unknown_lender", "no_date", "inverted", "no_shares", "nonfinite", "different_release"],
)
def test_pledge_tie_without_whole_attested_copy_keeps_both(name, case):
    values = _copies(name)
    if case == "complementary":
        values["holding_shares"] = [120000.0, None]
    elif case == "unknown_lender":
        values["pledgee"] = None
    elif case == "no_date":
        values["start_date"] = None
    elif case == "inverted":
        values["end_date"] = date(2025, 4, 30)
    elif case == "no_shares":
        values["pledge_shares"] = 0.0
    elif case == "nonfinite":
        values["holding_shares"] = float("inf")
    else:
        values["rank"] = 1
        values["release_date"] = [DAY, None]
    saved, stats = _merge(name, values)
    assert saved.empty and stats["conflicting_rows_held"] == 2


@pytest.mark.parametrize(
    "change,after,direction",
    [
        (100.0, 10.0, "IN"),
        (-100.0, 0.0, "IN"),
        (0.0, 10.0, "DE"),
        (-100.0, None, "DE"),
        (-100.0, 10.0, "UNKNOWN"),
    ],
)
def test_unsigned_or_unsubstantiated_changes_are_held(change, after, direction):
    rows = _copies(CHANGES).assign(change_shares=change, after_shares=after, direction=direction)
    saved, stats = _merge(CHANGES, rows)
    assert saved.empty and stats["conflicting_rows_held"] == 2


@pytest.mark.parametrize("name", [*PLEDGES, CHANGES])
def test_different_tranches_remain_distinct(name):
    first = _copies(name)
    next_event = first.iloc[1:].copy()
    if name == CHANGES:
        next_event["after_shares"] = 3000.0
    else:
        next_event["start_date"] = DAY
    for rows in (pd.concat([first, next_event]), pd.concat([next_event, first])):
        saved, stats = _merge(name, rows.reset_index(drop=True))
        assert stats["verified_event_projections"] == 1
        assert sorted(saved["rank"]) == [1, 2]


def test_forced_assignments_exhaust_small_bipartite_graphs():
    # Include extra, unused fresh seats as well as square covers.
    for count in (1, 2, 3):
        for mask in range(1 << (3 * count)):
            hits = {(i, j) for i in range(count) for j in range(3) if mask & (1 << (3 * i + j))}
            covers = [p for p in permutations(range(3), count) if set(enumerate(p)) <= hits]
            pairs = _forced_pairs(pd.DataFrame(sorted(hits), columns=["_old", "_new"]))
            assert (len(pairs) == count) == (len(covers) == 1)
            if len(covers) == 1:
                assert tuple(pairs.sort_values("_old")._new) == covers[0]


def _seats():
    base = {
        "date": DAY,
        "symbol": "A",
        "broker": "B",
        "type": "0",
        "buy_amount": 12.0,
        "sell_amount": 0.0,
        "net_amount": 12.0,
    }
    old = pd.DataFrame({**base, "reason": [None, "A"], "original": ["unknown", "known"]})
    fresh = pd.DataFrame({**base, "reason": ["A", "B"], "rank": 1})
    return old, fresh


@pytest.mark.parametrize("reverse", [False, True])
def test_unique_seat_cover_fills_identity_preserving_original_rows(reverse):
    old, fresh = _seats()
    arrivals = fresh.iloc[::-1] if reverse else fresh
    result, recovered, held = reconcile(old, arrivals)
    assert recovered == 2 and held.empty
    assert result.set_index("original").reason.to_dict() == {"known": "A", "unknown": "B"}
    retry, restored, held = reconcile(result, fresh)
    assert held.empty and restored == 0 and len(retry) == 2


@pytest.mark.parametrize("case", ["ambiguous", "impossible", "partial", "nonfinite"])
def test_incomplete_seat_proof_reserves_whole_group_but_not_other_seats(case):
    old, fresh = _seats()
    if case == "ambiguous":
        old["reason"] = None
    elif case == "impossible":
        old["reason"] = "A"
    elif case == "partial":
        old.loc[0, "net_amount"] = 10.0
    else:
        old["net_amount"] = fresh["net_amount"] = float("inf")
    independent = fresh.iloc[:1].assign(symbol="Q", net_amount=12.0)
    saved, recovered, held = reconcile(old, pd.concat([fresh, independent], ignore_index=True))
    assert recovered == 0 and len(held) == 2 and set(held.symbol) == {"A"}
    assert sorted(saved.symbol) == ["A", "A", "Q"]
    assert saved.loc[saved.symbol == "A", "rank"].isna().all()


def test_disputed_tie_cannot_supply_rank_or_direction_for_legacy_change():
    # The old amount could match the otherwise undisputed third row. Its
    # position is not reliable while other records in that filing are tied.
    old = pd.DataFrame(
        [
            {
                "symbol": "600001.SH",
                "announce_date": DAY,
                "shareholder": "A",
                "change_shares": 100.0,
            }
        ]
    )
    tied = _copies(CHANGES).assign(change_ratio=[0.1, 0.2])
    unknown = tied.iloc[:1].assign(change_shares=-100.0, after_shares=120.0)
    observed = pd.concat([tied, unknown], ignore_index=True)
    saved, stats = _merge(CHANGES, observed, old)
    assert len(saved) == 1 and saved.change_shares.item() == 100.0
    assert saved.direction.isna().all() and saved["rank"].isna().all()
    assert stats["conflicting_rows_held"] == 3


def test_unmatched_legacy_pledge_does_not_invent_a_rank_or_license_a_duplicate():
    old = _copies(PLEDGES[0]).iloc[:1].copy()
    observed = old.assign(pledge_shares=12000.0)
    saved, stats = _merge(PLEDGES[0], observed, old)
    assert len(saved) == 1 and saved.pledge_shares.item() == 10000.0
    assert saved["rank"].isna().all() and stats["conflicting_rows_held"] == 1
