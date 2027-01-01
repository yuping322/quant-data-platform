"""Seat review diagnostics must neither publish nor resolve disputed rows."""

import json
from datetime import date

import pandas as pd

from scripts.fulla_trial import review_counts


def _seat(broker, buy=100.0, side="B", reason="private reason"):
    return {
        "symbol": "600000.SH",
        "date": date(2026, 12, 30),
        "broker": broker,
        "reason": reason,
        "type": side,
        "rank": 1,
        "buy_amount": buy,
        "sell_amount": 20.0,
        "net_amount": buy - 20.0,
    }


def _review(root, shards, fresh):
    name = "dragon_tiger_detail"
    source = root / "market_data"
    folder = source / "daily" / name
    folder.mkdir(parents=True)
    for i, rows in enumerate(shards):
        rows.to_parquet(folder / f"{i}.parquet", index=False)
    fresh.to_parquet(root / "review.parquet", index=False)
    item = {"review_file": "review.parquet", "existing_key_changes": len(fresh), "state": "conflict"}
    before = {p: p.read_bytes() for p in root.rglob("*.parquet")}
    result = review_counts(root, source, name, item)
    assert before == {p: p.read_bytes() for p in root.rglob("*.parquet")}
    assert item["state"] == "conflict"
    assert all(value not in json.dumps(result) for value in ["600000.SH", "private", "2026-12-30"])
    return result


def test_seat_review_counts_multirow_groups_and_shared_candidates(tmp_path):
    a, b, c = "private A", "private B", "private C"
    legacy = pd.DataFrame([_seat(a), _seat(a, side="S"), _seat(b)]).drop(columns=["reason", "rank"])
    complete = pd.DataFrame([_seat(c), _seat(c, 105.0, reason="other")])
    fresh = pd.DataFrame([_seat(a), _seat(a, 101.0, "S"), _seat(b), _seat(b, reason="other"), _seat(c)])
    result = _review(tmp_path, [legacy, complete], fresh.iloc[::-1])
    assert result["unique_pairs"] == 0
    seats = result["seats"]
    assert seats["groups"] == 3 and seats["old_rows"] == seats["review_rows"] == 5
    assert seats["old_larger_groups"] == seats["new_larger_groups"] == 1
    assert seats["missing_old"]["reason"] == seats["missing_old"]["rank"] == 3
    assert not any(seats["missing_new"].values())
    # Two incoming B rows each have one possible old row, but share it.
    assert seats["exact_amount_candidates"] == {"none": 1, "one": 3, "multiple": 1, "one_to_one": 1}
    assert seats["compatible_seat_candidates"] == {"none": 1, "one": 4, "multiple": 0, "one_to_one": 2}


def test_missing_amount_is_not_an_exact_zero_and_missing_direction_is_counted(tmp_path):
    fresh = pd.DataFrame([_seat("private A")]).assign(sell_amount=0.0, net_amount=100.0)
    legacy = fresh.drop(columns=["sell_amount", "type"])
    seats = _review(tmp_path, [legacy], fresh)["seats"]
    assert seats["missing_old"]["type"] == seats["missing_old"]["sell_amount"] == 1
    assert seats["exact_amount_candidates"]["none"] == 1
    assert seats["compatible_seat_candidates"]["one_to_one"] == 1


def test_other_broker_cannot_supply_an_amount_candidate(tmp_path):
    fresh = pd.DataFrame([_seat("private A")])
    result = _review(tmp_path, [fresh.assign(broker="private B")], fresh)
    seats = result["seats"]
    assert result["no_match"] == seats["new_larger_groups"] == 1
    assert seats["old_rows"] == 0
    assert seats["exact_amount_candidates"]["none"] == seats["compatible_seat_candidates"]["none"] == 1
