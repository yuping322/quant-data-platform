"""Cross-shard evidence for legacy events without mutating historical data."""

from datetime import date

import pandas as pd
import pytest

from scripts import fulla_coverage as lake
from scripts.fulla_event_resolution import seat_replay_proof

DAY = date(2026, 12, 30)


def _seats():
    return pd.DataFrame(
        {
            "symbol": "600000.SH",
            "date": DAY,
            "broker": "A",
            "reason": ["first", "second"],
            "type": "buy",
            "buy_amount": 100.0,
            "sell_amount": 20.0,
            "net_amount": 80.0,
            "rank": 1,
        }
    )


@pytest.mark.parametrize("reverse", [False, True])
def test_seat_replay_can_use_a_complete_member_to_prove_the_remaining_member(reverse):
    fresh = _seats()
    known = fresh.iloc[:1].copy()
    # The historical shard contained only the sides and no reason or rank.
    sparse = fresh.iloc[1:].drop(columns=["reason", "rank", "net_amount"])
    parts = [known, sparse]
    if reverse:
        fresh = fresh.iloc[::-1]
        parts.reverse()
    assert seat_replay_proof(fresh, parts, {0, 1}) == {0, 1}
    assert "rank" not in sparse and "reason" not in sparse


@pytest.mark.parametrize(
    "case",
    [
        "duplicate_shard",
        "ambiguous",
        "missing",
        "contradiction",
        "wrong_rank",
        "new_key_tie",
        "no_broker",
        "one_amount",
        "inf",
        "extra",
    ],
)
def test_uncertain_seat_never_passes_or_consumes_unrelated_broker(case):
    fresh = _seats()
    known = fresh.iloc[:1].copy()
    sparse = fresh.iloc[1:].drop(columns=["reason", "rank"])
    parts = [known, sparse]
    if case == "duplicate_shard":
        parts.append(known.copy())
    elif case == "ambiguous":
        parts[0] = known.drop(columns="reason")
    elif case == "missing":
        parts.pop()
    elif case == "contradiction":
        parts[1] = sparse.assign(net_amount=81.0)
    elif case == "wrong_rank":
        parts[1] = sparse.assign(rank=2)
    elif case == "new_key_tie":
        fresh["reason"] = "first"
    elif case == "no_broker":
        parts[1] = sparse.drop(columns="broker")
    elif case == "one_amount":
        parts[1] = sparse.drop(columns=["net_amount", "sell_amount"])
    elif case == "inf":
        fresh["net_amount"] = float("inf")
    elif case == "extra":
        fresh = pd.concat([fresh, known.assign(reason="third")], ignore_index=True)
    assert seat_replay_proof(fresh, parts, set(range(len(fresh)))) == set()


def test_new_amount_must_reconcile_with_historical_sides():
    fresh = _seats().iloc[:1].copy()
    old = fresh.drop(columns=["net_amount", "reason"])
    modified = fresh.assign(net_amount=81.0)
    assert seat_replay_proof(modified, [old], {0}) == set()


def test_disputed_seat_does_not_invalidate_confirmed_independent_group():
    fresh = _seats()
    other = fresh.iloc[0:1].assign(broker="B")
    old = fresh.drop(columns="reason")
    assert seat_replay_proof(pd.concat([fresh, other]), [old, other.drop(columns="reason")], {0, 1, 2}) == {2}


@pytest.mark.parametrize(
    "case", ["extra_bounds", "different_price", "missing_amount", "new_volume", "reversed_prices"]
)
def test_buyback_replay_can_confirm_new_price_bounds_only_with_both_prior_anchors(tmp_path, case):
    root = tmp_path / "market_data"
    folder = root / "event" / "repurchase"
    folder.mkdir(parents=True)
    fresh = pd.DataFrame(
        {
            "symbol": ["600000.SH"],
            "announce_date": DAY,
            "status": "done",
            "repurchase_amount": 105.0,
            "repurchase_shares": 10.0,
            "price_low": 10.0,
            "price_high": 11.0,
            "end_date": DAY,
        }
    )
    prior = fresh.drop(columns=["end_date", "price_high"])
    if case == "different_price":
        prior["price_low"] = 9.0
    elif case == "missing_amount":
        prior = prior.drop(columns="repurchase_amount")
    elif case == "new_volume":
        fresh["repurchase_shares"] = 11.0
    elif case == "reversed_prices":
        fresh["price_high"] = 8.0
    path = folder / "old.parquet"
    prior.to_parquet(path, index=False)
    original = path.read_bytes()
    report = lake.append(root, "repurchase", fresh, "test")
    assert report["added"] == 0 and path.read_bytes() == original
    if case == "extra_bounds":
        assert report["state"] == "ok" and report["verified_legacy_replays"] == 1
    else:
        assert report["state"] == "conflict" and report["changed_fields"] == {"legacy_identity": 1}


@pytest.mark.parametrize("reverse", [False, True])
def test_held_buyback_period_cannot_make_another_period_a_unique_replay(tmp_path, reverse):
    root = tmp_path / "market_data"
    folder = root / "event" / "repurchase"
    folder.mkdir(parents=True)
    old = pd.DataFrame(
        {
            "symbol": "600000.SH",
            "announce_date": DAY,
            "status": ["done", "active"],
            "repurchase_shares": 100.0,
            "repurchase_amount": 1000.0,
        }
    )
    path = folder / "old.parquet"
    old.to_parquet(path, index=False)
    original = path.read_bytes()
    # Both periods could match the undated "done" row. Quarantining the
    # disputed second period must not make the first one a proven match.
    second = old.iloc[:1].assign(end_date=DAY)
    fresh = pd.concat(
        [old.assign(end_date=date(2026, 11, 30)), second, second.assign(repurchase_amount=1100.0)],
        ignore_index=True,
    )
    report = lake.append(root, "repurchase", fresh.iloc[::-1] if reverse else fresh, "repurchase")
    assert report["state"] == "conflict" and report["added"] == 0
    assert report["held"] == 2 and report["changed_fields"] == {"legacy_identity": 1}
    assert report["verified_legacy_replays"] == 1
    assert pd.read_parquet(tmp_path / report["verified_replay_file"]).status.tolist() == ["active"]
    assert pd.read_parquet(tmp_path / report["review_file"]).status.tolist() == ["done"]
    assert set(pd.read_parquet(tmp_path / report["ambiguous_review_file"]).repurchase_amount) == {1000, 1100}
    assert path.read_bytes() == original


@pytest.mark.parametrize("copy_known", [False, True])
def test_append_proves_mixed_seat_shards_only_once(tmp_path, copy_known):
    root = tmp_path / "market_data"
    folder = root / "event" / "dragon_tiger_detail"
    folder.mkdir(parents=True)
    fresh = _seats()
    known = fresh.iloc[:1]
    known.to_parquet(folder / "known.parquet", index=False)
    if copy_known:
        known.to_parquet(folder / "duplicate.parquet", index=False)
    sparse = fresh.iloc[1:].drop(columns=["reason", "rank", "net_amount"])
    sparse.to_parquet(folder / "sparse.parquet", index=False)
    files = {p: p.read_bytes() for p in folder.glob("*.parquet")}
    result = lake.append(root, "dragon_tiger_detail", fresh.iloc[::-1], "top_inst")
    assert result["added"] == 0
    assert files == {p: p.read_bytes() for p in folder.glob("*.parquet")}
    if copy_known:
        assert result["state"] == "conflict" and result["changed_fields"]["legacy_identity"] == 2
    else:
        assert result["state"] == "ok" and result["verified_legacy_replays"] == 2
        assert set(pd.read_parquet(tmp_path / result["verified_replay_file"]).reason) == {"first", "second"}


def test_inconsistent_complete_amounts_cannot_prove_a_seat_replay(tmp_path):
    fresh = _seats().iloc[:1].assign(net_amount=81.0)
    folder = tmp_path / "event" / "dragon_tiger_detail"
    folder.mkdir(parents=True)
    fresh.drop(columns=["reason"]).to_parquet(folder / "old.parquet", index=False)
    report = lake.append(tmp_path, "dragon_tiger_detail", fresh, "top_inst")
    assert report["state"] == "conflict" and not report.get("verified_legacy_replays")


@pytest.mark.parametrize("case", ["complete", "overlap", "missing", "date", "amount"])
def test_top_inst_verifies_unpaged_rows_before_ranking(tmp_path, case):
    from scripts.fulla_supplement import Refresh

    data = pd.DataFrame({
        "trade_date": "20261230", "ts_code": "600000.SH", "exalter": [str(i) for i in range(1012)],
        "side": "buy", "reason": "first", "buy": 100.0, "sell": 20.0, "net_buy": 80.0,
    })

    def request(api, trade_date, limit=None, offset=0):
        if limit is None:
            return data.iloc[:1000]
        result = data.copy()
        if case == "overlap":
            result.loc[1010, "exalter"] = "21"
        if case == "missing":
            result = result.iloc[1:]
        if case == "date":
            result.loc[1011, "trade_date"] = "20261229"
        if case == "amount":
            result.loc[1, "buy"] = 101.0
        return result.iloc[offset:offset + limit]

    refresh = Refresh(tmp_path, DAY, DAY, 3, request)
    refresh.days = ["20261230"]
    if case == "complete":
        assert len(refresh.batches("top_inst")) == 1012
    else:
        with pytest.raises(ValueError, match=r"inconsistent top_inst pages|ignored date"):
            refresh.batches("top_inst")
