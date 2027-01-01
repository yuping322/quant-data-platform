import json
from datetime import date

import pandas as pd
import pytest

from scripts.fulla_coverage import read
from scripts.fulla_price_members import TABLES, run
from scripts.fulla_snapshot import build, digest, verify

A, B = "600001.SH", "000001.SZ"
DAY = date(2025, 6, 3)


def save(root, name, frame):
    path = root / "daily" / name / "base.parquet"
    path.parent.mkdir(parents=True, exist_ok=True)
    frame.to_parquet(path, index=False)


def sample(root, days=(DAY,)):
    save(root, "trading_calendar", pd.DataFrame({"date": days, "is_trading_day": True}))
    index = pd.MultiIndex.from_product([[A, B], days], names=["symbol", "date"]).to_frame(index=False)
    bars = index.assign(close=10.0, open=10.1, high=10.3, low=9.7, pre_close=10.2, adjust="none")
    # The other adjustment is deliberately contradictory and must be ignored.
    save(root, "stock_daily", pd.concat([bars, bars.assign(close=99.0, adjust="qfq")]))
    existing = index.loc[index.symbol.eq(A)]
    save(root, "adj_factor", existing.assign(adj_factor=2.0))
    save(root, "stk_limit_price", existing.assign(limit_down_price=9.0, limit_up_price=11.0))


class Client:
    def __init__(self, days=(DAY,), fault=None):
        self.days, self.fault, self.calls = days, fault, []

    def pages(self, api, ts_code, start_date, end_date, **kwargs):
        self.calls.append((api, ts_code, start_date, end_date))
        assert ts_code == B
        dates = [
            d.strftime("%Y%m%d")
            for d in self.days
            if pd.Timestamp(start_date).date() <= d <= pd.Timestamp(end_date).date()
        ]
        rows = pd.DataFrame({"trade_date": dates[::-1], "ts_code": ts_code})
        if api == "daily":
            rows = rows.assign(close=10.0, open=10.1, high=10.3, low=9.7, pre_close=10.2)
        elif api == "adj_factor":
            rows = rows.assign(adj_factor=1.5)
        else:
            assert api == "stk_limit"
            rows = rows.assign(up_limit=11.2, down_limit=9.2, pre_close=10.2)
        return self.fault(api, rows) if self.fault else rows


def hashes(root):
    return {p: digest(p) for p in root.rglob("*.parquet")}


def test_price_members_archive_round_trip_and_no_second_requests(tmp_path):
    source = tmp_path / "market_data"
    sample(source)
    before = hashes(source)
    client = Client()
    result = run(source, DAY, DAY, client)
    assert all(r["maintenance"] == "price_members" and r["complete"] for r in result)
    assert all(r["missing_before"] == r["filled"] == r["added_rows"] == 1 for r in result)
    assert all(r["rows_after"] == 2 and not r["unresolved"] and not r["replaced_files"] for r in result)
    assert [q[0] for q in client.calls] == ["daily", "adj_factor", "stk_limit"]
    for path, old in before.items():
        assert digest(path) == old
    factors = read(source, "adj_factor").set_index("symbol")
    assert factors.adj_factor.to_dict() == {A: 2.0, B: 1.5}
    assert factors.loc[B, "_source"] == "tushare.adj_factor"
    limits = read(source, "stk_limit_price").set_index("symbol")
    assert limits.loc[B, "limit_up_price"] == 11.2 and limits.loc[B, "limit_down_price"] == 9.2
    assert limits.loc[B, "_source"] == "tushare.stk_limit"
    sid = build(tmp_path, source, minimum=4)
    assert verify(tmp_path, source, minimum=4)["snapshot"] == sid
    again = Client()
    assert not any(r["filled"] for r in run(source, DAY, DAY, again))
    assert not again.calls and build(tmp_path, source, minimum=4) == sid


@pytest.mark.parametrize("api", ["daily", "adj_factor", "stk_limit"])
@pytest.mark.parametrize("issue", ["other", "date", "duplicate", "empty", "invalid", "nan"])
def test_ambiguous_or_bad_evidence_remains_missing(tmp_path, api, issue):
    sample(tmp_path)

    def fault(kind, rows):
        if api != kind:
            return rows
        if issue == "other":
            return pd.concat([rows, rows.assign(ts_code=A)])
        if issue == "date":
            return pd.concat([rows, rows.assign(trade_date="20250604")])
        if issue == "duplicate":
            return pd.concat([rows, rows])
        if issue == "empty":
            return pd.DataFrame()
        field, bad = {
            "daily": ("open", 10.0),
            "adj_factor": ("adj_factor", 0.0),
            "stk_limit": ("down_limit", 9.8),
        }[api]
        return rows.assign(**{field: bad if issue == "invalid" else float("inf")})

    client = Client(fault=fault)
    reports = run(tmp_path, DAY, DAY, client)
    json.dumps(reports, allow_nan=False)
    for report in reports:
        rejected = api == "daily" or report["table"] == (api if api == "adj_factor" else "stk_limit_price")
        assert report["unresolved"] == int(rejected) and report["complete"] != rejected
        assert report["filled"] == int(not rejected)
        if rejected:
            assert report["unresolved_market"] == {"SZ": 1}
            assert report["unresolved_by_day"] == {str(DAY): 1}
            assert len(read(tmp_path, report["table"])) == 1
    if api == "daily":
        assert len(client.calls) == 1


def test_annual_scopes_overlap_existing_dates_and_preserve_null_existing_keys(tmp_path):
    days = (date(2024, 12, 31), date(2025, 1, 2), date(2025, 1, 3), date(2025, 1, 6))
    sample(tmp_path, days)
    for name in TABLES:
        known = read(tmp_path, name)
        known.loc[len(known)] = {"symbol": B, "date": days[2]}
        save(tmp_path, name, known)
    client = Client(days)
    result = run(tmp_path, days[0], days[-1], client)
    assert len(client.calls) == 6
    assert {q[2:] for q in client.calls} == {("20241231", "20241231"), ("20250102", "20250106")}
    assert all(i["filled"] == 3 and i["rows_after"] == 8 for i in result)
    factors = read(tmp_path, "adj_factor")
    assert factors.loc[factors.symbol.eq(B) & factors.date.eq(days[2]), "adj_factor"].isna().all()
    assert not factors.duplicated(["symbol", "date"]).any()


def test_existing_daily_factor_must_agree_and_cannot_create_a_neutral_factor(tmp_path):
    sample(tmp_path)
    bars = read(tmp_path, "stock_daily").assign(adj_factor=1.0)
    save(tmp_path, "stock_daily", bars)
    factors, limits = run(tmp_path, DAY, DAY, Client())
    assert factors["unresolved"] == 1 and not factors["added_rows"]
    assert limits["added_rows"] == 1


@pytest.mark.parametrize("name", ["stock_daily", "adj_factor", "stk_limit_price", "trading_calendar"])
def test_invalid_local_identity_or_closed_session_fails_before_network(tmp_path, name):
    sample(tmp_path)
    base = read(tmp_path, name)
    save(
        tmp_path,
        name,
        base.assign(is_trading_day=False) if name == "trading_calendar" else pd.concat([base, base]),
    )
    before = hashes(tmp_path)
    client = Client()
    with pytest.raises(ValueError):
        run(tmp_path, DAY, DAY, client)
    assert hashes(tmp_path) == before and not client.calls


def test_whole_missing_session_requires_separate_verified_cross_section(tmp_path):
    days = (DAY, date(2025, 6, 4))
    sample(tmp_path, days)
    for name in TABLES:
        save(tmp_path, name, read(tmp_path, name).iloc[:1])
    client = Client(days)
    reports = run(tmp_path, DAY, days[1], client)
    for report in reports:
        assert report["filled"] == 1 and report["missing_session_keys"] == report["unresolved"] == 2
    assert {q[2:] for q in client.calls} == {("20250603", "20250603")}


def test_transport_error_does_not_install_a_partial_patch(tmp_path):
    sample(tmp_path)
    original = hashes(tmp_path)

    def fault(api, rows):
        if api == "stk_limit":
            raise TimeoutError
        return rows

    with pytest.raises(TimeoutError):
        run(tmp_path, DAY, DAY, Client(fault=fault))
    assert hashes(tmp_path) == original


def test_unrelated_symbol_and_ordered_concurrency_do_not_mix_evidence(tmp_path):
    sample(tmp_path)
    others = read(tmp_path, "stock_daily")
    extra = others.loc[others.symbol.eq(B) & others.adjust.eq("none")].assign(symbol="920001.BJ")
    save(tmp_path, "stock_daily", pd.concat([others, extra]))
    preexisting = read(tmp_path, "stk_limit_price")
    save(tmp_path, "stk_limit_price", pd.concat([preexisting, preexisting.assign(symbol="920001.BJ")]))

    class Several(Client):
        parallel_pages = True

        def pages(self, api, ts_code, **kwargs):
            if ts_code != B:
                assert api == "daily"
                return pd.DataFrame({"ts_code": ["920002.BJ"], "trade_date": "20250603", "close": 10.0})
            return super().pages(api, ts_code, **kwargs)

    factors, limits = run(tmp_path, DAY, DAY, Several())
    assert factors["filled"] == limits["filled"] == 1
    assert factors["rejected_requests"] == {"daily.identity": 1}
    assert factors["unresolved_market"] == {"BJ": 1}
    assert not limits["rejected_requests"] and limits["complete"]
    assert set(read(tmp_path, "adj_factor").symbol) == {A, B}


def test_adjusted_daily_reply_cannot_confirm_a_close(tmp_path):
    sample(tmp_path)
    before = hashes(tmp_path)
    client = Client(fault=lambda api, frame: frame.assign(adjust="qfq"))
    assert all(r["unconfirmed_bars"] == 1 for r in run(tmp_path, DAY, DAY, client))
    assert hashes(tmp_path) == before


def test_same_day_factor_and_limit_need_consistent_supporting_fields(tmp_path):
    sample(tmp_path)

    def fault(api, frame):
        if api == "daily":
            return frame.assign(adj_factor=2.0)
        if api == "stk_limit":
            return frame.assign(pre_close=10.5)
        return frame

    before = hashes(tmp_path)
    assert all(r["unresolved"] == 1 for r in run(tmp_path, DAY, DAY, Client(fault=fault)))
    assert hashes(tmp_path) == before


def test_price_replay_uses_disposable_copy_and_reports_unresolved(tmp_path):
    from scripts import fulla_backfill_sample as probe

    source = tmp_path / "market_data"
    sample(source)
    files = probe.fulla_snapshot.inventory(source)[1]
    doc = {"snapshot_id": "fixed", "metadata": {"fulla_files": files}}
    groups = probe.plan(["price_members"], DAY, DAY, files)
    assert set(groups["price_members"]) == set(files)
    result = probe.replay(tmp_path, doc, groups, DAY, DAY, DAY, Client())
    group = result["groups"]["price_members"]
    assert group["complete"] and not result["publishable"]
    assert all(t["filled"] == 1 and t["unresolved"] == 0 for t in group["tables"])
    client = Client(fault=lambda api, rows: rows.iloc[:0] if api == "adj_factor" else rows)
    result = probe.replay(tmp_path, doc, groups, DAY, DAY, DAY, client)
    group = result["groups"]["price_members"]
    assert not group["complete"] and group["tables"][0]["unresolved_market"] == {"SZ": 1}
    assert probe.fulla_snapshot.inventory(source)[1] == files
