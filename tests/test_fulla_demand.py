"""Offline planning and physical checks against immutable FullA-style snapshots."""

import json
import socket
from datetime import date

import pandas as pd
import pytest

from scripts import fulla_demand as demand
from scripts import fulla_snapshot


def sample(root):
    source = root / "market_data"
    frames = {
        "stock_daily": {
            "symbol": "A",
            "adjust": "none",
            "date": [date(2026, 1, 5), date(2026, 1, 7)],
            "close": [10.0, 12.0],
        },
        "trading_calendar": {
            "date": pd.date_range("2026-01-05", periods=4),
            "fetch_date": date(2025, 12, 1),
            "is_trading_day": [True, True, True, True],
        },
        "financial_income": {
            "symbol": ["A", "B"],
            "report_date": date(2025, 9, 30),
            "report_type": "1",
            "pub_date": [date(2025, 10, 30), None],
            "net_profit": [5.0, 10.0],
            "operating_revenue": [40.0, 80.0],
            "net_profit_parent": [4.0, 6.0],
            "operating_revenue_yoy": [None, None],
        },
        "repurchase": {
            "symbol": ["A"],
            "announce_date": date(2026, 1, 5),
            "repurchase_amount": 125.0,
            "status": "published",
        },
    }
    for name, values in frames.items():
        path = source / ("daily" if name == "stock_daily" else "meta") / f"{name}.parquet"
        path.parent.mkdir(exist_ok=True, parents=True)
        pd.DataFrame(values).to_parquet(path, index=False)
    sid = fulla_snapshot.build(root, source, minimum=len(frames))
    doc = fulla_snapshot.read_manifest(root, sid)
    coverage = {k: {"rows": n, "state": "ok"} for k, n in doc["metadata"]["rows"].items()}
    manifest = {
        "v2_snapshot_id": sid,
        "routine": {
            "snapshot": sid,
            "through": "2026-01-07",
            "coverage": coverage,
        },
    }
    (root / "manifest.json").write_text(json.dumps(manifest))
    return doc, manifest


def test_profiles_match_contracts_and_every_need_has_a_route():
    full = demand.plan()
    routes = full["routes"]
    planned = routes["primary_replay"] + routes["disclosure_trial"] + routes["supplement_trial"]
    assert sorted(planned) == sorted(full["tables"])
    for project, profile in demand.PROFILES.items():
        assert not set(profile.required).intersection(profile.optional), project
        assert project in full["projects"]
    pair = demand.plan(["market-risk-engine", "short-alpha-admission"], ["money_flow", "option_stats"])
    assert pair["routes"]["trial_with_dependencies"] == ["option_list", "option_daily", "option_stats"]
    money = pair["tables"]["money_flow"]
    assert money["optional"] == ["market-risk-engine"]
    assert money["required"] == ["short-alpha-admission"]
    assert set(money["fields"]) == {"date", "symbol", "net_inflow", "net_mf_volume_shares"}
    assert "money_flow" not in demand.plan(["market-risk-engine"], required_only=True)["tables"]
    with pytest.raises(ValueError):
        demand.plan(["unknown"])
    with pytest.raises(ValueError):
        demand.plan(["qsearch"], ["adj_factor", "unregistered"])


def test_previously_registered_backfills_remain_visible_to_their_consumers():
    from scripts.backfill_upstream_gaps import BACKFILL_SPECS

    plan = demand.plan()
    for spec in BACKFILL_SPECS:
        assert spec.table in plan["tables"]
        for name in set(spec.consumers).intersection(plan["projects"]):
            assert spec.table in plan["projects"][name]["uses"], (name, spec.table)


def test_receipt_check_is_snapshot_bound_and_marks_short_history(tmp_path):
    doc, manifest = sample(tmp_path)
    manifest["routine"]["coverage"]["repurchase"]["state"] = "conflict"
    del doc["metadata"]["field_counts"]  # old snapshots remain usable without inventing column coverage
    report = demand.audit(demand.plan(["short-alpha-admission"]), doc, manifest)
    assert report["field_evidence"] == "unknown"
    uses = report["projects"]["short-alpha-admission"]["uses"]
    assert uses["repurchase"]["issues"] == ["conflict"]
    assert uses["stock_daily"]["missing_years"] == list(range(2021, 2026))
    assert uses["daily_basic"]["issues"] == ["not_published"]
    assert report["mode"] == "inventory" and "partitions" not in report["tables"]["repurchase"]
    manifest["routine"]["snapshot"] = "other"
    with pytest.raises(ValueError, match="snapshot"):
        demand.audit(demand.plan(), doc, manifest)


def test_physical_mode_separates_consumer_fields_and_missing_sessions(tmp_path, monkeypatch):
    doc, manifest = sample(tmp_path)
    before = sorted(tmp_path.rglob("*"))
    monkeypatch.setattr(socket, "create_connection", lambda *a, **k: pytest.fail("network"))
    selected = demand.plan(
        ["short-alpha-admission", "strategy-builder", "factor-compute"],
        ["stock_daily", "financial_income", "repurchase"],
    )
    report = demand.audit(selected, doc, manifest, root=tmp_path)
    projects = report["projects"]
    fc = projects["factor-compute"]["uses"]
    assert "all.operating_revenue_yoy:all_null" in fc["financial_income"]["issues"]
    assert "all.net_profit_cut:absent" in fc["financial_income"]["issues"]
    assert "all.pub_date:undated_rows" in fc["financial_income"]["issues"]
    assert projects["short-alpha-admission"]["uses"]["financial_income"]["issues"] == [
        "all.pub_date:undated_rows"
    ]
    assert not fc["repurchase"]["issues"]  # no daily denominator for events
    assert fc["stock_daily"]["missing_sessions"] == ["2026-01-06"]
    assert projects["strategy-builder"]["uses"]["stock_daily"]["issues"] == ["missing_sessions"]
    assert report["tables"]["stock_daily"]["sessions"] == 2
    assert sorted(tmp_path.rglob("*")) == before


def test_cli_projection_and_rejection_of_corrupt_inputs(tmp_path, capsys):
    doc, manifest = sample(tmp_path)
    capsys.readouterr()
    flags = [
        "--root",
        str(tmp_path),
        "--projects",
        "factor-compute",
        "--datasets",
        "financial_income",
        "--json",
    ]
    assert demand.main([*flags, "--inventory"]) == 2
    inventory = json.loads(capsys.readouterr().out)
    assert inventory["mode"] == "inventory" and inventory["field_evidence"] == "snapshot"
    assert demand.main(flags) == 2
    physical = json.loads(capsys.readouterr().out)
    assert physical["snapshot"] == doc["snapshot_id"]
    assert physical["tables"] == inventory["tables"]
    assert physical["projects"] == inventory["projects"]
    part = next(p for p in doc["partitions"] if p["dataset"] == "financial_income")
    (tmp_path / part["path"] / "_COMMITTED").write_text("invalid")
    with pytest.raises(ValueError, match="Corrupt"):
        demand.audit(demand.plan(["factor-compute"], ["financial_income"]), doc, manifest, root=tmp_path)
    part["path"] = "../wrong"
    with pytest.raises(ValueError, match="partition"):
        demand.audit(demand.plan(), doc, manifest)


def test_fallback_without_statistics(tmp_path):
    path = tmp_path / "sample.parquet"
    pd.DataFrame({"pb": [1.0, None, 2.0]}).to_parquet(path, write_statistics=False, row_group_size=2)
    assert demand.partition_stats(path, ["pb", "turnover_rate_f"]) == {
        "rows": 3,
        "non_null": {"pb": 2},
        "absent": ["turnover_rate_f"],
    }


def test_only_new_version_needs_field_inspection(tmp_path, monkeypatch):
    doc, _ = sample(tmp_path)
    calls = []
    original = fulla_snapshot.partition_stats

    def record(path):
        calls.append(path)
        return original(path)

    monkeypatch.setattr(fulla_snapshot, "partition_stats", record)
    source = tmp_path / "market_data"
    folder = source / "daily/stock_daily"
    folder.mkdir()
    pd.DataFrame({"date": [date(2026, 1, 6)], "symbol": "A", "adjust": "none", "close": 11.0}).to_parquet(
        folder / "extra.parquet"
    )
    sid = fulla_snapshot.build(tmp_path, source, minimum=4)
    assert len(calls) == 1 and "dataset=stock_daily" in str(calls[0])
    old = doc["metadata"]["field_counts"]
    new = fulla_snapshot.read_manifest(tmp_path, sid)["metadata"]["field_counts"]
    assert len(set(new) - set(old)) == len(set(old) - set(new)) == 1
    assert new[calls[0].parent.relative_to(tmp_path).as_posix()]["non_null"]["close"] == 3


@pytest.mark.parametrize("canonical", [False, True])
@pytest.mark.parametrize("available", [True, False])
def test_legacy_shares_are_readable_without_inventing_physical_values(tmp_path, canonical, available):
    sample(tmp_path)
    source = tmp_path / "market_data"
    frame = pd.DataFrame({
        "symbol": ["A"], "date": date(2026, 1, 7), "turnover_rate": 0.01,
        "circulating_shares": 25.0 if available else None,
    })
    if canonical:
        frame["circulating_shares_10k"] = None
    frame.to_parquet(source / "daily/daily_basic.parquet")
    sid = fulla_snapshot.build(tmp_path, source, minimum=5)
    doc = fulla_snapshot.read_manifest(tmp_path, sid)
    coverage = {k: {"rows": n, "state": "ok"} for k, n in doc["metadata"]["rows"].items()}
    manifest = {
        "v2_snapshot_id": sid,
        "routine": {"snapshot": sid, "through": "2026-01-07", "coverage": coverage},
    }
    for root in (None, tmp_path):
        report = demand.audit(demand.plan(["legacy-factors"], ["daily_basic"]), doc, manifest, root=root)
        stats = report["tables"]["daily_basic"]["partitions"]["2026"]
        assert stats["alias_non_null"]["circulating_shares_10k"] == {"circulating_shares": int(available)}
        assert ("circulating_shares_10k" in stats["absent"]) == (not canonical)
        assert not stats["non_null"].get("circulating_shares_10k")
        issues = report["projects"]["legacy-factors"]["uses"]["daily_basic"]["issues"]
        assert ("2026.circulating_shares_10k:all_null" in issues) != available
        assert "2026.circulating_shares_10k:absent" not in issues
