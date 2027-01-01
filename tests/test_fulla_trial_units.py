import json
from datetime import date
from types import SimpleNamespace

import pandas as pd
import pytest

from scripts import fulla_metrics, fulla_snapshot, fulla_supplement, fulla_trial
from scripts.fulla_sessions import UNIT_VERSION

SPOT = "market_spot"
BLOCK = "block_deal_summary"


@pytest.fixture(autouse=True)
def offline(monkeypatch):
    def provider(**kwargs):
        return SimpleNamespace(_call=lambda *_a, **_k: pytest.fail("unexpected provider call"))

    monkeypatch.setattr(fulla_supplement, "TushareProvider", provider)


def sample(root, *, version=UNIT_VERSION, rate=5.0, close=5.0):
    days = [date(2024, 1, 3), date(2024, 1, 18)]
    source = root / "market_data"
    for name, fields in {
        "trading_calendar": {"is_trading_day": True},
        "stock_daily": {"symbol": "A", "close": 5.0, "adjust": "none"},
        "stock_valuation": {
            "symbol": "A",
            "turnover_ratio": 0.05,
            "total_shares": 100,
            "circulating_shares": 80,
            "_unit_version": version,
        },
        SPOT: {"symbol": "A", "turnover_rate": rate, "close": close},
        "block_trade": {
            "symbol": "A",
            "price": 6.0,
            "volume": 100000,
            "amount": 600000.0,
            "_unit_version": version,
        },
        BLOCK: {"total_amount": 60.0, "premium_amount": 60.0, "discount_amount": 0.0},
    }.items():
        path = source / "daily" / f"{name}.parquet"
        path.parent.mkdir(parents=True, exist_ok=True)
        pd.DataFrame({"date": days, **fields}).to_parquet(path, index=False)
    return {
        "snapshot_id": "example",
        "status": "COMMITTED",
        "metadata": {"fulla_files": fulla_snapshot.inventory(source)[1]},
    }


@pytest.mark.parametrize("mode,names,count", [("weekly", [SPOT, BLOCK], 1), ("monthly", [BLOCK], 2)])
def test_preview_converts_only_current_window_and_preserves_original(
    tmp_path, monkeypatch, mode, names, count
):
    manifest = sample(tmp_path)
    pointer = tmp_path / "snapshots/CURRENT"
    pointer.parent.mkdir()
    pointer.write_text("original")
    verify = fulla_snapshot.verify
    snapshots = []

    def check(root, source, **kwargs):
        result = verify(root, source, **kwargs)
        snapshots.append(result["snapshot"])
        for parent in ("stock_valuation", "block_trade", "stock_daily"):
            rel = f"daily/{parent}.parquet"
            if (source / rel).exists():
                assert fulla_snapshot.digest(source / rel) == manifest["metadata"]["fulla_files"][rel]
        return result

    monkeypatch.setattr(fulla_snapshot, "verify", check)
    fulla_trial.trial(tmp_path, mode, names, manifest)
    report = json.loads((tmp_path / "trial.json").read_text())
    preview = report["unit_preview"]
    assert len(snapshots) == len(set(snapshots)) == 2
    assert preview["snapshot_verified"]
    assert set(preview["metrics"]) == set(preview["rerun"]) == set(names)
    for name in names:
        assert report["coverage"][name]["state"] == "conflict"
        assert report["supplement"][name]["existing_key_changes"] == count
        assert report["review_counts"][name]["unique_pairs"] == count
        assert name in report["health"]["review"]
        parent = "stock_valuation" if name == SPOT else "block_trade"
        metrics = preview["metrics"][name]
        assert metrics["converted_rows"] == metrics["unit_verified_rows"] == count
        assert metrics["unit_evidence_counts"] == {parent: count}
        assert preview["rerun"][name] == {"state": "ok", "added": 0, "held": 0}
    assert pointer.read_text() == "original"
    assert fulla_snapshot.inventory(tmp_path / "market_data")[1] == manifest["metadata"]["fulla_files"]
    assert not (tmp_path / "canonical").exists()


@pytest.mark.parametrize("version,changes", [(None, {"turnover_rate": 1}), (UNIT_VERSION, {"close": 1})])
def test_missing_unit_evidence_or_other_revision_stays_in_review(tmp_path, version, changes):
    manifest = sample(tmp_path, version=version, close=4.0 if version else 5.0)
    fulla_trial.trial(tmp_path, datasets=[SPOT], manifest=manifest)
    report = json.loads((tmp_path / "trial.json").read_text())
    preview = report["unit_preview"]
    assert preview["snapshot_verified"]
    assert preview["metrics"][SPOT]["converted_rows"] == int(bool(version))
    assert preview["metrics"][SPOT]["unverified_unit_rows"] == int(not version)
    assert preview["rerun"][SPOT]["state"] == "conflict"
    assert preview["rerun"][SPOT]["changed_fields"] == changes


@pytest.mark.parametrize(
    "names,committed,rate",
    [([SPOT], False, 5.0), ([SPOT], True, 0.05), ([SPOT, "share_structure"], True, 5.0)],
)
def test_other_trials_skip_preview(tmp_path, monkeypatch, names, committed, rate):
    manifest = sample(tmp_path, rate=rate)
    monkeypatch.setattr(fulla_trial, "_unit_preview", lambda *_: pytest.fail("unrequested preview"))
    fulla_trial.trial(tmp_path, datasets=names, manifest=manifest if committed else None)
    assert "unit_preview" not in json.loads((tmp_path / "trial.json").read_text())


@pytest.mark.parametrize(
    "step,module,method",
    [
        ("enrich_history", fulla_metrics, "enrich_history"),
        ("rerun", fulla_supplement, "update"),
        ("snapshot", fulla_snapshot, "verify"),
    ],
)
def test_preview_failure_is_classified_without_overwriting_original(
    tmp_path, monkeypatch, capsys, step, module, method
):
    original = getattr(module, method)
    calls = 0

    def fail(*args, **kwargs):
        nonlocal calls
        calls += 1
        if calls == 1 and step != "enrich_history":
            return original(*args, **kwargs)
        raise ValueError("private upstream message")

    monkeypatch.setattr(module, method, fail)
    fulla_trial.trial(tmp_path, datasets=[SPOT], manifest=sample(tmp_path))
    raw = (tmp_path / "trial.json").read_text()
    assert "private upstream message" not in raw + capsys.readouterr().out
    report = json.loads(raw)
    assert report["coverage"][SPOT]["state"] == "conflict"
    preview = report["unit_preview"]
    assert preview["error"] == "ValueError"
    assert preview["failed_step"] == step
    assert not preview["snapshot_verified"]
