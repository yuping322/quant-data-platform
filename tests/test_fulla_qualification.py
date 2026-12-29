import json
from pathlib import Path

import pytest

from scripts import fulla_qualification as suite


@pytest.mark.parametrize("problem", ["", "failed", "retry"])
def test_all_modes_share_one_download_without_sharing_appends(tmp_path, monkeypatch, problem):
    base = "snap_20261229120000_0123456789"
    (tmp_path / "base-pointer").write_text(base)
    (tmp_path / "base-manifest.json").write_text("{}")
    root = tmp_path / "lake"
    for sub in ("canonical", "market_data", "snapshots", "disclosure_review"):
        (root / sub).mkdir(parents=True)
    (root / "manifest.json").write_text("{}")
    (root / "market_data/original").write_text("ok")
    modes = []

    def run(work, mode, day, promote):
        assert not (work / "market_data/extra").exists()
        assert (work / "market_data/original").read_text() == "ok"
        assert (work / "manifest.json").read_text() == "{}"
        modes.append(mode)
        (work / "market_data/extra").write_text(mode)
        (work / "manifest.json").write_text(mode)
        (work / "catalog").mkdir()
        if problem == "failed" and mode == "weekly":
            raise RuntimeError("sensitive")
        state = "partial" if problem == "retry" and mode == "daily" else "ok"
        return {
            "mode": mode,
            "snapshot": mode,
            "source_snapshot": base,
            "coverage": {"A": {"rows": 2, "state": state}},
        }

    def stage(work, lake, archive, temp, *, preview):
        assert preview and not (work / "catalog").exists()

    monkeypatch.setattr(suite.fulla_cycle, "run", run)
    monkeypatch.setattr(suite.fulla_release, "stage", stage)
    monkeypatch.setattr(suite.fulla_snapshot, "verify", lambda *args: None)
    monkeypatch.setattr(suite.fulla_release, "check_base", lambda *args: None)
    report = tmp_path / "reports"
    if problem:
        with pytest.raises(ValueError, match="incomplete modes"):
            suite.qualify(root, tmp_path, "test", report)
    else:
        suite.qualify(root, tmp_path, "test", report)
    assert modes == ["daily", "weekly", "monthly"]
    assert "sensitive" not in report.read_text()
    assert len(json.loads(report.read_text())["failed"]) == int(bool(problem))
    assert (root / "manifest.json").read_text() == "{}"
    workflow = (Path(__file__).parents[1] / ".github/workflows/routine-data-update.yml").read_text()
    assert "inputs.mode == 'all' && (!inputs.verify_main || !inputs.dry_run)" in workflow
