"""Exercise the actual schedule decision with simulated lake receipts."""

import json
import re
import subprocess
from datetime import datetime
from pathlib import Path

import pytest
import yaml

from qdata.contracts import DEFAULT_CONTRACTS
from scripts import fulla_health, fulla_release

WORKFLOWS = Path(__file__).parents[1] / ".github" / "workflows"
WORKFLOW = WORKFLOWS / "routine-data-update.yml"


@pytest.mark.parametrize(
    ("outcome", "expected"),
    [
        ("success", True),
        ("failed", False),
        ("stale", False),
        ("weekly", False),
        ("monthly", False),
        ("deferred", False),
        ("missing", False),
        ("moved", False),
        ("disclosures", False),
        ("retry_windows", False),
        ("before_weekly", True),
        ("after_weekly", False),
    ],
)
def test_retry_only_after_missed_or_failed_primary(monkeypatch, outcome, expected):
    sid = "snap_20261229101213_aabbccddee"
    coverage = {c.name: {"rows": 1, "state": "ok"} for c in DEFAULT_CONTRACTS.list()}
    state = {
        "snapshot": sid,
        "coverage": coverage,
        "through": "2026-12-29",
        "weekly": "2026-12-26",
        "monthly": "2026-12-05",
    }
    now = datetime(2026, 12, 30, 4, 37)
    if outcome in {"before_weekly", "after_weekly"}:
        now = datetime(2027, 1, 2, 4 if outcome == "before_weekly" else 19, 37)
    if outcome == "failed":
        coverage["stock_daily"]["state"] = "failed"
    if outcome == "missing":
        del coverage["stock_daily"]
    if outcome in {"weekly", "monthly"}:
        state[outcome] = "2026-11-01"
    if outcome in {"deferred", "disclosures", "retry_windows"}:
        state[outcome] = ["pending"]
    doc = {
        "snapshot_id": sid,
        "status": "COMMITTED",
        "partitions": [{}],
        "metadata": {"rows": dict.fromkeys(coverage, 1), "fulla_files": {"meta/test.parquet": "a" * 64}},
    }
    files = {
        "lake/snapshots/CURRENT": sid.encode(),
        "lake/snapshots/" + sid + ".json": json.dumps(doc).encode(),
        "lake/manifest.json": json.dumps({"v2_snapshot_id": sid, "routine": state}).encode(),
    }

    def sessions(lake, doc, cutoff):
        if outcome == "moved":
            files["lake/snapshots/CURRENT"] = b"moved"
        assert (cutoff - now.date()).days == int(now.hour >= 16)
        return {"stock_daily": "2026-12-28" if outcome == "stale" else "2026-12-29"}

    monkeypatch.setattr(fulla_health, "verify_sessions", sessions)
    assert fulla_release.healthy("lake", now, reader=lambda cmd, path: files[path]) == expected


def test_decision_errors_cannot_suppress_backup(tmp_path, monkeypatch):
    output = tmp_path / "output"
    monkeypatch.setenv("GITHUB_OUTPUT", str(output))
    monkeypatch.setenv("GDRIVE_LAKE_PATH", "lake")
    monkeypatch.setattr("sys.argv", ["fulla_release", "retry"])

    def unavailable(*args):
        raise OSError()

    monkeypatch.setattr(fulla_release, "healthy", unavailable)
    fulla_release.main()
    assert output.read_text().strip() == "run=yes"
    text = WORKFLOW.read_text()
    assert "display_title" not in text and "needs.decide.outputs.run != 'no'" in text
    assert text.count("37 20 * * 1-5") >= 2 and text.count("37 11 * * 6") >= 2


def test_only_one_scheduled_writer_and_immutable_runtime():
    assert not (WORKFLOWS / "stable-fulla.yml").exists()
    text = WORKFLOW.read_text()
    assert "ref: refs/tags/routine-lake-v2-" in text
    assert 'test "$(git rev-parse HEAD)"' in text
    assert "cancel-in-progress: false" in text
    assert text.index('cmp - "$RUNNER_TEMP/base-pointer"') < text.index(
        'rclone copyto "${LOCAL_LAKE_DIR}/snapshots/CURRENT"'
    )


def test_verified_release_is_the_default_for_all_events():
    job = yaml.safe_load(WORKFLOW.read_text())["jobs"]["update-lake"]
    steps = job["steps"]
    checkouts = [s for s in steps if s.get("uses", "").startswith("actions/checkout@")]
    verify, release = checkouts
    assert "inputs.verify_main && inputs.dry_run" in verify["if"]
    assert "github.ref == 'refs/heads/main'" in job["if"]
    assert "github.repository == 'yuping322/quant-data-platform'" in job["if"]
    assert verify["with"]["ref"] == "${{ github.sha }}"
    assert all(not s["with"]["persist-credentials"] for s in checkouts)
    assert "!inputs.verify_main" in release["if"]
    publish = next(s for s in steps if s.get("id") == "publish")
    assert "!inputs.verify_main && !inputs.dry_run" in publish["if"]
    ref = release["with"]["ref"]
    env = next(s["env"] for s in steps if s.get("name") == "Log checked-out release")
    assert ref == "refs/tags/" + env["RESOLVED_REF"]
    assert env["RESOLVED_REF"] == "routine-lake-v2-r7"
    assert env["EXPECTED_SHA"] == "be24b9963339324a18e3573a706098b4bd0ad8bf"
    decision = yaml.safe_load(WORKFLOW.read_text())["jobs"]["decide"]["steps"]
    assert decision[0]["with"]["ref"] == ref
    assert decision[1]["env"]["EXPECTED_SHA"] == env["EXPECTED_SHA"]
    assert "python -m scripts.fulla_release stage" in publish["run"]
    assert "sparse-checkout" not in WORKFLOW.read_text()


def test_scheduled_catch_up_and_retry_gate_after_publication():
    text = WORKFLOW.read_text()
    assert text.index("fulla_status --schedule") < text.index("scripts.fulla_cycle")
    assert text.index("Published and verified") < text.index("fulla_status --check")
    assert text.index("Upload run report artifact") < text.index("fulla_status --check")
    assert text.index("fulla_status --check") < text.index("failure() && !inputs.dry_run")
    assert "scripts/fulla-constraints.txt" in text


def test_all_fulla_shell_blocks_parse():
    for name in [
        "routine-data-update",
        "fulla-trial",
        "verify-fulla-feeds",
        "fulla-status",
        "fulla-history",
        "fulla-backfill",
        "fulla-recover",
        "lake-inventory",
        "prepare-fulla-v2",
        "fulla-baseline",
    ]:
        doc = yaml.safe_load((WORKFLOWS / (name + ".yml")).read_text())
        for job in doc["jobs"].values():
            for step in job["steps"]:
                if "run" in step:
                    subprocess.run(["bash", "-n"], input=step["run"], check=True, text=True)


def test_drive_request_rates_bounded_across_simultaneous_downloads():
    for name in ("fulla-trial", "verify-fulla-feeds", "fulla-status"):
        doc = yaml.safe_load((WORKFLOWS / (name + ".yml")).read_text())
        for job in doc["jobs"].values():
            for step in job["steps"]:
                env = step.get("env", {})
                if "RCLONE_CONF" in env:
                    assert 0 < int(env["RCLONE_TPSLIMIT"]) <= 6
    for name in ("routine-data-update", "fulla-backfill"):
        doc = yaml.safe_load((WORKFLOWS / (name + ".yml")).read_text())
        job = list(doc["jobs"].values())[-1]
        steps = job["steps"]
        reader = next(step["run"] for step in steps if "canonical_pid" in step.get("run", ""))
        assert "--tpslimit 4 " in reader and "--transfers 8 " in reader
        assert reader.index("trap 'if kill") < reader.index('wait "$canonical_pid"')
        assert "snapshots/receipts/$sid.json" in reader
        publisher = next(s for s in steps if s.get("id") == "publish")
        restore = steps[steps.index(publisher) + 1]
        assert f"+ {job['timeout-minutes']} * 60" in steps[0]["run"]
        for heavy in (False, True) if name == "fulla-backfill" else (False,):
            def resolve(value, group=1 if heavy else 2):
                return re.sub(
                    r"\$\{\{ inputs\.transfer_heavy && (\d+) \|\| (\d+) \}\}",
                    lambda m: m.group(group),
                    str(value),
                )

            applicable = steps
            if heavy:
                guard = next(step for step in steps if step.get("if") == "inputs.transfer_heavy")
                assert 'test -z "$CHECKPOINT$CHECKPOINT_COMMIT$CHECKPOINT_PARTS"' in guard["run"]
                cache = next(step for step in steps if step.get("id") == "cache")
                assert cache["if"] == "inputs.checkpoint != ''"
                applicable = [s for s in steps if s != cache and "steps.cache.outcome" not in s.get("if", "")]
                assert len(applicable) == len(steps) - 2
            assert sum(int(resolve(s.get("timeout-minutes", 0))) for s in applicable) < 325
            reserve = int(resolve(publisher["run"]).split("< ", 1)[1].split()[0])
            transfer = int(resolve(publisher["timeout-minutes"]))
            recovery = int(resolve(restore["timeout-minutes"]))
            assert reserve >= transfer + recovery + 5
            if heavy:
                assert transfer >= 100 and recovery >= 60
        assert publisher["run"].index("RELEASE_DEADLINE") < publisher["run"].index("rclone")
        tail = steps[steps.index(restore) + 1:]
        if name == "fulla-backfill":
            archive = tail.pop(0)
            assert "steps.publish.outcome == 'success'" in archive["if"]
            assert "staged_rows_verified==.staged_total" in archive["run"]
            assert archive["run"].index('cmp - "$LOCAL_LAKE_DIR/$staged"') < archive["run"].index("moveto")
        cleanup = tail[0]
        assert cleanup["if"] == "always()" and "unlink" in cleanup["run"]


def test_private_review_payloads_and_incremental_checkpoints():
    job = yaml.safe_load((WORKFLOWS / "fulla-backfill.yml").read_text())["jobs"]["backfill"]
    steps = job["steps"]
    review = next(s for s in steps if "quarantined" in s.get("name", ""))
    assert "!inputs.dry_run" in review["if"]
    assert "--immutable" in review["run"] and "--one-way" in review["run"]
    assert '--baseline "$RUNNER_TEMP/already-packed"' in str(steps)
    assert "_staging/backfill_20261229/stock_suspend.parquet" in str(steps)
    assert not yaml.safe_load((WORKFLOWS / "ci.yml").read_text())["jobs"]["with-sources"].get(
        "continue-on-error"
    )


def test_scheduled_proof_only_after_verified_publish_with_scoped_credentials():
    steps = yaml.safe_load(WORKFLOW.read_text())["jobs"]["update-lake"]["steps"]
    proof = next(s for s in steps if "scripts.fulla_stability" in s.get("run", ""))
    assert proof["if"] == "success() && github.event_name == 'schedule' && steps.publish.outcome == 'success'"
    names = [s.get("name") for s in steps]
    assert names.index("Check individual sources for retry") < steps.index(proof)
    assert names.index("Remove private Drive configuration") < names.index("Publish run summary")
    code = proof["run"]
    assert "trap " in code and 'unlink "$RCLONE_CONFIG"' in code
    assert code.index("unset RCLONE_CONF") < code.index("rclone mkdir")
    assert 'WRITER_COMMIT=$(git rev-parse HEAD)' in code
    assert '/routine-evidence/$RUN_REF' in code
    assert code.index("snapshots/CURRENT") < code.index("scripts.fulla_stability") < code.index("--immutable")
    assert 'rclone cat "$archive/$name" | cmp - "$local_dir/$name"' in code
