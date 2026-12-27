"""Exercise the actual schedule decision with simulated GitHub responses."""

import json
import subprocess
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
import yaml

WORKFLOWS = Path(__file__).parents[1] / ".github" / "workflows"
WORKFLOW = WORKFLOWS / "routine-data-update.yml"


@pytest.mark.parametrize(
    ("cron", "primary"),
    [("37 20 * * 1-5", "17 11 * * 1-5"), ("37 11 * * 6", "17 2 * * 6")],
)
@pytest.mark.parametrize(
    ("outcome", "expected"),
    [("success", "no"), ("failure", "yes"), ("stale", "yes"), ("unavailable", "yes"), ("absent", "yes")],
)
def test_retry_only_after_missed_or_failed_primary(tmp_path, monkeypatch, cron, primary, outcome, expected):
    doc = yaml.safe_load(WORKFLOW.read_text())
    script = doc["jobs"]["decide"]["steps"][0]["run"]
    code = script.split("<<'PYTHON'\n")[1].split("\nPYTHON")[0]
    output = tmp_path / "output"
    monkeypatch.setenv("GITHUB_OUTPUT", str(output))
    monkeypatch.setenv("GITHUB_REPOSITORY", "example/repo")
    monkeypatch.setenv("CRON", cron)

    def fake_api(*args, **kwargs):
        if outcome == "unavailable":
            raise subprocess.TimeoutExpired("gh", 45)
        stamp = datetime.now(timezone.utc) - timedelta(days=2 if outcome == "stale" else 0)
        row = {
            "display_title": f"FullA v2 · {primary}",
            "conclusion": "failure" if outcome == "failure" else "success",
            "created_at": stamp.isoformat(),
        }
        return json.dumps({"workflow_runs": [] if outcome == "absent" else [row]})

    monkeypatch.setattr(subprocess, "check_output", fake_api)
    exec(compile(code, str(WORKFLOW), "exec"), {})
    assert output.read_text().strip() == f"run={expected}"


def test_only_one_scheduled_writer_and_immutable_runtime():
    assert not (WORKFLOWS / "stable-fulla.yml").exists()
    text = WORKFLOW.read_text()
    assert "ref: refs/tags/routine-lake-v2-" in text
    assert 'test "$(git rev-parse HEAD)"' in text
    assert "cancel-in-progress: false" in text
    assert text.index("cmp - \"$RUNNER_TEMP/base-pointer\"") < text.index(
        'rclone copyto "${LOCAL_LAKE_DIR}/snapshots/CURRENT"'
    )


def test_verified_release_is_the_default_for_all_events():
    job = yaml.safe_load(WORKFLOW.read_text())["jobs"]["update-lake"]
    steps = job["steps"]
    checkouts = [s for s in steps if s.get("uses", "").startswith("actions/checkout@")]
    assert len(checkouts) == 1 and "if" not in checkouts[0]
    ref = checkouts[0]["with"]["ref"]
    env = next(s["env"] for s in steps if s.get("name") == "Log checked-out release")
    assert ref == "refs/tags/" + env["RESOLVED_REF"]
    assert env["RESOLVED_REF"] == "routine-lake-v2-r3"
    assert env["EXPECTED_SHA"] == "ae2d02364e79e7ab54b5cbd573530eb2a70e9c85"
    assert job["timeout-minutes"] > sum(s.get("timeout-minutes", 0) for s in steps)
