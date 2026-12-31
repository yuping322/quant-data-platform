import json
from datetime import datetime, timezone

import pytest

from scripts.fulla_stability import APIS, READBACK, progress, proof

DAYS = ["2026-12-24", "2026-12-25", "2026-12-28", "2026-12-29", "2026-12-30", "2026-12-31"]
SID = "snap_20261231030201_abc1234567"
COMMIT = "a" * 40


def _proof(*, event="schedule", mode="daily", added=10, bad=False):
    coverage = {n: {"rows": 10, "state": "ok"} for n in APIS}
    manifest = {"snapshot_id": SID, "metadata": {"rows": dict.fromkeys(APIS, 10)}}
    day = DAYS[-1]
    receipt = json.dumps(
        {"v2_snapshot_id": SID, "routine": {"snapshot": SID, "coverage": coverage, "through": day}},
        allow_nan=False,
    )
    report = {
        "daily": {
            "through": day,
            "mode": mode,
            "ok": True,
            "tables": {n: {"through": day, "appended": {day: added}} for n in APIS},
        },
        "snapshot": SID,
        "source_snapshot": "previous",
        "mode": mode,
        "coverage": coverage,
        "gate": {
            "snapshot": SID,
            "by_table": manifest["metadata"]["rows"],
            "latest": {n: {"day": day, "rows": 10} for n in READBACK},
        },
    }
    if bad:
        report["gate"]["latest"].pop("etf_hist")
    return proof(
        report,
        receipt,
        manifest,
        release="routine-lake-v2-r7",
        commit=COMMIT,
        run="87-1",
        event=event,
        verified=datetime(2026, 12, 31, 10, tzinfo=timezone.utc),
    )


def test_schedule_rejects_manual_or_unverified():
    for params in [{"event": "workflow_dispatch"}, {"added": 9}, {"bad": True}]:
        with pytest.raises(ValueError):
            _proof(**params)


def test_calendar_streak_separates_retries_and_modes():
    sample = _proof()
    rows = [dict(sample, session=d) for d in [DAYS[0], DAYS[1], *DAYS[3:]]]
    rows.extend([_proof(mode="weekly", added=0), _proof(mode="monthly", added=0), sample])
    for change in [{"event": "workflow_dispatch"}, {"advanced": False}, {"commit": "b" * 40}]:
        assert progress([*rows, dict(sample, session=DAYS[2], **change)], DAYS, COMMIT)["longest"] == 3
    rows.append(dict(sample, session=DAYS[2]))
    result = progress(rows, DAYS, COMMIT)
    assert result["consecutive_sessions"] == 6
    assert result["weekly"] == result["monthly"] == 1 and result["completed"]
    assert not progress([r for r in rows if r["mode"] != "weekly"], DAYS, COMMIT)["completed"]
