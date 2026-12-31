"""Count verified, scheduled production executions separately from manual replays."""

from __future__ import annotations

import json
import os
import re
from datetime import date, datetime
from pathlib import Path
from zoneinfo import ZoneInfo

from scripts.fulla_release import SID, sid, validate_receipt
from scripts.fulla_sessions import APIS, sessions
from scripts.fulla_status import classify

SH = ZoneInfo("Asia/Shanghai")
MODES = {"daily", "weekly", "monthly"}
READBACK = {"stock_daily", "etf_hist", "adj_factor", "stock_valuation", "stk_limit_price", "money_flow"}


def proof(report, receipt, manifest, *, release, commit, run, event, verified):
    """Only the post-publish workflow step can supply a verified scheduled run."""
    if (
        event != "schedule"
        or report["mode"] not in MODES
        or not re.fullmatch(r"routine-lake-v2-r[0-9]+", release)
        or not re.fullmatch(r"[a-f0-9]{40}", commit)
        or not re.fullmatch(r"[1-9][0-9]*-[1-9][0-9]*", run)
        or verified.tzinfo is None
    ):
        raise ValueError("Expected a scheduled production run at an immutable ref")
    state = validate_receipt(manifest, receipt)
    snapshot = manifest["snapshot_id"]
    feed, gate = report["daily"], report["gate"]
    through = feed["through"]
    health = classify(report["coverage"])
    if (
        not SID.fullmatch(snapshot)
        or snapshot != report["snapshot"]
        or gate["snapshot"] != snapshot
        or gate["by_table"] != manifest["metadata"]["rows"]
        or feed["ok"] is not True
        or feed["mode"] != report["mode"]
        or state["coverage"] != report["coverage"]
        or health["retry"]
        or health["missing"]
        or set(gate["latest"]) != READBACK
        or set(feed["tables"]) != set(APIS)
        or any(
            gate["latest"][name]["day"] != feed["tables"][name]["through"]
            or gate["latest"][name]["rows"] <= 0
            for name in READBACK
        )
        or gate["latest"]["stock_daily"]["day"] != through
        or state["through"] != through
        or date.fromisoformat(through) > verified.astimezone(SH).date()
    ):
        raise ValueError("Unverified or inconsistent production result")
    # A weekend run can legitimately have no new market date. A day already
    # backfilled manually, or repeated on a retry, earns no new daily credit.
    added = feed["tables"]["stock_daily"]["appended"].get(through, 0)
    if added and (added != gate["latest"]["stock_daily"]["rows"] or report["source_snapshot"] == snapshot):
        raise ValueError("Unverified session advance")
    return {
        "release": release,
        "commit": commit,
        "run": run,
        "event": event,
        "snapshot": snapshot,
        "session": through,
        "mode": report["mode"],
        "advanced": bool(added),
        "verified_at": verified.astimezone(SH).isoformat(),
        "review": health["review"],
        "fallback": health["fallback"],
    }


def progress(records, days, commit):
    """Calendar gaps break a streak. A retry, a holiday or a new release cannot extend it."""
    expected = sorted(set(days))
    calendar = set(expected)
    observed = set()
    weekly = monthly = 0
    for item in records:
        if (
            item["commit"] != commit
            or item["event"] != "schedule"
            or item["session"] not in calendar
            or not SID.fullmatch(item["snapshot"])
            or item["mode"] not in MODES
        ):
            continue
        weekly += item["mode"] == "weekly"
        monthly += item["mode"] == "monthly"
        if item["mode"] == "daily" and item["advanced"] is True:
            observed.add(item["session"])
    streak = longest = 0
    for day in expected:
        streak = streak + 1 if day in observed else 0
        longest = max(longest, streak)
    return {
        "consecutive_sessions": streak,
        "longest": longest,
        "weekly": weekly,
        "monthly": monthly,
        "completed": bool(longest >= 5 and weekly and monthly),
    }


def main():
    env = os.environ
    root = Path(env["LOCAL_LAKE_DIR"])
    current = sid((root / "snapshots/CURRENT").read_bytes())
    manifest = json.loads((root / "snapshots" / f"{current}.json").read_bytes())
    report = json.loads(Path(env["REPORT_JSON"]).read_bytes())
    record = proof(
        report,
        (root / "manifest.json").read_bytes(),
        manifest,
        release=env["RUN_REF"],
        commit=env["WRITER_COMMIT"],
        run=f"{env['GITHUB_RUN_ID']}-{env['GITHUB_RUN_ATTEMPT']}",
        event=env["GITHUB_EVENT_NAME"],
        verified=datetime.now(SH),
    )
    through = date.fromisoformat(record["session"])
    days = sessions(root / "market_data", through, record["session"])
    for name, info in report["daily"]["tables"].items():
        eligible = (
            days[-5:] if name == "north_money" else days[-2:-1] if name == "margin_trading" else days[-1:]
        )
        if info["through"] not in eligible:
            raise ValueError(f"Unexpected session for {name}")
    folder = Path(env["RUNNER_TEMP"]) / "routine-evidence"
    path = folder / f"{record['run']}.json"
    with path.open("x", encoding="utf-8") as stream:
        json.dump(record, stream, sort_keys=True, allow_nan=False)
    history = [json.loads(p.read_bytes()) for p in folder.glob("*.json")]
    result = progress(history, days, record["commit"])
    with Path(env["GITHUB_STEP_SUMMARY"]).open("a", encoding="utf-8") as out:
        out.write(
            f"\n### Scheduled production · {record['release']}\n"
            f"Through {through} · consecutive sessions {result['consecutive_sessions']} "
            f"· longest {result['longest']} / 5 · weekly {result['weekly']} · monthly {result['monthly']} "
            f"· completed {result['completed']}\n"
        )


if __name__ == "__main__":
    main()
