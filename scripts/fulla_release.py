"""Verify FullA release boundaries. The Actions concurrency group serializes live writers.

Use "restore" with RELEASE_ARCHIVE=_backup/releases/<run>-<attempt> to recover
a stopped compatibility transfer while the old snapshot is still active.
Never change an active pointer here. Restore only versions named in the journal.
"""

from __future__ import annotations

import argparse
import ast
import hashlib
import json
import os
import re
import shutil
import subprocess
import time
from datetime import date, datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from zipfile import ZIP_STORED, ZipFile
from zoneinfo import ZoneInfo

SID = re.compile(r"snap_[0-9]{14}_[0-9a-f]{10}")
SHARD = re.compile(r"[a-z]\w*/[a-z]\w*(?:/[A-Za-z0-9][\w.-]*)?\.parquet")
POINTER = "snapshots/CURRENT"
RECEIPT = "manifest.json"


def remote(*args):
    return subprocess.check_output(["rclone", *map(str, args), "--retries", "5"])


def sid(raw):
    name = raw.decode().strip()
    if not SID.fullmatch(name):
        raise ValueError("Invalid FullA snapshot id")
    return name


def snapshot(doc, name):
    if doc["snapshot_id"] != name or doc["status"] != "COMMITTED" or not doc["partitions"]:
        raise ValueError("Incorrect or incomplete snapshot")
    files = doc["metadata"]["fulla_files"]
    if not files or any(
        not SHARD.fullmatch(p) or not re.fullmatch("[0-9a-f]{64}", h) for p, h in files.items()
    ):
        raise ValueError("Invalid shard inventory")
    return files


def validate_receipt(doc, raw):
    receipt = json.loads(raw)
    state = receipt["routine"]
    if receipt["v2_snapshot_id"] != doc["snapshot_id"] or state["snapshot"] != doc["snapshot_id"]:
        raise ValueError("Receipt baseline mismatch")
    if {k: t["rows"] for k, t in state["coverage"].items() if t["rows"]} != doc["metadata"]["rows"]:
        raise ValueError("Receipt row totals mismatch")
    return state


def receipt_path(lake, name):
    # Keep receipts out of the directory scanned for snapshot manifests.
    if not SID.fullmatch(name):
        raise ValueError("Invalid receipt id")
    return f"{lake}/snapshots/receipts/{name}.json"


def read_receipt(lake, doc, *, reader=None):
    """Use the mirror for same-snapshot retry updates and the pinned copy during a cutover."""
    reader = reader or remote
    raw = reader("cat", f"{lake}/{RECEIPT}")
    if json.loads(raw).get("v2_snapshot_id") != doc["snapshot_id"]:
        raw = reader("cat", receipt_path(lake, doc["snapshot_id"]))
    validate_receipt(doc, raw)
    return raw


def seal_receipts(lake, pointer, backup, previous, candidate):
    """Freeze the outgoing retry state and verify the new receipt before any shard changes."""
    base = sid(pointer)
    target = candidate["snapshot_id"]
    before = (backup / "previous.json").read_bytes()
    mirrored = remote("cat", f"{lake}/{RECEIPT}")
    if mirrored != before:
        # An interrupted writer may have advanced only the compatibility mirror.
        # Only repair a byte-for-byte match to a verified, staged release.
        other = json.loads(mirrored)["v2_snapshot_id"]
        if other == base or remote("cat", receipt_path(lake, other)) != mirrored:
            raise ValueError("Unrelated receipt change")
        validate_receipt(json.loads(remote("cat", f"{lake}/snapshots/{other}.json")), mirrored)
        if read_receipt(lake, previous) != before:
            raise ValueError("Baseline receipt changed")
        if remote("cat", f"{lake}/{POINTER}") != pointer or remote("cat", f"{lake}/{RECEIPT}") != mirrored:
            raise ValueError("Production baseline changed")
        remote("copyto", backup / "previous.json", f"{lake}/{RECEIPT}", "--checksum")
    check_base(lake, pointer, before)
    # Reusing a data snapshot can change its advisory retry state. Freeze that
    # state only when leaving this snapshot. Never change any inactive receipt.
    if base != target:
        for name, source, flags in [
            (base, backup / "previous.json", []),
            (target, backup / "candidate.json", ["--immutable"]),
        ]:
            dest = receipt_path(lake, name)
            remote("copyto", source, dest, "--checksum", *flags)
            if remote("cat", dest) != source.read_bytes():
                raise ValueError("Versioned receipt verification failed")


def healthy(lake, now, *, reader=remote):
    """A backup is redundant only with verified day coverage AND a complete receipt."""
    from qdata.contracts import DEFAULT_CONTRACTS
    from scripts.fulla_health import verify_sessions
    from scripts.fulla_status import classify, scheduled_mode

    pointer = reader("cat", f"{lake}/{POINTER}")
    name = sid(pointer)
    doc = json.loads(reader("cat", f"{lake}/snapshots/{name}.json"))
    snapshot(doc, name)
    raw = read_receipt(lake, doc, reader=reader)
    state = validate_receipt(doc, raw)
    if set(state["coverage"]) != {c.name for c in DEFAULT_CONTRACTS.list()}:
        return False
    health = classify(state["coverage"])
    pending = ("wide_retry", "disclosures", "retry_windows", "deferred", "disclosure_pages")
    if health["retry"] or health["missing"] or any(state.get(key) for key in pending):
        return False
    # Friday's early-Saturday backup precedes the weekly primary at 10:17.
    scheduled = now.date() - timedelta(days=int(now.weekday() == 5 and (now.hour, now.minute) < (10, 17)))
    if scheduled_mode("daily", scheduled, state) != "daily":
        return False
    # verify_sessions considers sessions strictly before cutoff. Match fulla_sessions.update.
    cutoff = now.date() + timedelta(days=int(now.hour >= 16))
    days = verify_sessions(lake, doc, cutoff)
    return (
        days["stock_daily"] == state["through"]
        and reader("cat", f"{lake}/{POINTER}") == pointer
        and read_receipt(lake, doc, reader=reader) == raw
    )


def _raw_contract(revision, path):
    """Compare the full request and normalizer, never import code from an older checkout."""
    blob = subprocess.check_output(["git", "show", f"{revision}:{path}"])
    tree = ast.parse(blob)
    # Batch orchestration, receipt handling and market scope always run from current main.
    orchestration = {"run_backfill", "main", "_render_markdown", "_strict_mainland", "backfill_daily_basic"}
    return [
        ast.dump(node)
        for node in tree.body
        if not (isinstance(node, ast.FunctionDef) and node.name in orchestration)
    ]


def _page_commit(env):
    """Only raw historical pages can cross a release. Never execute prior code."""
    current = env["GITHUB_SHA"]
    previous = env.get("CHECKPOINT_COMMIT")
    if not previous:
        return current
    if env["TABLES"] != "daily_basic" or not re.fullmatch("[a-f0-9]{40}", previous):
        raise ValueError("Expected a full main SHA for daily_basic")
    if subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip() != current:
        raise ValueError("Wrong checkpoint checkout")
    subprocess.run(["git", "merge-base", "--is-ancestor", previous, current], check=True)
    dependencies = [
        "src",
        "pyproject.toml",
        "scripts/fulla-constraints.txt",
        "scripts/fulla_supplement.py",
        "scripts/fulla_snapshot.py",
    ]
    subprocess.run(["git", "diff", "--quiet", previous, current, "--", *dependencies], check=True)
    for path in ("scripts/fulla_backfill.py", "scripts/fulla_daily_basic.py"):
        if _raw_contract(previous, path) != _raw_contract(current, path):
            raise ValueError("Historical source code changed")
    return previous


def checkpoint_key(env, *, archive_day=None):
    """Only explicit, same-batch restarts can reuse raw data. Never print token-derived keys."""
    batch = env["CHECKPOINT"]
    if not re.fullmatch("[A-Za-z0-9_-]{1,60}", batch):
        raise ValueError("Invalid checkpoint batch name")
    keys = (
        "TABLES",
        "START_YEAR",
        "END_YEAR",
        "FULLA_START_DATE",
        "FULLA_END_DATE",
        "MAX_AUDIT_SYMBOLS",
        "TUSHARE_TOKEN",
    )
    # A rerun after midnight may have new observations. Pin each origin day.
    today = datetime.now(ZoneInfo("Asia/Shanghai")).date()
    day = today.isoformat()
    if archive_day:
        source_day = date.fromisoformat(archive_day)
        if (
            env["TABLES"] != "daily_basic"
            or not env.get("CHECKPOINT_COMMIT")
            or not today - timedelta(days=1) <= source_day <= today
            or date.fromisoformat(env["FULLA_END_DATE"]) >= source_day
        ):
            raise ValueError("Only closed daily_basic sessions from a recent sealed batch may be reused")
        day = source_day.isoformat()
    data = json.dumps([day, _page_commit(env), *[env[k] for k in keys]], allow_nan=False).encode()
    return f"_staging/backfills/{batch}/{hashlib.sha256(data).hexdigest()}"


def checkpoint_parts(env):
    """Join contiguous, individually proven daily_basic raw-page scopes. No prior candidates."""
    if env["TABLES"] != "daily_basic" or env.get("CHECKPOINT_COMMIT") or not env.get("CHECKPOINT"):
        raise ValueError("Only explicit daily_basic batches can merge page sources")
    parts = json.loads(env["CHECKPOINT_PARTS"])
    if not isinstance(parts, list) or not 1 <= len(parts) <= 12:
        raise ValueError("Expected one to twelve source windows")
    first = date.fromisoformat(env["FULLA_START_DATE"])
    last = date.fromisoformat(env["FULLA_END_DATE"])
    keys = []
    for item in parts:
        if (
            not isinstance(item, dict)
            or set(item) - {"sealed_day"} != {"batch", "sha", "start", "end"}
            or not item["sha"]
        ):
            raise ValueError("Invalid page source")
        start, stop = date.fromisoformat(item["start"]), date.fromisoformat(item["end"])
        if start != first or not start <= stop <= last:
            raise ValueError("Page windows must match the requested range")
        spec = {
            **env,
            "CHECKPOINT": item["batch"],
            "CHECKPOINT_COMMIT": item["sha"],
            "START_YEAR": str(start.year),
            "END_YEAR": str(stop.year),
            "FULLA_START_DATE": str(start),
            "FULLA_END_DATE": str(stop),
        }
        if "sealed_day" in item:
            if not item["sealed_day"] or len(parts) != 1:
                raise ValueError("Only a single sealed daily_basic archive can cross midnight")
            keys.append("sealed:" + checkpoint_key(spec, archive_day=item["sealed_day"]))
        else:
            keys.append(checkpoint_key(spec))
        first = stop + timedelta(days=1)
    if first != last + timedelta(days=1):
        raise ValueError("Incomplete page window list")
    return keys


def copy_files(source, dest, names, *, immutable=False):
    if not names:
        return
    with TemporaryDirectory() as temp:
        subset = Path(temp) / "files"
        subset.write_text("".join(f"{name}\n" for name in sorted(names)))
        opts = ["--files-from", subset, "--fast-list", "--transfers", "8"]
        remote("copy", source, dest, "--checksum", *opts, *(["--immutable"] if immutable else []))
        remote("check", source, dest, "--one-way", *opts)


def retire_shards(data, names):
    """Retire only the verified journal entries, using one rate-limited transfer."""
    if not names:
        return
    if any(not SHARD.fullmatch(path) for path in names):
        raise ValueError("Invalid retirement list")
    if len(names) == 1:
        remote("deletefile", f"{data}/{next(iter(names))}")
        return
    with TemporaryDirectory() as temp:
        paths = Path(temp) / "verified-shards"
        paths.write_text("".join(f"{path}\n" for path in sorted(names)))
        remote("delete", data, "--files-from-raw", paths, "--max-delete", str(len(names)), "--checkers", "6")


def check_files(folder, expected):
    for path, digest in expected.items():
        if hashlib.sha256((folder / path).read_bytes()).hexdigest() != digest:
            raise ValueError(f"Shard digest mismatch for {path}")


BUNDLE_THRESHOLD = 64
BUNDLE_BYTES = 128 * 1024 * 1024


def pack_backup(source, backup, expected):
    """Store only old files named by the journal. Split at shard boundaries."""
    root = source.resolve()
    for name in expected:
        path = source / name
        if not SHARD.fullmatch(name) or path.is_symlink() or not path.resolve().is_relative_to(root):
            raise ValueError("Invalid backup shard")
    check_files(source, expected)
    names = iter(sorted(expected))
    count = 0
    while name := next(names, None):
        count += 1
        size = 0
        with ZipFile(backup / f"shards-{count:05}.zip", "x", compression=ZIP_STORED) as bundle:
            while name:
                path = source / name
                bundle.write(path, name)
                size += path.stat().st_size
                if size >= BUNDLE_BYTES:
                    break
                name = next(names, None)
    print(f"Packed {len(expected)} verified original shards into {count} bundles", flush=True)


def verify_bundles(backup, expected, *, extract=False):
    """Accept exactly one uncompressed member per original, never a ZIP-supplied path outside the journal."""
    bundles = sorted(backup.glob("shards-*.zip"))
    if not bundles:
        return
    remaining = dict(expected)
    folder = backup / "market_data"
    if folder.exists():
        raise ValueError("Mixed backup formats")
    for path in bundles:
        with ZipFile(path) as archive:
            for member in archive.infolist():
                name = member.filename
                if name not in remaining or not SHARD.fullmatch(name) or member.compress_type != ZIP_STORED:
                    raise ValueError("Unexpected backup member")
                checksum = hashlib.sha256()
                with archive.open(member) as stream:
                    for chunk in iter(lambda: stream.read(1024 * 1024), b""):
                        checksum.update(chunk)
                if checksum.hexdigest() != remaining.pop(name):
                    raise ValueError("Backup shard digest mismatch")
                if extract:
                    dest = folder / name
                    dest.parent.mkdir(exist_ok=True, parents=True)
                    with archive.open(member) as src, dest.open("xb") as out:
                        shutil.copyfileobj(src, out)
    if remaining:
        raise ValueError("Incomplete backup bundle")


def check_base(lake, pointer, receipt):
    if remote("cat", f"{lake}/{POINTER}") != pointer:
        raise ValueError("Production baseline changed")
    mirror = remote("cat", f"{lake}/{RECEIPT}")
    if mirror != receipt:
        active = sid(pointer)
        if json.loads(mirror).get("v2_snapshot_id") in (None, active):
            raise ValueError("Production baseline changed")
        doc = json.loads(remote("cat", f"{lake}/snapshots/{active}.json"))
        if doc["snapshot_id"] != active or read_receipt(lake, doc) != receipt:
            raise ValueError("Production baseline changed")


def stage(root, lake, archive, temp, *, report=None, preview=False):
    """Archive old bytes before any mutation. Missing or unverified backups stop the release."""
    pointer = (temp / "base-pointer").read_bytes()
    base = sid(pointer)
    before = (temp / "base-manifest.json").read_bytes()
    check_base(lake, pointer, before)
    target = sid((root / POINTER).read_bytes())
    previous = json.loads((root / f"snapshots/{base}.json").read_bytes())
    candidate = json.loads((root / f"snapshots/{target}.json").read_bytes())
    old = snapshot(previous, base)
    new = snapshot(candidate, target)
    validate_receipt(previous, before)
    validate_receipt(candidate, (root / RECEIPT).read_bytes())
    allowed = set()
    if report is not None:
        if (
            report["base_snapshot"] != base
            or report["new_snapshot"] != target
            or (not preview and report["publishable"] is not True)
        ):
            raise ValueError("Backfill report is invalid or not publishable")
        allowed = set(report["replaced_tables"])
    replaced = {k for k, value in old.items() if new.get(k) != value}
    if any(k.split("/")[1].removesuffix(".parquet") not in allowed for k in replaced):
        raise ValueError("Unapproved compatibility replacement")
    if preview:
        print(
            f"Validated baseline {base}, candidate {target}, {len(replaced)} replacements, "
            f"{len(new.keys() - old.keys())} additions"
        )
        return
    data = f"{lake}/market_data"
    backup = temp / "backup"
    backup.mkdir()
    (backup / "previous.json").write_bytes(before)
    (backup / "candidate.json").write_bytes((root / RECEIPT).read_bytes())
    (backup / "pointer").write_bytes(pointer)
    originals = temp / "initial-market-data"
    expected = {k: old[k] for k in replaced}
    if len(replaced) >= BUNDLE_THRESHOLD and originals.is_dir():
        # These hard links reference the original verified download. The
        # source SHA guard catches accidental writes through a link, and
        # the remote check catches changes after the download.
        pack_backup(originals, backup, expected)
        verify_bundles(backup, expected)
        remote("check", originals, data, "--fast-list", "--one-way", "--checkers", "8")
    elif replaced:
        copy_files(data, backup / "market_data", replaced)
        check_files(backup / "market_data", expected)
    print(f"Archiving {len(replaced)} original files", flush=True)
    remote("copy", backup, archive, "--immutable", "--checksum", "--transfers", "8")
    remote("check", backup, archive, "--download")
    check_base(lake, pointer, before)
    seal_receipts(lake, pointer, backup, previous, candidate)
    # Immutable uploads and backup verification can consume most of a step.
    # Avoid starting a large overwrite near the runner's hard cutoff.
    if report is not None and (deadline := os.environ.get("COMPAT_DEADLINE")):
        replacements = len(replaced & new.keys())
        minutes = 5 + min(45, (replacements + 9) // 10) + min(10, len(old.keys() - new.keys()) // 40)
        if int(deadline) - time.time() < minutes * 60:
            raise TimeoutError(f"Insufficient compatibility transfer budget for {replacements} replacements")
    # A transient failure after this point may require recovery of the compatibility tree.
    (temp / "release-ready").touch()
    if report is not None:
        print(f"Adding {len(new.keys() - old.keys())} verified shards", flush=True)
        copy_files(root / "market_data", data, new.keys() - old.keys(), immutable=True)
        print(f"Replacing {len(replaced & new.keys())} verified shards", flush=True)
        copy_files(root / "market_data", data, replaced & new.keys())
        print(f"Retiring {len(old.keys() - new.keys())} verified shards", flush=True)
        retire_shards(data, old.keys() - new.keys())
        print("Verifying compatibility inventory", flush=True)
        remote(
            "check",
            root / "market_data",
            data,
            "--fast-list",
            "--exclude",
            "_rollback*/**",
            "--exclude",
            "_backup*/**",
            "--exclude",
            "**/.*",
        )


def restore(lake, archive, temp):
    """Recover after transfer failure. Never roll back a published CURRENT or an unrelated write."""
    backup = temp / "restored"
    remote("copy", archive, backup, "--transfers", "8")
    pointer = (backup / "pointer").read_bytes()
    before = (backup / "previous.json").read_bytes()
    after = (backup / "candidate.json").read_bytes()
    if remote("cat", f"{lake}/{POINTER}") != pointer:
        raise ValueError("Recovery refused because CURRENT moved")
    current = remote("cat", f"{lake}/{RECEIPT}")
    if current not in (before, after):
        raise ValueError("Unrelated receipt change")

    def files(raw):
        name = sid(json.loads(raw)["v2_snapshot_id"].encode())
        doc = json.loads(remote("cat", f"{lake}/snapshots/{name}.json"))
        validate_receipt(doc, raw)
        return snapshot(doc, name)

    old, new = files(before), files(after)
    if sid(pointer) != json.loads(before)["v2_snapshot_id"]:
        raise ValueError("Recovery pointer mismatch")
    data = f"{lake}/market_data"
    replaced = {k: v for k, v in old.items() if new.get(k) != v}
    verify_bundles(backup, replaced, extract=True)
    check_files(backup / "market_data", replaced)
    present = set(remote("lsf", data, "-R", "--files-only", "--fast-list").decode().splitlines())
    # Never overwrite or delete bytes belonging to a third party.
    observed = (replaced.keys() | (new.keys() - old.keys())) & present
    restore_names = set(replaced)
    print(f"Verifying {len(observed)} recovery candidates", flush=True)
    with TemporaryDirectory(dir=temp) as verification:
        copy_files(data, Path(verification), observed)
        for k in sorted(observed):
            digest = hashlib.sha256((Path(verification) / k).read_bytes()).hexdigest()
            if digest not in (old.get(k), new.get(k)):
                raise ValueError("Unknown shard version during recovery")
            if digest == old.get(k):
                restore_names.discard(k)
    if remote("cat", f"{lake}/{POINTER}") != pointer or remote("cat", f"{lake}/{RECEIPT}") != current:
        raise ValueError("Production baseline changed")
    print(f"Restoring {len(restore_names)} changed or missing originals", flush=True)
    copy_files(backup / "market_data", data, restore_names)
    retire_shards(data, (new.keys() - old.keys()) & present)
    if current != before:
        remote("copyto", backup / "previous.json", f"{lake}/{RECEIPT}", "--checksum")
    check_base(lake, pointer, before)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("operation", choices=["retry", "stage", "backfill", "restore", "checkpoint", "parts"])
    parser.add_argument("--preview", action="store_true", help="Check the candidate without any writes")
    args = parser.parse_args()
    if args.preview and args.operation not in ("stage", "backfill"):
        parser.error("--preview applies only to stage and backfill")
    env = os.environ
    lake = env["GDRIVE_LAKE_PATH"]
    if args.operation == "retry":
        try:
            skip = healthy(lake, datetime.now(ZoneInfo("Asia/Shanghai")))
        except Exception as exc:
            print(f"::warning::Could not confirm published state ({type(exc).__name__}), running update")
            skip = False
        with Path(env["GITHUB_OUTPUT"]).open("a") as stream:
            print("run=no" if skip else "run=yes", file=stream)
        return
    if args.operation == "parts":
        print("\n".join(checkpoint_parts(env)))
        return
    if args.operation == "checkpoint":
        print(checkpoint_key(env))
        return
    temp = Path(env["RUNNER_TEMP"])
    rel = env["RELEASE_ARCHIVE"]
    if not re.fullmatch(r"_backup/releases/[0-9]+-[0-9]+", rel):
        raise ValueError("Invalid release archive")
    archive = f"{lake}/{rel}"
    if args.operation == "restore":
        restore(lake, archive, temp)
    else:
        report = json.loads(Path(env["REPORT_JSON"]).read_text()) if args.operation == "backfill" else None
        stage(Path(env["LOCAL_LAKE_DIR"]), lake, archive, temp, report=report, preview=args.preview)


if __name__ == "__main__":
    main()
