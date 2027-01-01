"""Fault-injection tests for the two FullA writers against a local Drive substitute."""

import hashlib
import json
import shutil
import subprocess
from pathlib import Path

import pytest
import yaml

from scripts import fulla_release as release

OLD, NEW = ("snap_20261229121212_" + c * 10 for c in "ab")
REPLACED = "quarterly/examples/2025.parquet"
LEGACY = "quarterly/examples.parquet"
ADD = "daily/another/2026_12_29.parquet"
ORIGINAL = {LEGACY: b"legacy", REPLACED: b"old"}
TARGET = {REPLACED: b"new", ADD: b"extra"}


def tree(folder):
    return {str(p.relative_to(folder)): p.read_bytes() for p in folder.rglob("*") if p.is_file()}


def mock_drive(op, source, *args):
    source = Path(source)
    if op == "cat":
        return source.read_bytes()
    if op == "lsf":
        return "\n".join(tree(source)).encode()
    if op == "deletefile":
        source.unlink()
        return
    dest = Path(args[0])
    if op == "copyto":
        dest.parent.mkdir(parents=True, exist_ok=True)
        if "--immutable" in args and dest.exists() and dest.read_bytes() != source.read_bytes():
            raise ValueError("Immutable receipt changed")
        shutil.copyfile(source, dest)
        return
    files = tree(source)
    if "--files-from" in args:
        names = Path(args[args.index("--files-from") + 1]).read_text().splitlines()
        files = {k: files[k] for k in names}
    if op == "check":
        actual = tree(dest)
        if "--one-way" in args:
            actual = {k: actual[k] for k in files}
        if actual != files:
            raise ValueError("Transfer mismatch")
        return
    assert op == "copy"
    for key, value in files.items():
        path = dest / key
        path.parent.mkdir(parents=True, exist_ok=True)
        if "--immutable" in args and path.exists():
            assert path.read_bytes() == value
        path.write_bytes(value)


@pytest.fixture()
def prepared(tmp_path, monkeypatch):
    monkeypatch.setattr(release, "remote", mock_drive)
    root = tmp_path / "candidate"
    lake = tmp_path / "live"
    for dest, name, shards in [(lake, OLD, ORIGINAL), (root, NEW, TARGET)]:
        for path, data in shards.items():
            file = dest / "market_data" / path
            file.parent.mkdir(parents=True, exist_ok=True)
            file.write_bytes(data)
        (dest / "snapshots").mkdir()
        (dest / release.POINTER).write_text(name + "\n")
        receipt = {
            "v2_snapshot_id": name,
            "routine": {"snapshot": name, "coverage": {"examples": {"rows": 3}}},
        }
        (dest / release.RECEIPT).write_text(json.dumps(receipt))
        doc = {
            "snapshot_id": name,
            "status": "COMMITTED",
            "partitions": [{"dataset": "examples"}],
            "metadata": {
                "rows": {"examples": 3},
                "fulla_files": {k: hashlib.sha256(data).hexdigest() for k, data in shards.items()},
            },
        }
        (dest / "snapshots" / f"{name}.json").write_text(json.dumps(doc))
    for src, dst, name in [(root, lake, NEW), (lake, root, OLD)]:
        shutil.copyfile(src / "snapshots" / f"{name}.json", dst / "snapshots" / f"{name}.json")
    shutil.copyfile(lake / release.POINTER, tmp_path / "base-pointer")
    shutil.copyfile(lake / release.RECEIPT, tmp_path / "base-manifest.json")
    report = {"base_snapshot": OLD, "new_snapshot": NEW, "publishable": True, "replaced_tables": ["examples"]}
    return root, lake, lake / "_backup/releases/1-1", tmp_path, report


@pytest.mark.parametrize(
    "problem", ["copy", "check", "digest", "pointer", "receipt", "race", "sample", "wrong", "unapproved"]
)
def test_unsafe_or_unverified_backup_never_modifies_live_files(prepared, monkeypatch, problem):
    root, lake, archive, temp, report = prepared
    if problem == "digest":
        (lake / "market_data" / REPLACED).write_bytes(b"external")
    elif problem == "pointer":
        (lake / release.POINTER).write_text(NEW)
    elif problem == "receipt":
        (lake / release.RECEIPT).write_text("{}")
    elif problem == "sample":
        report["publishable"] = False
    elif problem == "wrong":
        report["base_snapshot"] = NEW
    elif problem == "unapproved":
        report["replaced_tables"] = []

    def failing(op, src, *args):
        if op in {"copy", "check"} and args[0] == archive:
            if problem == op:
                raise OSError("transfer interrupted")
            if problem == "race" and op == "check":
                (lake / release.POINTER).write_text(NEW)
        return mock_drive(op, src, *args)

    monkeypatch.setattr(release, "remote", failing)
    before = tree(lake / "market_data")
    with pytest.raises((ValueError, OSError)):
        release.stage(root, lake, archive, temp, report=report)
    assert not (temp / "release-ready").exists()
    assert tree(lake / "market_data") == before


@pytest.mark.parametrize("failure", ["manifest", "copy", "none"])
def test_staged_interruption_recovered_idempotently(prepared, monkeypatch, failure):
    root, lake, archive, temp, report = prepared

    def interrupted(op, src, *args):
        if op == "copy" and src == root / "market_data" and "--immutable" not in args:
            raise OSError()
        return mock_drive(op, src, *args)

    if failure == "copy":
        monkeypatch.setattr(release, "remote", interrupted)
        with pytest.raises(OSError):
            release.stage(root, lake, archive, temp, report=report)
        monkeypatch.setattr(release, "remote", mock_drive)
    else:
        release.stage(root, lake, archive, temp, report=report)
        assert tree(lake / "market_data") == TARGET
        if failure == "manifest":
            shutil.copyfile(root / release.RECEIPT, lake / release.RECEIPT)
    assert (temp / "release-ready").exists()
    assert tree(archive / "market_data") == ORIGINAL
    for _ in range(2):
        release.restore(lake, archive, temp)
        assert tree(lake / "market_data") == ORIGINAL
        assert (lake / release.POINTER).read_text() == OLD + "\n"
        assert (lake / release.RECEIPT).read_bytes() == (temp / "base-manifest.json").read_bytes()


@pytest.mark.parametrize("change", ["pointer", "receipt", "shard", "backup"])
def test_recovery_never_overwrites_unknown_versions(prepared, change):
    root, lake, archive, temp, report = prepared
    release.stage(root, lake, archive, temp, report=report)
    if change == "pointer":
        (lake / release.POINTER).write_text(NEW + "\n")
    elif change == "receipt":
        (lake / release.RECEIPT).write_text("{}")
    elif change == "shard":
        (lake / "market_data" / ADD).write_bytes(b"external")
    elif change == "backup":
        (archive / "market_data" / LEGACY).write_bytes(b"corrupt")
    before = tree(lake)
    with pytest.raises(ValueError):
        release.restore(lake, archive, temp)
    assert tree(lake) == before


def test_preview_only_reads_and_can_review_nonpublishable_samples(prepared, monkeypatch):
    root, lake, archive, temp, report = prepared
    report["publishable"] = False

    def read_only(op, src, *args):
        assert op == "cat"
        return mock_drive(op, src, *args)

    monkeypatch.setattr(release, "remote", read_only)
    before = tree(temp)
    release.stage(root, lake, archive, temp, report=report, preview=True)
    assert tree(temp) == before
    (root / release.RECEIPT).write_bytes((lake / release.RECEIPT).read_bytes())
    with pytest.raises(ValueError, match="Receipt baseline mismatch"):
        release.stage(root, lake, archive, temp, report=report, preview=True)


def test_normal_writer_never_replaces_shards(prepared):
    root, lake, archive, temp, _ = prepared
    with pytest.raises(ValueError, match="Unapproved"):
        release.stage(root, lake, archive, temp)


def test_checkpoint_only_reusable_with_explicit_matching_parameters():
    env = {
        "CHECKPOINT": "batch_12",
        "GITHUB_SHA": "abcdef",
        "TABLES": "daily_basic",
        "START_YEAR": "2015",
        "END_YEAR": "",
        "FULLA_START_DATE": "",
        "FULLA_END_DATE": "",
        "MAX_AUDIT_SYMBOLS": "0",
        "TUSHARE_TOKEN": "example-credential",
    }
    key = release.checkpoint_key(env)
    assert key.startswith("_staging/backfills/batch_12/")
    assert env["TUSHARE_TOKEN"] not in key
    assert release.checkpoint_key(dict(env, DRY_RUN="false")) == key
    for name in env:
        assert release.checkpoint_key({**env, name: env[name] + "2"}) != key
    with pytest.raises(ValueError):
        release.checkpoint_key(dict(env, CHECKPOINT="../unsafe"))


def test_workflows_guard_every_publication_and_share_writer_lock():
    groups = {}
    for name in ["fulla-backfill", "routine-data-update"]:
        path = Path(__file__).parents[1] / ".github/workflows" / f"{name}.yml"
        workflow = yaml.safe_load(path.read_text())
        groups[name] = workflow["concurrency"]["group"]
        steps = list(workflow["jobs"].values())[-1]["steps"]
        publish = next(step for step in steps if step.get("id") == "publish")
        assert "!inputs.dry_run" in publish["if"]
        shell = publish["run"]
        assert "|| true" not in shell and "rclone sync" not in shell
        assert shell.index("fulla_release") < shell.index('cmp - "$RUNNER_TEMP/base-manifest.json"')
        assert shell.index('cmp - "$LOCAL_LAKE_DIR/manifest.json"') < shell.rindex(
            'cmp - "$RUNNER_TEMP/base-pointer"'
        )
        assert "release-ready" in steps[steps.index(publish) + 1]["run"]
        for step in steps:
            if "actions/upload-artifact" in step.get("uses", ""):
                assert step["with"]["path"].endswith("_report.json")
    history = Path(__file__).parents[1] / ".github/workflows/fulla-history.yml"
    isolated = yaml.safe_load(history.read_text())["concurrency"]["group"]
    assert (
        groups["fulla-backfill"].replace(" && !inputs.checkpoint && !inputs.stable_baseline", "") == isolated
    )
    assert groups["routine-data-update"] == isolated.replace(
        "inputs.dry_run &&", "inputs.dry_run && inputs.mode != 'all' &&"
    )
    # Checkpoint saves and three-mode qualification both need one stable writer baseline.
    assert "inputs.dry_run && inputs.mode != 'all' && format(" in groups["routine-data-update"]
    assert "inputs.dry_run && !inputs.checkpoint && !inputs.stable_baseline &&" in groups["fulla-backfill"]
    backfill = Path(__file__).parents[1] / ".github/workflows/fulla-backfill.yml"
    doc = yaml.safe_load(backfill.read_text())
    inp = doc.get("on", doc.get(True))["workflow_dispatch"]["inputs"]["stable_baseline"]
    assert inp["type"] == "boolean" and inp["default"] is False
    assert doc["concurrency"]["cancel-in-progress"] is False and doc["concurrency"]["queue"] == "max"
    assert "routine-data-lake-update" in groups["routine-data-update"]


def test_page_reuse_validates_ancestry_and_source_identity(monkeypatch):
    prior, current = "a" * 40, "b" * 40
    env = {"GITHUB_SHA": current, "CHECKPOINT_COMMIT": prior, "TABLES": "daily_basic"}
    calls = []
    monkeypatch.setattr(
        subprocess, "check_output", lambda args, text=False: current + "\n" if text else b"def _fetch(): pass"
    )
    monkeypatch.setattr(subprocess, "run", lambda args, check: calls.append((args, check)))
    assert release._page_commit(env) == prior
    assert calls[0] == (["git", "merge-base", "--is-ancestor", prior, current], True)
    assert calls[1][0][:6] == ["git", "diff", "--quiet", prior, current, "--"]
    assert "scripts/fulla_supplement.py" in calls[1][0] and calls[1][1]
    with monkeypatch.context() as context:
        context.setattr(release, "_raw_contract", lambda rev, path: rev)
        with pytest.raises(ValueError, match="source code changed"):
            release._page_commit(env)
    for params in [{"TABLES": "option_daily"}, {"CHECKPOINT_COMMIT": "HEAD~1"}, {"GITHUB_SHA": prior}]:
        with pytest.raises(ValueError):
            release._page_commit({**env, **params})

    def changed(args, check):
        if args[1] == "diff":
            raise subprocess.CalledProcessError(1, args)

    monkeypatch.setattr(subprocess, "run", changed)
    with pytest.raises(subprocess.CalledProcessError):
        release._page_commit(env)


def test_checkpoint_parts_reconstruct_only_the_requested_ranges(monkeypatch):
    parts = [
        {"batch": "earlier", "sha": "a" * 40, "start": "2021-01-01", "end": "2021-12-31"},
        {"batch": "later", "sha": "b" * 40, "start": "2022-01-01", "end": "2022-02-01"},
    ]
    env = {
        "CHECKPOINT": "whole",
        "CHECKPOINT_PARTS": json.dumps(parts),
        "TABLES": "daily_basic",
        "FULLA_START_DATE": "2021-01-01",
        "FULLA_END_DATE": "2022-02-01",
        "TUSHARE_TOKEN": "credential",
    }
    monkeypatch.setattr(release, "checkpoint_key", lambda spec: spec)
    a, b = release.checkpoint_parts(env)
    assert a["START_YEAR"] == a["END_YEAR"] == "2021" and a["CHECKPOINT"] == "earlier"
    assert b["CHECKPOINT_COMMIT"] == "b" * 40 and b["FULLA_START_DATE"] == "2022-01-01"
    assert b["TUSHARE_TOKEN"] == a["TUSHARE_TOKEN"] == env["TUSHARE_TOKEN"]
    for invalid in [parts[:1], parts[::-1], parts * 2, [], [parts[0], {**parts[1], "start": "2022-01-02"}]]:
        with pytest.raises(ValueError):
            release.checkpoint_parts({**env, "CHECKPOINT_PARTS": json.dumps(invalid)})


def test_sealed_scope_is_limited_to_previous_day_and_closed_sessions(monkeypatch):
    from datetime import datetime, timedelta
    from zoneinfo import ZoneInfo

    yesterday = datetime.now(ZoneInfo("Asia/Shanghai")).date() - timedelta(days=1)
    monkeypatch.setattr(release, "_page_commit", lambda env: env["CHECKPOINT_COMMIT"])
    env = {
        "TABLES": "daily_basic",
        "CHECKPOINT": "batch",
        "CHECKPOINT_COMMIT": "a" * 40,
        "START_YEAR": "2020",
        "END_YEAR": "2021",
        "FULLA_START_DATE": "2020-01-01",
        "FULLA_END_DATE": "2021-12-31",
        "MAX_AUDIT_SYMBOLS": "0",
        "TUSHARE_TOKEN": "example",
    }
    prior = release.checkpoint_key(env, archive_day=str(yesterday))
    assert prior != release.checkpoint_key(env)
    for changed in [
        {"TABLES": "option_stats"},
        {"CHECKPOINT_COMMIT": ""},
        {"FULLA_END_DATE": str(yesterday)},
    ]:
        with pytest.raises(ValueError):
            release.checkpoint_key({**env, **changed}, archive_day=str(yesterday))
    with pytest.raises(ValueError):
        release.checkpoint_key(env, archive_day=str(yesterday - timedelta(days=1)))


def test_versioned_receipt_survives_interrupted_cutover(prepared):
    root, lake, archive, temp, report = prepared
    before = (lake / release.RECEIPT).read_bytes()
    after = (root / release.RECEIPT).read_bytes()
    prior = json.loads((lake / f"snapshots/{OLD}.json").read_bytes())
    new = json.loads((lake / f"snapshots/{NEW}.json").read_bytes())
    assert release.read_receipt(lake, prior) == before  # legacy lake
    release.stage(root, lake, archive, temp, report=report)
    assert Path(release.receipt_path(lake, OLD)).read_bytes() == before
    assert Path(release.receipt_path(lake, NEW)).read_bytes() == after
    (lake / release.RECEIPT).write_bytes(after)
    # A stale mirror never changes the data selected by CURRENT.
    assert release.read_receipt(lake, prior) == before
    release.check_base(lake, (temp / "base-pointer").read_bytes(), before)
    release.seal_receipts(lake, (temp / "base-pointer").read_bytes(), temp / "backup", prior, new)
    assert (lake / release.RECEIPT).read_bytes() == before
    (lake / release.POINTER).write_text(NEW + "\n")
    assert release.read_receipt(lake, new) == after
    with pytest.raises(ValueError, match="CURRENT moved"):
        release.restore(lake, archive, temp)


def test_unrelated_mirror_or_inconsistent_archive_rejected(prepared):
    root, lake, archive, temp, report = prepared
    prior = json.loads((lake / f"snapshots/{OLD}.json").read_bytes())
    new = json.loads((lake / f"snapshots/{NEW}.json").read_bytes())
    release.stage(root, lake, archive, temp, report=report)
    (lake / release.RECEIPT).write_bytes((root / release.RECEIPT).read_bytes() + b" ")
    with pytest.raises(ValueError, match="Unrelated"):
        release.seal_receipts(lake, (temp / "base-pointer").read_bytes(), temp / "backup", prior, new)
    Path(release.receipt_path(lake, OLD)).write_bytes((root / release.RECEIPT).read_bytes())
    with pytest.raises(ValueError, match="baseline mismatch"):
        release.read_receipt(lake, prior)


def test_receipt_copy_must_verify_before_compatibility_changes(prepared, monkeypatch):
    root, lake, archive, temp, report = prepared

    def interrupted(op, src, *args):
        if op == "cat" and src == release.receipt_path(lake, NEW):
            return b"truncated"
        return mock_drive(op, src, *args)

    monkeypatch.setattr(release, "remote", interrupted)
    with pytest.raises(ValueError, match="verification failed"):
        release.stage(root, lake, archive, temp, report=report)
    assert not (temp / "release-ready").exists()
    assert tree(lake / "market_data") == ORIGINAL


def test_batch_retirement_uses_only_literal_verified_files(monkeypatch):
    calls = []

    def capture(op, folder, *flags):
        assert op == "delete" and folder == "backup:lake/market_data"
        path = flags[flags.index("--files-from-raw") + 1]
        assert flags[flags.index("--max-delete") + 1] == "2"
        calls.append(path.read_text().splitlines())

    monkeypatch.setattr(release, "remote", capture)
    folder = "backup:lake/market_data"
    names = {"daily/money_flow/extra_a.parquet", "daily/money_flow/extra_b.parquet"}
    release.retire_shards(folder, set())
    for bad in ["../file", "*", "daily/demo/abc.parquet\n", "daily/demo/*.parquet"]:
        with pytest.raises(ValueError):
            release.retire_shards(folder, names | {bad})
    release.retire_shards(folder, names)
    assert calls == [sorted(names)]


def test_manual_recovery_is_serialized_and_never_promotes_a_snapshot():
    path = Path(__file__).parents[1] / ".github/workflows/fulla-recover.yml"
    workflow = yaml.safe_load(path.read_text())
    assert set(workflow.get("on") or workflow[True]) == {"workflow_dispatch"}
    assert workflow["concurrency"] == {
        "group": "routine-data-lake-update", "cancel-in-progress": False, "queue": "max",
    }
    shell = workflow["jobs"]["recover"]["steps"][-1]["run"]
    assert "scripts.fulla_release restore" in shell and "copyto" not in shell
    assert "expected != actual" in shell and "release.check_base" in shell


def test_bundled_retirement_and_restore(prepared, monkeypatch):
    root, lake, archive, temp, report = prepared
    monkeypatch.setattr(release, "BUNDLE_THRESHOLD", 2)
    monkeypatch.setattr(release, "BUNDLE_BYTES", 1)
    shutil.copytree(lake / "market_data", temp / "initial-market-data")
    release.stage(root, lake, archive, temp, report=report)
    assert tree(lake / "market_data") == TARGET
    assert len(list(archive.glob("shards-*.zip"))) == 2
    assert not (archive / "market_data").exists()
    release.restore(lake, archive, temp)
    assert tree(lake / "market_data") == ORIGINAL


@pytest.mark.parametrize("problem", ["remote", "local", "missing", "unknown", "corrupt", "duplicate"])
def test_bundle_faults_never_write_unverified_bytes(prepared, monkeypatch, problem):
    root, lake, archive, temp, report = prepared
    monkeypatch.setattr(release, "BUNDLE_THRESHOLD", 2)
    saved = temp / "initial-market-data"
    shutil.copytree(lake / "market_data", saved)
    if problem in {"remote", "local"}:
        base = saved if problem == "local" else lake / "market_data"
        (base / LEGACY).write_bytes(b"unexpected")
        before = tree(lake / "market_data")
        with pytest.raises(ValueError):
            release.stage(root, lake, archive, temp, report=report)
        assert tree(lake / "market_data") == before
        return
    release.stage(root, lake, archive, temp, report=report)
    with release.ZipFile(archive / "shards-00001.zip", "w") as bundle:
        for key, value in ORIGINAL.items():
            if problem == "missing" and key == LEGACY:
                continue
            bundle.writestr(key, b"wrong" if problem == "corrupt" else value)
        if problem == "unknown":
            bundle.writestr("../surprise", b"external")
    if problem == "duplicate":
        with release.ZipFile(archive / "shards-00002.zip", "w") as bundle:
            bundle.writestr(LEGACY, ORIGINAL[LEGACY])
    with pytest.raises(ValueError):
        release.restore(lake, archive, temp)
    assert tree(lake / "market_data") == TARGET
    assert not (temp / "surprise").exists()



def test_production_writers_queue_instead_of_replacing_pending_backfills():
    directory = Path(__file__).parents[1] / ".github/workflows"
    participants = set()
    for path in directory.glob("*.yml"):
        group = yaml.safe_load(path.read_text()).get("concurrency", {})
        if "routine-data-lake-update" not in str(group):
            continue
        participants.add(path.stem)
        assert set(group) == {"group", "cancel-in-progress", "queue"}
        assert group["queue"] == "max" and group["cancel-in-progress"] is False
    assert participants == {
        "fulla-baseline", "fulla-backfill", "fulla-history", "fulla-review", "fulla-recover",
        "prepare-fulla-v2", "routine-data-update",
    }


def test_restore_does_not_upload_verified_originals_again(prepared, monkeypatch):
    root, lake, archive, temp, report = prepared
    release.stage(root, lake, archive, temp, report=report)
    (lake / "market_data" / REPLACED).write_bytes(ORIGINAL[REPLACED])
    copied = []
    real_copy = release.copy_files

    def trace(src, dest, names, **kwargs):
        if str(dest) == str(lake / "market_data"):
            copied.extend(names)
        real_copy(src, dest, names, **kwargs)

    monkeypatch.setattr(release, "copy_files", trace)
    release.restore(lake, archive, temp)
    assert copied == [LEGACY]
    assert tree(lake / "market_data") == ORIGINAL


def test_expired_transfer_budget_never_changes_compatibility_data(prepared, monkeypatch):
    root, lake, archive, temp, report = prepared
    monkeypatch.setenv("COMPAT_DEADLINE", "1")
    with pytest.raises(TimeoutError, match="Insufficient compatibility"):
        release.stage(root, lake, archive, temp, report=report)
    assert tree(lake / "market_data") == ORIGINAL
    assert not (temp / "release-ready").exists()
    assert (lake / release.POINTER).read_bytes() == (temp / "base-pointer").read_bytes()
    workflow = Path(__file__).parents[1] / ".github/workflows/fulla-backfill.yml"
    steps = yaml.safe_load(workflow.read_text())["jobs"]["backfill"]["steps"]
    command = next(s["run"] for s in steps if s.get("id") == "publish")
    assert command.index("export COMPAT_DEADLINE=") < command.index('rclone copy "$LOCAL_LAKE_DIR/canonical"')
    guarded = 'timeout --kill-after=30s "${seconds_left}s" python -u -m scripts.fulla_release backfill'
    assert guarded in command
