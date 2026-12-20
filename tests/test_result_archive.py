"""Managed attempts through terminal observation, staged files, local retrieval and archive."""

import json
import time
from pathlib import Path

import pytest

from controller import campaign_contract as contract, campaign_lifecycle as lifecycle, campaign_store as store
from controller import campaigns, cluster_access, result_archive as archive
from controller.campaign_slurm import SlurmAdapter


@pytest.fixture
def attempt(tmp_data_dir, tmp_path, monkeypatch):
    def prepare(role="home", direct=True, result_bytes=50, outcome="COMPLETED"):
        def location(name):
            anchor = tmp_path / name
            anchor.mkdir()
            return {"path": str(anchor / "owned"), "quota_anchor": str(anchor), "quota_pool": name,
                    "eligible": True, "headroom_bytes": 0}
        scratch = {**location("scratch"), "expires_at": int(time.time()) + 9000, "margin_seconds": 60}
        results = location(role)
        if role == "home":
            results["buffer_percent"] = 10
        drive = archive.validate_drive({"folder_id": "fixture_folder", "direct": direct, "retention_seconds": 0})
        policy = {"scratch": scratch, "results": results, "drive": drive}
        backend = {**campaigns.DEFAULTS, "managed_storage": policy, "remote_root": scratch["path"],
                   "quota_pool": "scratch", "quota_anchor": scratch["quota_anchor"]}
        task = {"task_id": "prepare", "outputs": ["nested/result"], "argv": ["true"]}
        spec = contract.validate({"schema_version": 1, "campaign_id": "study", "bundle": {"path": str(tmp_path)},
                                  "tasks": [task], "storage_bytes": 500, "result_bytes": result_bytes})
        spec["backend"] = backend
        store.accept("study", spec, "request", [], {})
        store.record_intent("study", "prepare", lifecycle.intent(1, "example"))
        store.record_submission("study", "prepare", 1, {}, lifecycle.submitted({"job_id": "21", "outcome": "accepted"}))
        base = Path(scratch["path"]) / "campaigns/study"
        (base / "logs").mkdir(parents=True)
        (base / "logs/example.out").write_text("local diagnostic")
        scratch_output = base / "outputs/prepare"
        (scratch_output / "nested").mkdir(parents=True)
        (scratch_output / "nested/result").write_text("value")
        (scratch_output / ".controller").mkdir()
        (scratch_output / ".controller/hardware-1.json").write_text(
            json.dumps({"verified": True, "task_id": "prepare", "attempt": 1, "gpus": []}))
        (scratch_output / "ignored").write_text("not selected")
        adapter = SlurmAdapter(backend, transport=cluster_access.LocalShell())
        adapter.observe = lambda *_: {"example": {"state": outcome, "job_id": "21"}}
        campaigns.tick("study", adapter=adapter)
        assert store.read("study")["tasks"][0]["state"] == "fetching"
        adapter.observe = lambda *_: pytest.fail("already observed a terminal attempt")
        live = {**backend, "managed_storage": {**policy, role: results}}
        target = Path(results["path"]) / "results/study/prepare/a1"
        return adapter, scratch_output, target, live
    return prepare


@pytest.mark.parametrize("role", ["home", "pi"])
def test_offline_delivery_and_restart(attempt, role):
    adapter, _, target, _ = attempt(role)
    assert store.storage_reservations() == {"scratch": 500, role: 50}
    archive.process(lambda _: adapter)
    assert store.storage_reservations()[role] == 45
    assert (target / "nested/result").read_text() == "value"
    assert not (target / "ignored").exists()
    assert store.read("study")["result_archives"][0]["state"] == "local"
    campaigns.tick("study", adapter=adapter)
    assert store.read("study")["state"] == "completed"
    assert store.storage_reservations() == {}
    assert campaigns.artifact("study", "prepare", "nested/result").read_text() == "value"
    assert campaigns.artifact("study", "prepare", "example.out").read_text() == "local diagnostic"


@pytest.mark.parametrize("unsafe", ["symlink", "parent", "hardlink", "overrun"])
def test_preserve_files_and_hold_retry_on_unsafe_staging(attempt, tmp_path, unsafe):
    adapter, output, target, _ = attempt(result_bytes=4 if unsafe == "overrun" else 50)
    outside = tmp_path / "other"
    outside.mkdir()
    (outside / "result").write_text("private")
    path = output / "nested/result"
    if unsafe == "symlink":
        path.unlink()
        path.symlink_to(outside / "result")
    if unsafe == "parent":
        path.parent.rename(output / "saved")
        path.parent.symlink_to(outside)
    if unsafe == "hardlink":
        path.unlink()
        path.hardlink_to(outside / "result")
    archive.process(lambda _: adapter)
    campaigns.tick("study", adapter=adapter)
    assert not target.exists()
    assert store.read("study")["result_archives"][0]["error"]
    assert store.read("study")["tasks"][0]["state"] == "fetching"
    assert (outside / "result").read_text() == "private"


def test_retrieve_retry_after_scratch_output_disappears(attempt, monkeypatch):
    adapter, output, target, _ = attempt()
    with monkeypatch.context() as patch:
        patch.setattr(adapter, "transfer", lambda *_a, **_kw: (_ for _ in ()).throw(TimeoutError()))
        archive.process(lambda _: adapter)
    assert store.read("study")["result_archives"][0]["state"] == "staged"
    (output / "nested/result").unlink()
    archive.process(lambda _: adapter)
    assert store.read("study")["result_archives"][0]["state"] == "local"
    assert (target / "nested/result").read_text() == "value"


@pytest.mark.parametrize("direct,blocked,route", [(False, False, "A"), (True, False, "B"), (True, True, "A")])
def test_verified_routes_and_guarded_cleanup(attempt, monkeypatch, direct, blocked, route):
    from controller import drive_transfer as drive
    adapter, output, target, live = attempt(direct=direct)
    uploaded = {}
    def upload(sender, folder, identity, path, name, digest, size):
        if blocked and sender:
            raise RuntimeError("do not leak this")
        assert folder == "fixture_folder" and Path(path).read_text() == "value"
        assert bool(sender) == (route == "B")
        uploaded[identity] = digest
    def verify(sender, folder, identity, digest, size):
        assert uploaded[identity] == digest
    monkeypatch.setattr(drive, "generate_id", lambda _: "preallocated")
    monkeypatch.setattr(drive, "upload", upload)
    monkeypatch.setattr(drive, "verify", verify)
    archive.process(lambda _: adapter)
    archive.process(lambda _: adapter, upload=True)
    record = store.read("study")["result_archives"][0]
    assert record["state"] == "verified" and record["manifest"][0]["route"] == route
    def reclaim(apply):
        return archive.reclaim(store.read("study"), "prepare", 1, adapter=adapter, live=live, apply=apply)
    with pytest.raises(contract.CampaignError, match="unfinished"):
        reclaim(True)
    campaigns.tick("study", adapter=adapter)
    assert not reclaim(False)["applied"]
    with monkeypatch.context() as patch:
        patch.setattr(drive, "verify", lambda *_: (_ for _ in ()).throw(RuntimeError("unverified")))
        with pytest.raises(RuntimeError, match="unverified"):
            reclaim(True)
    assert (target / "nested/result").is_file() and (output / "nested/result").is_file()
    assert reclaim(True)["applied"]
    assert not (target / "nested/result").exists() and not (output / "nested/result").exists()
    assert (output / "ignored").exists() and campaigns.artifact("study", "prepare", "nested/result").exists()


def test_lost_reply_retries_same_drive_identity_and_never_exposes_errors(attempt, monkeypatch):
    from controller import drive_transfer as drive
    adapter, _, target, live = attempt(direct=False)
    ids = iter(["durable_id", "incorrect_second_id"])
    monkeypatch.setattr(drive, "generate_id", lambda _: next(ids))
    attempts = []
    def upload(sender, folder, identity, *args):
        attempts.append(identity)
        if len(attempts) == 1:
            raise TimeoutError("credential details should be private")
    monkeypatch.setattr(drive, "upload", upload)
    monkeypatch.setattr(drive, "verify", lambda *_: None)
    archive.process(lambda _: adapter)
    campaigns.tick("study", adapter=adapter)
    archive.process(lambda _: adapter, upload=True)
    assert "credential details" not in json.dumps(store.read("study"))
    with pytest.raises(contract.CampaignError, match="verification"):
        archive.reclaim(store.read("study"), "prepare", 1, adapter=adapter, live=live, apply=True)
    assert (target / "nested/result").exists()
    archive.process(lambda _: adapter, upload=True)
    assert attempts == ["durable_id", "durable_id"]
    assert store.read("study")["result_archives"][0]["state"] == "verified"


def test_credential_exclusions_and_declared_references(tmp_path):
    (tmp_path / "run").write_text("true")
    (tmp_path / ".secrets").mkdir()
    (tmp_path / ".secrets/secret").write_text("example")
    (tmp_path / "token.json").write_text("example")
    assert [f["path"] for f in contract.inventory({"path": str(tmp_path)})["files"]] == ["run"]
    for unsafe in [{"argv": ["cat", "~/.secrets/clouds/gdrive/token.json"]}, {"env": {"API_KEY": "example"}}]:
        with pytest.raises(contract.CampaignError, match="credential"):
            contract.validate({"schema_version": 1, "campaign_id": "c", "bundle": {"path": str(tmp_path)},
                               "tasks": [{"task_id": "t", "outputs": ["out"], "argv": ["true"], **unsafe}]})


def test_retry_keeps_previous_receipt_and_reserves_only_increment(attempt):
    adapter, output, target, _ = attempt(result_bytes=7, outcome="PREEMPTED")
    archive.process(lambda _: adapter)
    campaigns.tick("study", adapter=adapter)
    assert store.read("study")["tasks"][0]["state"] == "waiting"
    assert store.storage_reservations()["home"] == 2
    store.record_intent("study", "prepare", lifecycle.intent(2, "again"))
    store.record_submission("study", "prepare", 2, {}, lifecycle.submitted({"job_id": "22", "outcome": "accepted"}))
    (output / "nested/result").write_text("second")
    (output / ".controller/hardware-2.json").write_text(
        json.dumps({"verified": True, "task_id": "prepare", "attempt": 2, "gpus": []}))
    adapter.observe = lambda *_: {"again": {"state": "COMPLETED", "job_id": "22"}}
    campaigns.tick("study", adapter=adapter)
    archive.process(lambda _: adapter)
    campaigns.tick("study", adapter=adapter)
    campaign = store.read("study")
    assert campaign["state"] == "completed"
    assert [row["extra_bytes"] for row in campaign["result_archives"]] == [0, 4]
    assert (target / "nested/result").read_text() == "value"
    assert (target.parent / "a2/nested/result").read_text() == "second"
    assert campaigns.artifact("study", "prepare", "nested/result").read_text() == "second"


def test_staging_pressure_preserves_copy_and_automatic_retry(attempt, monkeypatch):
    adapter, output, target, _ = attempt()
    with monkeypatch.context() as patch:
        patch.setattr(archive.managed_storage, "_quota", lambda *_: (100, 92, 8))
        archive.process(lambda _: adapter)
    record, = store.read("study")["result_archives"]
    assert record["state"] == "protected" and record["staged_bytes"] == 0
    assert record["retry_at"] > record["updated"]
    assert store.archive_queue(["protected"], due_only=True) == []
    assert (archive._local(record) / "nested/result").read_text() == "value"
    assert not target.exists() and (output / "nested/result").exists()
    assert store.storage_reservations()["home"] == 50
    archive.process(lambda _: adapter)
    assert store.read("study")["result_archives"][0]["state"] == "local"
    assert (target / "nested/result").read_text() == "value"


def test_recovery_only_uses_local_and_forbids_cleanup(attempt, monkeypatch):
    from controller import drive_transfer as drive
    adapter, output, target, live = attempt(result_bytes=4)
    archive.process(lambda _: adapter)
    assert not list(target.parent.glob(".partial-*"))
    record, = store.read("study")["result_archives"]
    archive.use_recovery(record)
    campaigns.tick("study", adapter=adapter)
    calls = []
    monkeypatch.setattr(drive, "generate_id", lambda sender: "protected_id")
    monkeypatch.setattr(drive, "upload", lambda sender, *_: calls.append(sender))
    monkeypatch.setattr(drive, "verify", lambda *_: None)
    archive.process(lambda _: adapter, upload=True)
    assert calls == [None]
    with pytest.raises(contract.CampaignError, match="manual review"):
        archive.reclaim(store.read("study"), "prepare", 1, adapter=adapter, live=live, apply=True)
    assert (output / "nested/result").exists()


def test_direct_conflict_never_falls_back_or_reclaims(attempt, monkeypatch):
    from controller import drive_transfer as drive
    adapter, _, target, _ = attempt()
    archive.process(lambda _: adapter)
    calls = []
    def conflict(sender, *_):
        calls.append(sender)
        raise drive.DriveTransferError("conflict", "example")
    monkeypatch.setattr(drive, "generate_id", lambda sender: "conflicting_id")
    monkeypatch.setattr(drive, "upload", conflict)
    archive.process(lambda _: adapter, upload=True)
    record, = store.read("study")["result_archives"]
    assert calls == [adapter]
    assert record["state"] == "local" and record["error"]
    assert (target / "nested/result").exists()


def test_manifest_in_explicit_detail_only(attempt):
    from controller import http
    adapter, _, _, _ = attempt()
    archive.process(lambda _: adapter)
    def read(query):
        req = http.Request("GET", "/api/v1/campaigns/study", query=query)
        return json.loads(http.handle(req).body)["campaign"]["result_archives"][0]
    assert read({})["file_count"] == 1 and "manifest" not in read({})
    assert read({"include_files": ["true"]})["manifest"][0]["path"] == "nested/result"


def test_result_publication_uses_writable_regular_lock(tmp_path, monkeypatch):
    import fcntl
    import os
    import stat
    from controller import result_snapshot
    locks = []
    def require_writable(fd, flags):
        assert stat.S_ISREG(os.fstat(fd).st_mode)
        assert fcntl.fcntl(fd, fcntl.F_GETFL) & os.O_ACCMODE != os.O_RDONLY
        locks.append(flags)
    monkeypatch.setattr(result_snapshot.fcntl, "flock", require_writable)
    with result_snapshot.directory(str(tmp_path)) as parent:
        with result_snapshot.publication_lock(parent, "a1"):
            assert locks == [fcntl.LOCK_EX]
    (tmp_path / ".a2.lock").symlink_to(tmp_path / "outside")
    with result_snapshot.directory(str(tmp_path)) as parent, pytest.raises(OSError):
        with result_snapshot.publication_lock(parent, "a2"):
            pytest.fail("unexpected lock")
    assert not (tmp_path / "outside").exists()


def test_large_managed_pull_scales_rsync_timeout(monkeypatch, tmp_path):
    import subprocess
    observed = []
    def run(command, **options):
        observed.append(options["timeout"])
        return subprocess.CompletedProcess(command, 0, "", "")
    monkeypatch.setattr(subprocess, "run", run)
    adapter = SlurmAdapter({}, transport=cluster_access.LocalShell())
    adapter.transfer(tmp_path, "example", pull=True)
    adapter.transfer(tmp_path, "example", pull=True, size_bytes=10 * 1024 ** 3)
    assert observed == [300, 300 + 10 * 1024]
    assert cluster_access.transfer_timeout(15 * 10 ** 12) == 7 * 86400
