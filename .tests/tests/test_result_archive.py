"""Managed attempts through terminal observation, staged files, local retrieval and archive."""

import hashlib
import json
import subprocess
import sys
import time
import types
from pathlib import Path

import pytest

import worker_pass
from controller import campaign_contract as contract, campaign_lifecycle as lifecycle, campaign_store as store
from controller import campaigns, cluster_access, result_archive as archive
from controller.campaign_slurm import SlurmAdapter


@pytest.fixture
def attempt(tmp_data_dir, tmp_path, monkeypatch):
    def prepare(role="home", direct=True, result_bytes=50, outcome="COMPLETED", remote=None, destination=None,
                checkpoint=False, outputs=None):
        def location(name):
            anchor = tmp_path / name
            anchor.mkdir()
            return {"path": str(anchor / "owned"), "quota_anchor": str(anchor), "quota_pool": name,
                    "eligible": True, "headroom_bytes": 0}
        scratch = {**location("scratch"), "expires_at": int(time.time()) + 9000, "margin_seconds": 60}
        results = location(role)
        if role == "home":
            results["buffer_percent"] = 10
        drive = archive.validate_drive({"folder_id": "fixture_folder", "direct": direct, "retention_seconds": 0,
                                        **({"rclone_remote": remote} if remote else {})})
        policy = {"scratch": scratch, "results": results, "drive": drive}
        if destination:
            policy["result_storage"] = destination
        backend = {**campaigns.DEFAULTS, "managed_storage": policy, "remote_root": scratch["path"],
                   "quota_pool": "scratch", "quota_anchor": scratch["quota_anchor"]}
        task = {"task_id": "prepare", "outputs": outputs or ["nested/result"], "argv": ["true"]}
        if checkpoint:
            task["checkpoints"] = ["weights"]
        spec = contract.validate({"schema_version": 1, "campaign_id": "study", "bundle": {"path": str(tmp_path)},
                                  "tasks": [task], "storage_bytes": 500, "result_bytes": result_bytes,
                                  **({"project_id": "thesis"} if remote or destination else {})})
        spec["backend"] = backend
        store.accept("study", spec, "request", [], {})
        store.record_intent("study", "prepare", lifecycle.intent(1, "example"))
        store.record_submission("study", "prepare", 1, {}, lifecycle.submitted({"job_id": "21", "outcome": "accepted"}, now=0, retry_backoff_seconds=1))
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
        if checkpoint:
            (scratch_output / "weights").write_text("weights")
        adapter = SlurmAdapter(backend, transport=cluster_access.LocalShell())
        adapter.observe = lambda *_: {"example": {"state": outcome, "job_id": "21"}}
        worker_pass.tick("study", adapter=adapter)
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
    worker_pass.tick("study", adapter=adapter)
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
    worker_pass.tick("study", adapter=adapter)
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
    worker_pass.tick("study", adapter=adapter)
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
    worker_pass.tick("study", adapter=adapter)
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


@pytest.mark.parametrize("destination", [None, "local"])
def test_retry_keeps_previous_receipt_and_reserves_only_increment(attempt, destination):
    adapter, output, target, _ = attempt(result_bytes=7, outcome="PREEMPTED", destination=destination)
    archive.process(lambda _: adapter)
    worker_pass.tick("study", adapter=adapter)
    assert store.read("study")["tasks"][0]["state"] == "waiting"
    assert store.storage_reservations()["home"] == 2
    store.record_intent("study", "prepare", lifecycle.intent(2, "again"))
    store.record_submission("study", "prepare", 2, {}, lifecycle.submitted({"job_id": "22", "outcome": "accepted"}, now=0, retry_backoff_seconds=1))
    (output / "nested/result").write_text("second")
    (output / ".controller/hardware-2.json").write_text(
        json.dumps({"verified": True, "task_id": "prepare", "attempt": 2, "gpus": []}))
    adapter.observe = lambda *_: {"again": {"state": "COMPLETED", "job_id": "22"}}
    worker_pass.tick("study", adapter=adapter)
    archive.process(lambda _: adapter)
    worker_pass.tick("study", adapter=adapter)
    campaign = store.read("study")
    assert campaign["state"] == "completed"
    assert [row["extra_bytes"] for row in campaign["result_archives"]] == [0, 4]
    assert (target / "nested/result").read_text() == "value"
    assert (target.parent / "a2/nested/result").read_text() == "second"
    assert campaigns.artifact("study", "prepare", "nested/result").read_text() == "second"
    if destination:
        assert campaigns.artifact("study", "prepare", "nested/result", "thesis", 1).read_text() == "value"
        evidence = ".controller/hardware-1.json"
        assert campaigns.artifact("study", "prepare", evidence, "thesis", 1).is_file()
        with pytest.raises(FileNotFoundError):
            campaigns.artifact("study", "prepare", evidence, "thesis", 2)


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
    worker_pass.tick("study", adapter=adapter)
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
    assert record["state"] == "blocked" and "(conflict)" in record["error"]
    archive.process(lambda _: adapter, upload=True)
    assert calls == [adapter]
    monkeypatch.setattr(sys, "argv", ["result_archive", "study", record["task_id"], str(record["attempt"]), "--retry-drive"])
    archive.main()
    resumed, = store.read("study")["result_archives"]
    assert resumed["state"] == "local" and resumed["manifest"] == record["manifest"]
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


@pytest.fixture
def layout(monkeypatch):
    """Exercise result delivery with an in-memory archive transport."""
    import controller
    calls = []
    module = types.ModuleType("controller.drive_layout")
    state = {"fail_after": None, "mark": True}

    def deliver(remote, root_id, project_id, campaign_id, task_id, attempt, local, manifest, save):
        calls.append(("deliver", remote, root_id, project_id, campaign_id, task_id, attempt, local, manifest))
        for number, row in enumerate(manifest):
            if state["fail_after"] == number:
                raise TimeoutError("credential details should be private")
            if state["mark"]:
                row.update(route="A", drive_id=f"id{number}", verified=True)
            save()

    def verify(remote, root_id, project_id, campaign_id, task_id, attempt, local, manifest):
        calls.append(("verify", remote, root_id, project_id, campaign_id, task_id, attempt, local, list(manifest)))
        if state.get("verify_error"):
            raise RuntimeError("unverified")

    module.deliver, module.verify = deliver, verify
    monkeypatch.setitem(sys.modules, "controller.drive_layout", module)
    monkeypatch.setattr(controller, "drive_layout", module, raising=False)
    from controller import drive_transfer as drive
    for name in ("generate_id", "upload", "verify"):
        monkeypatch.setattr(drive, name, lambda *_a, **_kw: pytest.fail("API transport used for the layout route"))
    return calls, state


def test_validate_drive_remote_is_opt_in_strict_and_never_direct():
    base = {"folder_id": "fixture_folder"}
    assert "rclone_remote" not in archive.validate_drive(base)
    assert archive.validate_drive({**base, "direct": True})["direct"] is True
    assert archive.validate_drive({**base, "direct": False, "rclone_remote": "gdrive_1"})["rclone_remote"] == "gdrive_1"
    for remote in ["gdrive:", "gdrive:path", "a/b", "", ".hidden", "-x", "a b", "x" * 65, None, 5]:
        with pytest.raises(contract.CampaignError, match="rclone_remote"):
            archive.validate_drive({**base, "direct": False, "rclone_remote": remote})
    for direct in [{}, {"direct": True}]:
        with pytest.raises(contract.CampaignError, match="direct"):
            archive.validate_drive({**base, **direct, "rclone_remote": "gdrive"})


def test_layout_delivery_is_verified_once_and_reclaim_reverifies(attempt, layout, monkeypatch):
    calls, _ = layout
    adapter, output, target, live = attempt(direct=False, remote="gdrive")
    archive.process(lambda _: adapter)
    archive.process(lambda _: adapter, upload=True)
    record, = store.read("study")["result_archives"]
    assert record["state"] == "verified"
    assert record["manifest"][0]["verified"] is True
    assert record["manifest"][0]["route"] == "A" and record["manifest"][0]["drive_id"] == "id0"
    (kind, remote, root, project, campaign, task, number, local, manifest), = calls
    assert (kind, remote, root, project, campaign, task, number) == ("deliver", "gdrive", "fixture_folder", "thesis", "study", "prepare", 1)
    assert local == archive._local(record) and manifest[0]["path"] == "nested/result"
    worker_pass.tick("study", adapter=adapter)
    assert not archive.reclaim(store.read("study"), "prepare", 1, adapter=adapter, live=live)["applied"]
    assert len(calls) == 1
    layout[1]["verify_error"] = True
    with pytest.raises(RuntimeError, match="unverified"):
        archive.reclaim(store.read("study"), "prepare", 1, adapter=adapter, live=live, apply=True)
    assert (target / "nested/result").is_file() and (output / "nested/result").is_file()
    layout[1]["verify_error"] = False
    assert archive.reclaim(store.read("study"), "prepare", 1, adapter=adapter, live=live, apply=True)["applied"]
    kind, remote, root, project, campaign, task, number, local, manifest = calls[-1]
    assert (kind, remote, root, project, campaign, task, number) == ("verify", "gdrive", "fixture_folder", "thesis", "study", "prepare", 1)
    assert manifest[0]["sha256"] and not (target / "nested/result").exists() and not (output / "nested/result").exists()
    assert store.read("study")["result_archives"][0]["state"] == "reclaimed"


def test_layout_failure_or_unmarked_rows_never_mark_verified(attempt, layout):
    calls, state = layout
    adapter, _, target, live = attempt(direct=False, remote="gdrive")
    archive.process(lambda _: adapter)
    state["fail_after"] = 0
    archive.process(lambda _: adapter, upload=True)
    record, = store.read("study")["result_archives"]
    assert record["state"] == "local" and record["error"] and "credential details" not in json.dumps(store.read("study"))
    state.update(fail_after=None, mark=False)
    store.update_archive(record, "local")
    archive.process(lambda _: adapter, upload=True)
    record, = store.read("study")["result_archives"]
    assert record["state"] == "local" and record["error"]
    worker_pass.tick("study", adapter=adapter)
    with pytest.raises(contract.CampaignError, match="Drive verification"):
        archive.reclaim(store.read("study"), "prepare", 1, adapter=adapter, live=live, apply=True)
    state["mark"] = True
    store.update_archive(record, "local")
    archive.process(lambda _: adapter, upload=True)
    assert store.read("study")["result_archives"][0]["state"] == "verified"
    assert (target / "nested/result").exists() and len(calls) == 3


def test_layout_requires_intact_local_copy_before_delivery(attempt, layout):
    calls, _ = layout
    adapter, _, _, _ = attempt(direct=False, remote="gdrive")
    archive.process(lambda _: adapter)
    record, = store.read("study")["result_archives"]
    (archive._local(record) / "nested/result").write_text("changed")
    archive.process(lambda _: adapter, upload=True)
    assert calls == [] and store.read("study")["result_archives"][0]["state"] == "local"


def test_absent_remote_keeps_api_transport(attempt, monkeypatch):
    from controller import drive_transfer as drive
    module = types.ModuleType("controller.drive_layout")
    module.deliver = module.verify = lambda *_a, **_kw: pytest.fail("layout route used without rclone_remote")
    monkeypatch.setitem(sys.modules, "controller.drive_layout", module)
    adapter, _, _, live = attempt(direct=True)
    monkeypatch.setattr(drive, "generate_id", lambda _: "preallocated")
    monkeypatch.setattr(drive, "upload", lambda *_a, **_kw: None)
    monkeypatch.setattr(drive, "verify", lambda *_a, **_kw: None)
    archive.process(lambda _: adapter)
    archive.process(lambda _: adapter, upload=True)
    assert store.read("study")["result_archives"][0]["manifest"][0]["route"] == "B"
    worker_pass.tick("study", adapter=adapter)
    assert not archive.reclaim(store.read("study"), "prepare", 1, adapter=adapter, live=live)["applied"]


def test_local_publication_requires_no_drive_and_rechecks_bytes(attempt):
    adapter, _, _, _ = attempt(destination="local")
    archive.process(lambda _: adapter)
    archive.process(lambda _: pytest.fail("local campaign queued for Drive"), upload=True)
    worker_pass.tick("study", adapter=adapter)
    campaign = store.read("study")
    assert campaign["state"] == "completed"
    record, = campaign["result_archives"]
    assert record["state"] == "local_verified"
    assert campaigns.artifact("study", "prepare", "nested/result").read_bytes() == b"value"
    (archive._local(record) / "nested/result").write_bytes(b"other")
    with pytest.raises(contract.Conflict):
        campaigns.artifact("study", "prepare", "nested/result")


def test_drive_read_after_transfer_and_restart(attempt, monkeypatch):
    from controller import drive_transfer as drive, http
    adapter, output, target, live = attempt(destination="gdrive", direct=False)
    archive.process(lambda _: adapter)
    worker_pass.tick("study", adapter=adapter)
    assert store.read("study")["state"] == "completed"
    query = dict(project_id=["thesis"], task_id=["prepare"], attempt=["1"], path=["nested/result"])

    def fetch(**changes):
        return http.handle(http.Request("GET", "/api/v1/campaigns/study/artifacts", {**query, **changes}))

    assert fetch().status == 503
    monkeypatch.setattr(drive, "generate_id", lambda _: "known_id")
    monkeypatch.setattr(drive, "upload", lambda *args: None)
    monkeypatch.setattr(drive, "verify", lambda *args: None)
    archive.process(lambda _: adapter, upload=True)
    record, = store.read("study")["result_archives"]
    assert record["state"] == "verified"
    assert not (archive._local(record) / "nested/result").exists()
    assert not (store.root("study") / "results/prepare/nested/result").exists()
    assert fetch(project_id=["wrong"]).status == 404
    assert fetch(attempt=["2"]).status == 404
    assert fetch(path=["../unknown"]).status == 400
    assert fetch(path=["ignored"]).status == 404
    assert campaigns.artifact("study", "prepare", "example.out").read_text() == "local diagnostic"

    def restore(folder, identity, digest, size, target):
        assert (folder, identity, size) == ("fixture_folder", "known_id", 5)
        target.write_bytes(b"value")

    monkeypatch.setattr(drive, "restore", restore)
    response = fetch()
    assert response.status == 200
    with response.file_stream as source:
        assert source.read() == b"value"
    monkeypatch.setattr(drive, "restore", lambda *args: args[-1].write_bytes(b"wrong"))
    assert fetch().status == 409
    with pytest.raises(contract.Conflict):
        archive.reclaim(store.read("study"), "prepare", 1, live=live, adapter=adapter, apply=True)
    assert (target / "nested/result").exists() and (output / "nested/result").exists()
    monkeypatch.setattr(drive, "restore", restore)
    archive.reclaim(store.read("study"), "prepare", 1, live=live, adapter=adapter, apply=True)
    assert not (target / "nested/result").exists() and not (output / "nested/result").exists()
    with fetch().file_stream as source:
        assert source.read() == b"value"


def test_protected_drive_copy_survives_missing_scratch(attempt):
    adapter, output, _, _ = attempt(result_bytes=4)
    archive.process(lambda _: adapter)
    (output / "nested/result").unlink()
    archive.process(lambda _: adapter)
    record, = store.read("study")["result_archives"]
    assert record["state"] == "protected" and record["manifest"][0]["recovery"]
    assert "no longer matches" in record["error"]
    archive.use_recovery(record)
    assert record["state"] == "local"


def test_a_local_result_that_cannot_be_staged_still_ends_its_task(attempt):
    """The verified controller copy is the final result of result_storage local, so staging on home or PI is optional."""
    adapter, output, target, live = attempt(destination="local", result_bytes=4)
    archive.process(lambda _: adapter)
    record, = store.read("study")["result_archives"]
    assert record["state"] == "local_verified" and record["staged_bytes"] == 0 and not target.exists()
    causes = [e["payload"]["error"] for e in store.results("study")["events"] if e["payload"].get("state") == "protected"]
    assert len(causes) == 1 and "5 bytes, more than the 4 left of result_bytes" in causes[0]
    worker_pass.tick("study", adapter=adapter)
    assert store.read("study")["state"] == "completed"
    archive.reclaim(store.read("study"), "prepare", 1, adapter=adapter, live=live, apply=True)
    assert not (output / "nested/result").exists() and (output / "ignored").exists()
    assert store.read("study")["result_archives"][0]["state"] == "reclaimed"
    assert campaigns.artifact("study", "prepare", "nested/result").read_bytes() == b"value"


def test_a_removal_needs_proof_that_a_folder_never_existed(tmp_path):
    """An unmounted or unreadable result root must not look like a finished removal."""
    from controller import result_snapshot
    anchor = tmp_path / "home"
    request = {"action": "remove", "anchor": str(anchor), "source": str(anchor / "owned/a1"), "names": ["out"], "expected": []}
    with pytest.raises(FileNotFoundError):
        result_snapshot.run(request)
    (anchor / "owned").mkdir(parents=True)
    assert result_snapshot.run(request) == []
    with pytest.raises(FileNotFoundError):
        result_snapshot.run({key: value for key, value in request.items() if key != "anchor"})
    (anchor / "owned").chmod(0)
    try:
        with pytest.raises(PermissionError):
            result_snapshot.run(request)
    finally:
        (anchor / "owned").chmod(0o700)


def test_a_protected_local_result_of_an_older_controller_is_published(attempt):
    adapter, output, _, _ = attempt(destination="local")
    record, = store.read("study")["result_archives"]
    path = archive._local(record) / "nested/result"
    path.parent.mkdir(parents=True)
    path.write_text("value")
    receipt = {"path": "nested/result", "size_bytes": 5, "sha256": hashlib.sha256(b"value").hexdigest(), "recovery": True}
    record["manifest"] = [receipt]
    store.update_archive(record, "protected", error="staging blocked")
    (output / "nested/result").unlink()
    path.write_text("other")
    archive.process(lambda _: adapter)
    record, = store.read("study")["result_archives"]
    assert record["state"] == "protected" and "a copy differs" in record["error"]
    path.write_text("value")
    archive.process(lambda _: adapter)
    assert store.read("study")["result_archives"][0]["state"] == "local_verified"


def test_the_archive_error_gives_the_cause_without_a_path(attempt, monkeypatch):
    adapter, output, _, _ = attempt()
    monkeypatch.setattr(archive.managed_storage, "_quota", lambda *_: None)
    archive.process(lambda _: adapter)
    record, = store.read("study")["result_archives"]
    assert record["state"] == "protected" and "home writable directory quota could not be verified" in record["error"]
    def lost(*args, **kwargs):
        raise subprocess.TimeoutExpired("ssh /private/path", 1)
    monkeypatch.setattr(adapter, "command", lost)
    archive.process(lambda _: adapter)
    error = store.read("study")["result_archives"][0]["error"]
    assert "a remote command or a transfer failed" in error and "/private" not in error


def test_local_reclamation_requires_intact_destination(attempt):
    adapter, output, target, live = attempt(destination="local")
    archive.process(lambda _: adapter)
    worker_pass.tick("study", adapter=adapter)
    campaign = store.read("study")
    local = campaigns.artifact("study", "prepare", "nested/result")
    local.write_bytes(b"other")
    with pytest.raises(ValueError):
        archive.reclaim(campaign, "prepare", 1, live=live, adapter=adapter, apply=True)
    assert (target / "nested/result").exists() and (output / "nested/result").exists()
    local.write_bytes(b"value")
    archive.reclaim(campaign, "prepare", 1, live=live, adapter=adapter, apply=True)
    assert not (target / "nested/result").exists() and not (output / "nested/result").exists()
    assert campaigns.artifact("study", "prepare", "nested/result").read_bytes() == b"value"


def test_retry_rechecks_previously_published_drive_file(attempt, monkeypatch):
    from controller import drive_transfer as drive
    adapter, _, _, _ = attempt(destination="gdrive", direct=False, checkpoint=True)
    archive.process(lambda _: adapter)
    ids = iter(["first", "second"])
    monkeypatch.setattr(drive, "generate_id", lambda _: next(ids))
    uploads = []

    def upload(sender, folder, identity, *args):
        uploads.append(identity)
        if len(uploads) == 2:
            raise drive.DriveTransferError("transient", "outage")

    monkeypatch.setattr(drive, "upload", upload)
    monkeypatch.setattr(drive, "verify", lambda *_: None)
    archive.process(lambda _: adapter, upload=True)
    assert uploads == ["first", "second"]

    def removed(sender, folder, identity, *args):
        if identity == "first":
            raise drive.DriveTransferError("verification", "missing")

    monkeypatch.setattr(drive, "verify", removed)
    archive.process(lambda _: adapter, upload=True)
    record, = store.read("study")["result_archives"]
    assert record["state"] == "blocked"
    for item in record["manifest"]:
        assert (archive._local(record) / item["path"]).is_file()


def test_http_pins_verified_local_file(attempt):
    from controller import http
    adapter, _, _, _ = attempt(destination="local")
    archive.process(lambda _: adapter)
    worker_pass.tick("study", adapter=adapter)
    response = http.handle(http.Request("GET", "/api/v1/campaigns/study/artifacts",
                                        dict(task_id=["prepare"], path=["nested/result"])))
    with response.file_stream as stream:
        path = campaigns.artifact("study", "prepare", "nested/result")
        path.unlink()
        path.write_bytes(b"other")
        assert stream.read() == b"value"


@pytest.mark.parametrize("failed_entry", ["nested/result", "nested", "a1", "archives"])
def test_local_publication_waits_for_durable_attempt(attempt, failed_entry, monkeypatch):
    adapter, _, target, _ = attempt(destination="local")
    record, = store.read("study")["result_archives"]
    local = archive._local(record)
    entry = local.parent.parent if failed_entry == "archives" else local if failed_entry == "a1" else local / failed_entry
    sync = archive.os.fsync

    def fail(fd):
        if Path(f"/proc/self/fd/{fd}").resolve() == entry:
            raise OSError("sync failed")
        sync(fd)

    with monkeypatch.context() as patch:
        patch.setattr(archive.os, "fsync", fail)
        for _ in range(2):
            archive.process(lambda _: adapter)
            record, = store.read("study")["result_archives"]
            assert record["state"] == "staged"
            assert (target / "nested/result").read_bytes() == b"value"
    archive.process(lambda _: adapter)
    assert store.read("study")["result_archives"][0]["state"] == "local_verified"


def test_api_checks_earlier_payload_after_last_upload(attempt, monkeypatch):
    from controller import drive_transfer as drive
    adapter, _, _, _ = attempt(destination="gdrive", direct=False, checkpoint=True)
    archive.process(lambda _: adapter)
    ids = iter(["first", "second"])
    uploads = []

    def verify(sender, folder, identity, *args):
        if identity == "first" and "second" in uploads:
            raise drive.DriveTransferError("verification", "content changed")

    monkeypatch.setattr(drive, "generate_id", lambda _: next(ids))
    monkeypatch.setattr(drive, "upload", lambda sender, folder, identity, *args: uploads.append(identity))
    monkeypatch.setattr(drive, "verify", verify)
    archive.process(lambda _: adapter, upload=True)
    record, = store.read("study")["result_archives"]
    assert record["state"] == "blocked"
    assert (archive._local(record) / "nested/result").is_file()


def test_normalized_output_alias_does_not_fail_drive_task(attempt):
    adapter, _, _, _ = attempt(destination="gdrive", outputs=["nested/result", "./nested/result"])
    archive.process(lambda _: adapter)
    worker_pass.tick("study", adapter=adapter)
    campaign = store.read("study")
    assert campaign["state"] == "completed"
    assert len(campaign["tasks"][0]["artifacts"]["files"]) == 1


class ClosedLogin:
    def command(self, *args, **kwargs):
        raise cluster_access.LoginClosed("unity")


@pytest.mark.parametrize("item, case", [("interrupted", "closed"), ("interrupted", "laneless"), ("legacy", "laneless")])
def test_a_drive_upload_that_the_cluster_refuses_finishes_through_the_controller(attempt, monkeypatch, item, case):
    """The queue does not guess which record needs the cluster. The upload tries, and a refused call falls back."""
    from controller import drive_transfer as drive
    adapter, _, _, _ = attempt(direct=True)
    archive.process(lambda _: adapter)
    record = store.read("study")["result_archives"][0]
    if item == "interrupted":
        record["manifest"][0].update(route="B", drive_id="preallocated")  # The upload through the cluster stopped.
    store.update_archive(record, "local")
    if case == "laneless":
        with store._write() as con:
            con.execute("UPDATE campaigns SET spec=json_set(spec,'$.backend.ssh_host','removed','$.backend.manual_login',json('true'))")
        sender = campaigns.slurm_adapter(store.read("study"))
        monkeypatch.setattr(cluster_access, "_run_command", lambda *args, **kwargs: pytest.fail("a process started"))
    else:
        sender = ClosedLogin()
        monkeypatch.setattr(cluster_access, "login_closed", lambda: True)
    for name in ("generate_id", "upload", "verify"):
        real = getattr(drive, name)
        monkeypatch.setattr(drive, name, lambda remote, *args, real=real: real(remote, *args) if remote else "preallocated")
    archive.process(lambda _: sender, upload=True)
    record = store.read("study")["result_archives"][0]
    assert record["state"] == "verified" and record["manifest"][0]["route"] == "A", record
