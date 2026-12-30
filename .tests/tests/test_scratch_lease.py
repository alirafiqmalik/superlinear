import hashlib
import json
import os
import shlex
import shutil
import subprocess
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from http.server import ThreadingHTTPServer
from urllib.request import urlopen

import pytest

from controller import campaigns, campaign_contract as contract, campaign_lifecycle as lifecycle, campaign_store as store
from controller import result_archive, scratch_lease as lease, serve


class Site:
    lose = None
    expiry = None

    def __init__(self, root):
        self.root = root
        self.actions = []
        script = r"""#!/bin/bash
set -eu
cd "$SITE"
test "$1" = -F && test "$2" = workspace || exit 2
p="$SITE/$(id -un)-$3"
case "${0##*/}" in
ws_list)
    if test -d "$p"; then
        echo "id: $3"
        echo "     workspace directory  : $p"
        echo "     expiration date      : $(date -u -d "@$EXPIRY" '+%a %b %e %T %Y')"
        echo "     filesystem name      : workspace"
    fi ;;
ws_allocate)
    test "$4" = 30
    mkdir -m 700 "$p"
    echo allocate >> actions ;;
ws_release)
    test "$#" = 3
    mv "$p" "$p.released"
    echo release >> actions ;;
esac
"""
        for name in ("ws_allocate", "ws_list", "ws_release"):
            path = root / name
            path.write_text(script)
            path.chmod(0o700)

    def command(self, command, timeout, input=None):
        if command.startswith("timeout --kill-after=1s ") and shlex.split(command)[-1] in ("scratch", "home", "pi"):
            return subprocess.CompletedProcess(command, 0, "10000 10 9990", "")
        argv = shlex.split(command)
        action = argv[-1]
        self.actions.append(action)
        argv[-2] = argv[-2].replace('parent = Path(request["parent"])', 'parent = Path(os.environ["SITE"])').replace(
            're.fullmatch(r"/scratch[0-9]*/workspace", str(parent))', 'parent == Path(os.environ["SITE"])')
        env = dict(os.environ, SITE=str(self.root), PATH=str(self.root) + ":" + os.environ["PATH"],
                   LC_ALL="C", TZ="UTC", EXPIRY=str(self.expiry or int(time.time()) + 30 * lease.DAY))
        input = input.replace("/scratch4/workspace", str(self.root))
        result = subprocess.run(argv, input=input, env=env, text=True, capture_output=True, timeout=timeout)
        result.stdout = result.stdout.replace(str(self.root), "/scratch4/workspace")
        if action == self.lose:
            self.lose = None
            assert not result.returncode, result.stderr
            raise subprocess.TimeoutExpired("ssh", timeout)
        return result

    def cancel(self, jobs):
        assert not jobs

    def calls(self):
        return (self.root / "actions").read_text().splitlines()


@pytest.fixture
def setup(tmp_data_dir, tmp_path, monkeypatch):
    site = Site(tmp_path)
    monkeypatch.setattr(campaigns, "SlurmAdapter", lambda settings: site)
    source = tmp_path / "source"
    source.mkdir()
    (source / "input").write_text("data")

    def location(pool, anchor):
        return dict(path=anchor + "/controller", quota_anchor=anchor, quota_pool=pool, headroom_bytes=0, eligible=True)

    scratch = dict(location("scratch", "/scratch4/workspace/operator-template"), eligible=False,
                   margin_seconds=lease.DAY, expires_at=1)
    policy = dict(scratch=scratch, home=location("home", "/home/operator"),
                  pi=location("pi", "/work/group/operator"), drive={"folder_id": "fixture_folder"})
    pools = {"pi": {"roots": ["/work/group/operator"], "remote_root": "/work/group/operator/controller"}}
    campaigns.configure(dict(account="group", managed_storage=policy, automatic_scratch=True, storage_index={"pools": pools}))
    return site, dict(schema_version=1, campaign_id="first", bundle={"path": str(source)},
                      storage_bytes=30, result_bytes=5, tasks=[{"task_id": "run", "argv": ["true"], "outputs": ["out"]}])


def test_concurrent_first_acceptance_and_resend(setup):
    site, raw = setup
    with pytest.raises(contract.CampaignError):
        campaigns.create(dict(raw, storage_bytes=1))
    assert not site.actions
    with ThreadPoolExecutor(2) as pool:
        a, b = pool.map(campaigns.create, (raw, dict(raw, campaign_id="second")))
    assert site.calls() == ["allocate"]
    root = a["spec"]["backend"]["remote_root"]
    assert b["spec"]["backend"]["remote_root"] == root
    assert campaigns.settings()["storage_index"]["pools"]["scratch"]["roots"] == [root]
    assert campaigns.create(raw)["idempotent"]
    assert site.actions == ["allocate", "inspect"]
    campaigns.cancel("first")
    lease.maintain()
    assert "unfinished" in lease.status()["reason"]
    campaigns.cancel("second")
    with result_archive._exclusive("drive.lock"):
        lease.maintain()
        assert "transfer" in lease.status()["reason"]
    lease.maintain()
    assert site.calls() == ["allocate", "release"]
    assert "scratch" not in campaigns.settings()["storage_index"]["pools"]
    assert campaigns.create(raw)["idempotent"]
    new = campaigns.create(dict(raw, campaign_id="third"))
    assert new["spec"]["backend"]["remote_root"] != root
    assert site.calls() == ["allocate", "release", "allocate"]


def test_recover_both_lost_replies(setup):
    site, raw = setup
    site.lose = "allocate"
    with pytest.raises(contract.Unavailable):
        campaigns.create(raw)
    assert lease.status()["phase"] == "allocating"
    lease.maintain()
    assert campaigns.create(raw)["state"] == "accepted"
    campaigns.cancel("first")
    site.lose = "release"
    with pytest.raises(contract.Unavailable):
        lease.maintain()
    assert lease.status()["phase"] == "releasing"
    with pytest.raises(contract.Unavailable):
        campaigns.create(dict(raw, campaign_id="second"))
    lease.maintain()
    assert lease.status()["phase"] == "idle"
    assert site.calls() == ["allocate", "release"]


def test_expiry_and_unknown_data_hold(setup):
    site, raw = setup
    site.expiry = int(time.time()) + lease.DAY
    with pytest.raises(contract.Unavailable, match="margin"):
        campaigns.create(raw)
    directory = next(site.root.glob("*-unityctl-*"))
    (directory / "unrelated").touch()
    with pytest.raises(contract.Unavailable, match="unknown"):
        lease.maintain()
    assert site.calls() == ["allocate"]
    with pytest.raises(contract.CampaignError, match="detach"):
        campaigns.configure({"automatic_scratch": False})
    (directory / ".controller-lease").write_text("different")
    with pytest.raises(contract.Unavailable, match="proof"):
        campaigns.create(raw)


def test_manual_protection_and_loopback_status(setup):
    site, raw = setup
    live = campaigns.settings()
    scratch = live["managed_storage"]["scratch"]
    scratch.update(eligible=True, expires_at=int(time.time()) + 10 * lease.DAY)
    live["storage_index"]["pools"]["scratch"] = dict(kind="personal", roots=[scratch["path"]],
            quota_path=scratch["quota_anchor"], remote_root=scratch["path"])
    campaigns.configure(live)
    campaigns.create(raw)
    campaigns.cancel("first")
    lease.maintain()
    assert not site.actions
    with ThreadingHTTPServer(("127.0.0.1", 0), serve.Handler) as server:
        thread = threading.Thread(target=server.serve_forever)
        thread.start()
        try:
            with urlopen(f"http://127.0.0.1:{server.server_port}/api/v1/backend", timeout=5) as response:
                reply = json.load(response)
            assert reply["scratch_lease"]["phase"] == "manual"
            assert "_lease" not in reply["settings"]
        finally:
            server.shutdown()
            thread.join()


def test_retention_and_blocked_archive(setup, monkeypatch):
    site, raw = setup
    campaigns.update_storage_policy({"result_retention_seconds": 7 * lease.DAY})
    campaign = campaigns.create(raw)
    campaigns.cancel("first")
    campaign.update(state="completed", attempts=[dict(task_id="run", attempt=1, job_name="batch", state="completed")])
    campaign["tasks"][0]["state"] = "completed"
    item = dict(task_id="run", attempt=1, manifest=[], updated=time.time(), state="blocked")
    campaign["result_archives"] = [item]
    monkeypatch.setattr(store, "read", lambda identity: campaign)
    lease.maintain()
    assert "blocked" in lease.status()["reason"]
    item.update(state="verified")
    lease.maintain()
    assert "retention" in lease.status()["reason"]
    item["updated"] -= 8 * lease.DAY
    lease.maintain()
    assert site.calls() == ["allocate", "release"]


def test_release_and_new_work_serialize(setup, monkeypatch):
    site, raw = setup
    before = campaigns.create(raw)["spec"]["backend"]["remote_root"]
    campaigns.cancel("first")
    entered, resume = threading.Event(), threading.Event()
    original = lease._call

    def call(command, action, state, **extra):
        if action == "release":
            entered.set()
            assert resume.wait(5)
        return original(command, action, state, **extra)

    monkeypatch.setattr(lease, "_call", call)
    with ThreadPoolExecutor(2) as pool:
        releasing = pool.submit(lease.maintain)
        assert entered.wait(5)
        admission = pool.submit(campaigns.create, dict(raw, campaign_id="next"))
        resume.set()
        releasing.result()
        assert admission.result()["spec"]["backend"]["remote_root"] != before
    assert site.calls() == ["allocate", "release", "allocate"]


def test_zero_grace_still_preserves_unknown_outputs_and_sources(setup):
    site, raw = setup
    campaigns.create(raw)
    campaigns.cancel("first")
    root = next(site.root.glob("*-unityctl-*")) / "controller"
    outputs = root / "campaigns/first/outputs/run"
    outputs.mkdir(parents=True)
    (outputs / "unexpected").write_text("preserve me")
    with pytest.raises(contract.Unavailable, match="undeclared"):
        lease.maintain()
    assert (outputs / "unexpected").read_text() == "preserve me"
    (outputs / "unexpected").unlink()
    unknown = root / "source-cache" / ("a" * 64)
    unknown.mkdir(parents=True)
    with pytest.raises(contract.Unavailable, match="unknown source"):
        lease.maintain()
    assert site.calls() == ["allocate"]


def stage_source(site, campaign):
    root = next(site.root.glob("*-unityctl-*")) / "controller"
    digest = campaign["spec"]["bundle_manifest"]["sha256"]
    cache = root / "source-cache" / digest
    (cache / "source").mkdir(parents=True)
    (cache / ".controller-source-manifest-sha256").write_text(digest)
    (cache / ".bundle-sha256").touch()
    work = root / "campaigns" / campaign["id"]
    work.mkdir(parents=True)
    (work / "source").symlink_to(cache / "source")
    return cache, work


def test_cache_grace_uses_exact_configured_hours(setup):
    site, raw = setup
    index = campaigns.settings()["storage_index"]
    campaigns.configure({"storage_index": {**index, "reclaim_grace_hours": 1}})
    cache, _ = stage_source(site, campaigns.create(raw))
    campaigns.cancel("first")
    lease.maintain()
    assert lease.status()["reason"] == "source cache grace"
    assert lease.status()["phase"] == "active"
    assert site.calls() == ["allocate"]
    two_hours_ago = time.time() - 7200
    os.utime(cache, (two_hours_ago, two_hours_ago))
    lease.maintain()
    assert site.calls() == ["allocate", "release"]


def test_live_idle_setting_can_clear_a_wait(setup):
    site, raw = setup
    campaigns.configure({"scratch_idle_seconds": 600})
    campaigns.create(raw)
    campaigns.cancel("first")
    lease.maintain()
    assert lease.status()["reason"] == "idle grace"
    assert site.calls() == ["allocate"]
    campaigns.configure({"scratch_idle_seconds": 0})
    lease.maintain()
    assert site.calls() == ["allocate", "release"]


def test_a_lease_near_expiry_releases_without_idle_grace(setup):
    site, raw = setup
    site.expiry = int(time.time()) + lease.DAY + 36000
    campaigns.configure({"scratch_idle_seconds": 600})
    campaigns.create(raw)
    campaigns.cancel("first")
    lease.maintain()
    assert site.calls() == ["allocate", "release"]


@pytest.mark.parametrize("late_write", [False, True])
def test_release_on_first_verified_pass_after_retry_with_zero_delays(setup, late_write):
    site, raw = setup
    assert campaigns.settings()["managed_storage"]["drive"]["retention_seconds"] == 0
    cache, work = stage_source(site, campaigns.create(dict(raw, max_attempts=2)))
    future = time.time() + 120
    os.utime(cache, (future, future))
    store.record_intent("first", "run", lifecycle.intent(1, "batch1"))
    first = store.request_archive("first", "run", 1)
    store.update_archive(first, "empty")
    store.record_transition("first", "run", "waiting", observation={"state": "PREEMPTED"})
    lease.maintain()
    assert site.calls() == ["allocate"]
    store.record_intent("first", "run", lifecycle.intent(2, "batch2"))
    output = work / "outputs/run/out"
    output.parent.mkdir(parents=True)
    output.write_bytes(b"done")
    final = store.request_archive("first", "run", 2)
    final["manifest"] = [dict(path="out", sha256=hashlib.sha256(b"done").hexdigest(), size_bytes=4)]
    store.update_archive(final, "local")
    store.record_transition("first", "run", "completed")
    store.roll_up("first")
    lease.maintain()
    assert "archive local" in lease.status()["reason"]
    assert site.calls() == ["allocate"]
    store.update_archive(final, "verified")
    if late_write:
        output.write_bytes(b"late")
        with pytest.raises(contract.Unavailable, match="output changed"):
            lease.maintain()
        assert site.calls() == ["allocate"]
        assert output.read_bytes() == b"late"
        return
    lease.maintain()
    assert site.calls() == ["allocate", "release"]
    assert lease.status()["phase"] == "idle"


def test_missing_expired_manual_lease_can_transition_without_release(setup):
    site, raw = setup
    live = campaigns.settings()
    scratch = live["managed_storage"]["scratch"]
    import pwd
    anchor = "/scratch4/workspace/" + pwd.getpwuid(os.getuid()).pw_name + "-expired"
    scratch.update(eligible=True, path=anchor + "/controller", quota_anchor=anchor)
    live["storage_index"]["pools"]["scratch"] = dict(kind="personal", roots=[scratch["path"]],
            quota_path=anchor, remote_root=scratch["path"])
    campaigns.configure(live)
    campaigns.create(raw)
    assert site.calls() == ["allocate"]
    assert lease.status()["phase"] == "active"


def test_manual_handover_needs_proof_and_completed_cleanup(setup, monkeypatch):
    import pwd
    site, raw = setup
    live = campaigns.settings()
    expiry = site.expiry = int(time.time()) + 10 * lease.DAY
    directory = site.root / (pwd.getpwuid(os.getuid()).pw_name + "-unityctl-manual")
    directory.mkdir(mode=0o700)
    (directory / "controller").mkdir()
    anchor = "/scratch4/workspace/" + directory.name
    scratch = live["managed_storage"]["scratch"]
    scratch.update(eligible=True, path=anchor + "/controller", quota_anchor=anchor, expires_at=expiry)
    live["storage_index"]["pools"]["scratch"] = dict(kind="personal", roots=[scratch["path"]],
            quota_path=anchor, remote_root=scratch["path"])
    campaigns.configure(live)
    campaigns.create(raw)
    inode = directory.stat().st_ino
    with pytest.raises(contract.CampaignError, match="incomplete"):
        lease.approve_manual(anchor, inode, expiry, ["first"])
    campaign = campaigns.cancel("first")
    campaign["result_archives"] = [dict(task_id="run", attempt=1, state="reclaimed", manifest=[])]
    monkeypatch.setattr(store, "read", lambda identity: campaign)
    with pytest.raises(contract.Unavailable, match="identity"):
        lease.approve_manual(anchor, inode + 1, expiry, ["first"])
    assert lease.status()["phase"] == "manual"
    lease.approve_manual(anchor, inode, expiry, ["first"])
    assert directory.exists()
    lease.maintain()
    assert site.calls() == ["release"]


def test_scratch_reclaim_logs_survive_release(setup):
    from controller import storage_index
    site, raw = setup
    campaigns.create(raw)
    live = campaigns.settings()
    cfg = storage_index.parse(live["storage_index"])
    pools = storage_index._pools(live, cfg)
    assert storage_index._index_dir(pools["scratch"]) == storage_index._index_dir(pools["pi"])
    data = pools["pi"]["remote_root"] + "/projects/example/datasets"
    cfg["classes"][data] = "dataset"
    assert storage_index.classify(data, live, cfg) == "dataset"


@pytest.mark.parametrize("pool", ["scratch", None, "other-pool"], ids=["same-pool", "no-pool", "other-pool"])
def test_protected_manual_configuration_and_omitted_obligation(setup, pool):
    """Protection matches the path alone: a campaign without a pool or with another pool name holds the scratch."""
    site, raw = setup
    live = campaigns.settings()
    scratch = live["managed_storage"]["scratch"]
    scratch.update(eligible=True, expires_at=int(time.time()) + 10 * lease.DAY)
    live["storage_index"]["pools"]["scratch"] = dict(kind="personal", roots=[scratch["path"]],
            quota_path=scratch["quota_anchor"], remote_root=scratch["path"])
    campaigns.configure(dict(live, automatic_scratch=False))
    campaigns.create(raw)
    with store._write() as con:
        con.execute("UPDATE campaigns SET spec=" + ("json_remove(spec,'$.backend.quota_pool')" if pool is None else
                                                    "json_set(spec,'$.backend.quota_pool',?)"), () if pool is None else (pool,))
    campaigns.configure({"automatic_scratch": True})
    with pytest.raises(contract.CampaignError, match="protected"):
        campaigns.configure({"automatic_scratch": False})
    assert lease.record()["protected"] == ["first"]


def test_incomplete_site_creation_will_not_adopt_by_name(setup):
    site, raw = setup
    site.lose = "allocate"
    with pytest.raises(contract.Unavailable):
        campaigns.create(raw)
    directory = next(site.root.glob("*-unityctl-*"))
    (directory / ".controller-lease").unlink()
    with pytest.raises(contract.Unavailable, match="missing proof"):
        lease.maintain()
    assert site.calls() == ["allocate"]


def test_active_expiry_warning_does_not_release(setup, monkeypatch):
    site, raw = setup
    site.expiry = int(time.time()) + lease.DAY + 36000
    campaigns.create(raw)
    warnings = []
    monkeypatch.setattr(lease.events, "record", lambda kind, *args, **kwargs: warnings.append(kind))
    lease.maintain(working=True)
    lease.maintain(working=True)
    assert warnings == ["scratch-expiry"]
    assert site.calls() == ["allocate"]


def test_local_scratch_release_checks_controller_copy(setup):
    site, raw = setup
    _, work = stage_source(site, campaigns.create(dict(raw, result_storage="local")))
    store.record_intent("first", "run", lifecycle.intent(1, "batch1"))
    output = work / "outputs/run/out"
    output.parent.mkdir(parents=True)
    output.write_bytes(b"done")
    record = store.request_archive("first", "run", 1)
    record["manifest"] = [dict(path="out", sha256=hashlib.sha256(b"done").hexdigest(), size_bytes=4)]
    store.update_archive(record, "local_verified")
    store.record_transition("first", "run", "completed")
    store.roll_up("first")
    path = result_archive._local(record) / "out"
    path.parent.mkdir(parents=True)
    path.write_bytes(b"late")
    lease.maintain()
    assert "local result failed verification" in lease.status()["reason"]
    assert site.calls() == ["allocate"]
    path.write_bytes(b"done")
    lease.maintain()
    assert site.calls() == ["allocate", "release"]
    assert path.read_bytes() == b"done"


def finished_local(site, raw, identity="first", recovery=False):
    """A finished campaign with a local result and one verified controller copy."""
    _, work = stage_source(site, campaigns.create(dict(raw, campaign_id=identity, project_id="thesis", result_storage="local")))
    store.record_intent(identity, "run", lifecycle.intent(1, "batch1"))
    output = work / "outputs/run/out"
    output.parent.mkdir(parents=True)
    output.write_bytes(b"done")
    record = store.request_archive(identity, "run", 1)
    receipt = dict(path="out", sha256=hashlib.sha256(b"done").hexdigest(), size_bytes=4)
    record["manifest"] = [dict(receipt, recovery=True) if recovery else receipt]
    store.update_archive(record, "local_verified")
    store.record_transition(identity, "run", "completed")
    store.roll_up(identity)
    path = result_archive._local(record) / "out"
    path.parent.mkdir(parents=True)
    path.write_bytes(b"done")
    return work


def test_a_local_result_without_a_staged_copy_does_not_hold_the_lease(setup):
    site, raw = setup
    finished_local(site, raw, recovery=True)
    lease.maintain()
    assert lease.status() == {"phase": "idle", "reason": "released"}
    assert site.calls() == ["allocate", "release"]


def test_local_results_are_hashed_only_when_nothing_else_holds_the_lease(setup, monkeypatch):
    site, raw = setup
    finished_local(site, raw)
    hashed = []
    verify = result_archive._verify
    monkeypatch.setattr(result_archive, "_verify", lambda *a, **k: (hashed.append(a[0].name), verify(*a, **k)))
    campaigns.configure({"scratch_idle_seconds": 3600})
    lease.maintain()
    assert lease.status()["reason"] == "idle grace" and hashed == []
    campaigns.configure({"scratch_idle_seconds": 0})
    lease.maintain()
    assert lease.status()["phase"] == "idle" and hashed == ["out"]


def test_a_lost_release_reply_does_not_hold_when_a_local_copy_changed_later(setup):
    site, raw = setup
    finished_local(site, raw)
    site.lose = "release"
    with pytest.raises(contract.Unavailable):
        lease.maintain()
    assert lease.status()["phase"] == "releasing"
    (path,) = result_archive.store.root("first").glob("archives/run/a1/out")
    path.write_bytes(b"late")
    lease.maintain()
    assert lease.status()["phase"] == "idle" and site.calls() == ["allocate", "release"]


def test_the_temporary_receipt_of_a_refused_submission_does_not_hold_the_lease(setup):
    site, raw = setup
    work = finished_local(site, raw)
    (work / "receipts").mkdir()
    (work / "receipts/batch1.tmp").write_text("")
    lease.maintain()
    assert lease.status()["phase"] == "idle"


@pytest.mark.parametrize("target, phase", [("started", "idle"), ("withdrawn", "idle"), ("/etc/passwd", "active")])
def test_only_a_known_start_marker_lets_the_lease_go(setup, target, phase):
    site, raw = setup
    work = finished_local(site, raw)
    (work / "receipts").mkdir()
    (work / "receipts/batch1.start").symlink_to(target)
    try:
        lease.maintain()
    except Exception as exc:
        assert "unknown start marker" in str(exc)
    assert lease.status()["phase"] == phase


@pytest.mark.parametrize("cancelling", [False, True])
def test_a_withdrawn_attempt_does_not_hold_the_lease(setup, cancelling):
    site, raw = setup
    finished_local(site, raw)
    campaigns.create(dict(raw, campaign_id="second"))
    store.record_intent("second", "run", lifecycle.intent(1, "batch2"))
    step = lifecycle.withdrawn({"outcome": "withdrawn"}, cancelling=cancelling, now=0)
    store.record_transition("second", "run", step.state, **step.fields)
    store.record_transition("second", "run", "cancelled")
    store.roll_up("second")
    lease.maintain()
    assert lease.status()["phase"] == "idle"


def site_removes_the_workspace(site):
    """The lease expired and the site took the directory away."""
    workspace, = (p for p in site.root.iterdir() if "unityctl" in p.name and not p.name.endswith(".released"))
    shutil.rmtree(workspace)
    path = campaigns.paths.controller_dir() / "backend.json"
    value = json.loads(path.read_text())
    value["managed_storage"]["scratch"]["expires_at"] = int(time.time()) - 10
    campaigns.paths.write_json(path, value)


def test_a_held_lease_that_the_site_removed_does_not_stop_new_campaigns(setup):
    site, raw = setup
    old = campaigns.create(raw)["spec"]["backend"]["remote_root"]
    site_removes_the_workspace(site)
    new = campaigns.create(dict(raw, campaign_id="second"))["spec"]["backend"]
    assert new["remote_root"] != old and site.calls() == ["allocate", "allocate"]
    assert lease.retired(store.read("first")["spec"]["backend"]["managed_storage"]["scratch"])
    assert campaigns.settings()["storage_index"]["pools"]["scratch"]["roots"] == [new["remote_root"]]


def test_a_task_whose_result_was_lost_with_the_workspace_ends(setup):
    """Its slot and its storage reservation must not stay held forever."""
    site, raw = setup
    campaigns.create(dict(raw, project_id="thesis", result_storage="local"))
    store.record_intent("first", "run", lifecycle.intent(1, "batch1"))
    store.record_submission("first", "run", 1, {}, lifecycle.submitted({"job_id": "21", "outcome": "accepted"}, now=0, retry_backoff_seconds=1))
    ended = {"state": "COMPLETED", "job_id": "21", "exit_code": "0:0", "fetch_attempts": 0}
    store.record_transition("first", "run", "fetching", observation=ended, job_id="21")
    store.request_archive("first", "run", 1)
    site_removes_the_workspace(site)
    result_archive.process(lambda _: site)
    assert store.read("first")["result_archives"][0]["state"] == "pending", "without the end of the lease, nothing proves the loss"
    campaigns.create(dict(raw, campaign_id="second"))
    result_archive.process(lambda _: site)
    record, = store.read("first")["result_archives"]
    assert record["state"] == "empty" and "removed the scratch workspace" in record["error"]
    site.observe = lambda *_: {}
    campaigns.tick("first", adapter=site)
    campaign = store.read("first")
    assert campaign["state"] == "failed" and "attestation" in campaign["tasks"][0]["error"]
    assert store.storage_reservations() == {"scratch": 30, "home": 5}


def test_an_unheld_lease_that_the_site_removed_ends_in_a_worker_pass(setup):
    site, raw = setup
    campaigns.create(raw)
    campaigns.cancel("first")
    site_removes_the_workspace(site)
    lease.maintain()
    assert lease.status() == {"phase": "idle", "reason": "the site removed the expired workspace"}
    assert "scratch" not in campaigns.settings()["storage_index"]["pools"]
    assert site.calls() == ["allocate"]


def test_an_unreadable_workspace_is_not_absent(setup):
    """A stale mount hides the folder, but the files can still be there."""
    from controller import scratch_site
    site, raw = setup
    folder = site.root / "closed"
    folder.mkdir()
    folder.chmod(0)
    try:
        with pytest.raises(PermissionError):
            scratch_site.missing(folder / "workspace")
    finally:
        folder.chmod(0o700)
    assert scratch_site.missing(folder / "workspace") and not scratch_site.missing(folder)


def test_acceptance_with_a_valid_lease_does_not_wait_for_the_storage_index(setup):
    site, raw = setup
    campaigns.create(raw)
    held, release = threading.Event(), threading.Event()

    def scan():
        with lease.storage_index._lock:
            held.set()
            release.wait(20)

    thread = threading.Thread(target=scan)
    thread.start()
    held.wait()
    try:
        with ThreadPoolExecutor(1) as pool:
            campaign = pool.submit(campaigns.create, dict(raw, campaign_id="second")).result(timeout=15)
            assert campaign["state"] == "accepted"
    finally:
        release.set()
        thread.join()


def test_an_expired_lease_ends_only_with_proof_of_absence(setup):
    """An operator can extend the workspace by hand. The controller then reads the new expiry."""
    site, raw = setup
    old = campaigns.create(raw)["spec"]["backend"]["remote_root"]
    path = campaigns.paths.controller_dir() / "backend.json"
    value = json.loads(path.read_text())
    value["managed_storage"]["scratch"]["expires_at"] = int(time.time()) - 10
    campaigns.paths.write_json(path, value)
    assert campaigns.create(dict(raw, campaign_id="second"))["spec"]["backend"]["remote_root"] == old
    assert campaigns.settings()["managed_storage"]["scratch"]["expires_at"] > time.time() + lease.DAY
    assert site.calls() == ["allocate"]


def test_a_repeated_lease_failure_is_reported_once(setup, monkeypatch):
    site, raw = setup
    campaigns.create(raw)
    campaigns.cancel("first")
    failure = ["ssh: connection timed out"]
    monkeypatch.setattr(site, "command", lambda *a, **k: subprocess.CompletedProcess([], 255, "", failure[0]))
    with pytest.raises(contract.Unavailable, match="timed out"):
        lease.maintain()
    lease.maintain()
    assert "timed out" in lease.status()["reason"]
    failure[0] = "workspace missing"
    with pytest.raises(contract.Unavailable, match="workspace missing"):
        lease.maintain()


def test_an_upload_claim_holds_the_scratch_of_a_cancelled_campaign(setup):
    """A cancel ends the campaign, but its upload still writes to scratch."""
    site, raw = setup
    campaigns.create(raw)
    assert store.claim_staging("first", 0, 1.0)
    campaigns.cancel("first")
    lease.maintain()
    assert "upload in progress" in lease.status()["reason"]
    assert site.calls() == ["allocate"]


def test_manual_handover_waits_for_every_upload_claim_on_the_root(setup, monkeypatch):
    """A claim of a campaign outside the handover list still writes to the root."""
    import pwd
    site, raw = setup
    live = campaigns.settings()
    expiry = site.expiry = int(time.time()) + 10 * lease.DAY
    directory = site.root / (pwd.getpwuid(os.getuid()).pw_name + "-unityctl-manual")
    directory.mkdir(mode=0o700)
    (directory / "controller").mkdir()
    anchor = "/scratch4/workspace/" + directory.name
    scratch = live["managed_storage"]["scratch"]
    scratch.update(eligible=True, path=anchor + "/controller", quota_anchor=anchor, expires_at=expiry)
    live["storage_index"]["pools"]["scratch"] = dict(kind="personal", roots=[scratch["path"]],
            quota_path=anchor, remote_root=scratch["path"])
    campaigns.configure(live)
    campaigns.create(raw)
    campaigns.create({**raw, "campaign_id": "other"})
    assert store.claim_staging("other", 0, 1.0)
    campaigns.cancel("other")
    inode = directory.stat().st_ino
    campaign = campaigns.cancel("first")
    campaign["result_archives"] = [dict(task_id="run", attempt=1, state="reclaimed", manifest=[])]
    read = store.read
    monkeypatch.setattr(store, "read", lambda identity: campaign if identity == "first" else read(identity))
    with pytest.raises(contract.CampaignError, match="claim"):
        lease.approve_manual(anchor, inode, expiry, ["first"])
    assert lease.status()["phase"] == "manual"
