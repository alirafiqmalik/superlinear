import json
import os
import shlex
import subprocess
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from http.server import ThreadingHTTPServer
from urllib.request import urlopen

import pytest

from controller import campaigns, campaign_contract as contract, campaign_store as store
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
        if timeout == 12:
            return subprocess.CompletedProcess(command, 0, "10000 10 9990", "")
        argv = shlex.split(command)
        action = argv[-1]
        self.actions.append(action)
        # Substitute the site mount only. Run the shipped login-node code and fake site CLIs.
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


def idle(monkeypatch):
    monkeypatch.setattr(lease, "IDLE", 0)
    lease.maintain()


def test_concurrent_first_acceptance_and_resend(setup, monkeypatch):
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
    idle(monkeypatch)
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


def test_recover_both_lost_replies(setup, monkeypatch):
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
        idle(monkeypatch)
    assert lease.status()["phase"] == "releasing"
    with pytest.raises(contract.Unavailable):
        campaigns.create(dict(raw, campaign_id="second"))
    lease.maintain()
    assert lease.status()["phase"] == "idle"
    assert site.calls() == ["allocate", "release"]


def test_expiry_and_unknown_data_hold(setup, monkeypatch):
    site, raw = setup
    site.expiry = int(time.time()) + lease.DAY
    with pytest.raises(contract.Unavailable, match="margin"):
        campaigns.create(raw)
    directory = next(site.root.glob("*-unityctl-*"))
    (directory / "unrelated").touch()
    with pytest.raises(contract.Unavailable, match="unknown"):
        idle(monkeypatch)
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
    campaign = campaigns.create(raw)
    campaigns.cancel("first")
    campaign.update(state="completed", attempts=[dict(task_id="run", attempt=1, job_name="batch", state="completed")])
    campaign["tasks"][0]["state"] = "completed"
    item = dict(task_id="run", attempt=1, manifest=[], updated=time.time(), state="blocked")
    campaign["result_archives"] = [item]
    monkeypatch.setattr(store, "read", lambda identity: campaign)
    idle(monkeypatch)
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
    monkeypatch.setattr(lease, "IDLE", 0)
    with ThreadPoolExecutor(2) as pool:
        releasing = pool.submit(lease.maintain)
        assert entered.wait(5)
        admission = pool.submit(campaigns.create, dict(raw, campaign_id="next"))
        resume.set()
        releasing.result()
        assert admission.result()["spec"]["backend"]["remote_root"] != before
    assert site.calls() == ["allocate", "release", "allocate"]


def test_foreign_output_and_fresh_source_are_held(setup, monkeypatch):
    site, raw = setup
    campaign = campaigns.create(raw)
    campaigns.cancel("first")
    root = next(site.root.glob("*-unityctl-*")) / "controller"
    outputs = root / "campaigns/first/outputs/run"
    outputs.mkdir(parents=True)
    (outputs / "unexpected").write_text("preserve me")
    with pytest.raises(contract.Unavailable, match="undeclared"):
        idle(monkeypatch)
    assert (outputs / "unexpected").read_text() == "preserve me"
    (outputs / "unexpected").unlink()
    digest = campaign["spec"]["bundle_manifest"]["sha256"]
    cache = root / "source-cache" / digest
    (cache / "source").mkdir(parents=True)
    (cache / ".controller-source-manifest-sha256").write_text(digest)
    (cache / ".bundle-sha256").touch()
    with pytest.raises(contract.Unavailable, match="cache grace"):
        lease.maintain()
    assert site.calls() == ["allocate"]
    os.utime(cache, (0, 0))
    lease.maintain()
    assert site.calls() == ["allocate", "release"]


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
    idle(monkeypatch)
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


def test_protected_manual_configuration_and_omitted_obligation(setup):
    site, raw = setup
    live = campaigns.settings()
    scratch = live["managed_storage"]["scratch"]
    scratch.update(eligible=True, expires_at=int(time.time()) + 10 * lease.DAY)
    live["storage_index"]["pools"]["scratch"] = dict(kind="personal", roots=[scratch["path"]],
            quota_path=scratch["quota_anchor"], remote_root=scratch["path"])
    campaigns.configure(dict(live, automatic_scratch=False))
    campaigns.create(raw)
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
