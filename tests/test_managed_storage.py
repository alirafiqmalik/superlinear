import hashlib
import shlex
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace

import pytest

from controller import campaigns, managed_assets, managed_storage
from controller.campaign_contract import CampaignError


def location(anchor, pool, *, eligible=True):
    return {"path": anchor + "/controller", "quota_anchor": anchor, "quota_pool": pool,
            "headroom_bytes": 0, "eligible": eligible}


@pytest.fixture
def config():
    return {
        "scratch": {**location("/scratch/workspace", "scratch"),
                    "expires_at": int(time.time()) + 9000, "margin_seconds": 60},
        "home": location("/home/operator", "home"),
        "pi": location("/work/allocation/operator", "pi"),
        "drive": {"folder_id": "fixture_folder"},
    }


class Quotas:
    def __init__(self, *, scratch="1000 0 1000", home="100 75 25", pi="100 10 90"):
        self.values = {"scratch": scratch, "home": home, "pi": pi}
        self.calls = []

    def command(self, command, *, timeout):
        assert timeout == 12
        kind = shlex.split(command)[-1]
        self.calls.append(kind)
        return subprocess.CompletedProcess(command, 0, self.values[kind], "")


@pytest.fixture
def campaign(tmp_data_dir, tmp_path, config):
    source = tmp_path / "source"
    source.mkdir()
    (source / "input").write_text("input")
    campaigns.configure({"account": "pi_test", "managed_storage": config})
    return {"schema_version": 1, "campaign_id": "study", "bundle": {"path": str(source)},
            "storage_bytes": 30, "result_bytes": 5, "tasks": [{"task_id": "run", "argv": ["true"], "outputs": ["result"]}]}


def test_exact_home_threshold_falls_back(config):
    policy = managed_storage.parse(config)
    quotas = Quotas()
    def place(result_bytes):
        return managed_storage.select(policy, 30, result_bytes, [], {"home": 5}, set(), quotas.command)
    assert place(9)["results"]["buffer_percent"] == 10
    selected = place(10)
    assert selected["results"]["path"] == config["pi"]["path"]
    assert "buffer_percent" not in selected["results"]
    assert "threshold" in selected["reason"]
    assert quotas.calls == ["scratch", "home", "scratch", "home", "pi"]


def test_scratch_shared_assets_count_once(config):
    policy = managed_storage.parse(config)
    quotas = Quotas(scratch="100 0 100")
    asset = {"sha256": "a" * 64, "size_bytes": 50}
    reserved = {"scratch": 20}
    managed_storage.select(policy, 30, 5, [asset, asset], reserved, set(), quotas.command)
    managed_storage.select(policy, 80, 5, [asset], reserved, {asset["sha256"]}, quotas.command)
    with pytest.raises(CampaignError, match="scratch has insufficient"):
        managed_storage.select(policy, 31, 5, [asset, asset], reserved, set(), quotas.command)


def test_verified_cache_uses_pinned_read_only_regular_file(tmp_path):
    workspace = tmp_path / "workspace"
    cache = workspace / "asset-cache"
    cache.mkdir(parents=True, mode=0o700)
    content = b"pinned"
    digest = hashlib.sha256(content).hexdigest()
    asset = {"sha256": digest, "size_bytes": len(content)}
    target = cache / digest
    target.write_bytes(content)

    def command(script, *, timeout):
        return subprocess.run(["bash", "-c", script], capture_output=True, text=True, timeout=timeout)

    assert managed_assets.verified_cache(command, str(workspace), [asset]) == set()
    target.chmod(0o400)
    assert managed_assets.verified_cache(command, str(workspace), [asset]) == set()
    managed_assets.stage(SimpleNamespace(command=command), str(workspace), [asset], "")
    assert managed_assets.verified_cache(command, str(workspace), [asset]) == {digest}
    assert managed_assets.verified_cache(command, str(workspace), [{**asset, "size_bytes": 20}]) == set()

    alias = tmp_path / "alias"
    alias.symlink_to(workspace)
    assert managed_assets.verified_cache(command, str(alias), [asset]) == set()
    target.chmod(0o600)
    target.write_bytes(b"damagd")
    target.chmod(0o400)
    assert managed_assets.verified_cache(command, str(workspace), [asset]) == set()
    target.rename(cache / "real")
    target.symlink_to(cache / "real")
    assert managed_assets.verified_cache(command, str(workspace), [asset]) == set()


def test_verified_cache_fits_without_upload_reservation(campaign, config, monkeypatch):
    digest = "a" * 64
    config["assets"] = {"PIN": {"kind": "model", "path": "/path/to/asset",
                               "sha256": digest, "size_bytes": 200}}
    campaigns.configure({"managed_storage": config})
    request = {**campaign, "assets": ["PIN"]}
    quotas = Quotas(scratch="100 70 30")
    monkeypatch.setattr(campaigns, "SlurmAdapter", lambda settings: quotas)
    monkeypatch.setattr(managed_assets, "verified_cache", lambda *args, **kwargs: set())
    with pytest.raises(CampaignError, match="scratch has insufficient"):
        campaigns.create(request)
    monkeypatch.setattr(managed_assets, "verified_cache", lambda *args, **kwargs: {digest})
    accepted = campaigns.create(request)
    assets = accepted["spec"]["backend"]["assets"]
    assert assets[0]["cache_hit"] is True
    missing = SimpleNamespace(command=lambda *args, **kwargs: subprocess.CompletedProcess([], 0, "HPC_ASSET_MISSING", ""))
    with pytest.raises(RuntimeError, match="cache hit is missing"):
        managed_assets.stage(missing, config["scratch"]["path"], assets, "")
    assert quotas.calls == ["scratch", "scratch", "home"]


def test_scratch_quota_unknown_and_mount_totals_fail_closed(config):
    policy = managed_storage.parse(config)
    for value in ("unknown", f"{managed_storage.SCRATCH_CAP_BYTES + 1} 0 100"):
        quotas = Quotas(scratch=value)
        with pytest.raises(CampaignError, match="scratch writable directory quota"):
            managed_storage.select(policy, 30, 5, [], {}, set(), quotas.command)
        assert quotas.calls == ["scratch"]


def test_no_fit_refuses_before_bundle_publication(campaign, monkeypatch):
    quotas = Quotas(home="100 95 5", pi="100 96 4")
    monkeypatch.setattr(campaigns, "SlurmAdapter", lambda settings: quotas)
    monkeypatch.setattr(campaigns.bundle_storage, "publish", lambda *args: pytest.fail("published bundle"))
    with pytest.raises(CampaignError, match="no result staging pool fits"):
        campaigns.create(campaign)
    with pytest.raises(FileNotFoundError):
        campaigns.store.read(campaign["campaign_id"])


def test_acceptance_requires_rounded_longest_walltime(campaign, config, monkeypatch):
    now = int(time.time())
    monkeypatch.setattr(managed_storage.time, "time", lambda: now)
    quotas = Quotas()
    monkeypatch.setattr(campaigns, "SlurmAdapter", lambda settings: quotas)
    config["scratch"]["expires_at"] = now + config["scratch"]["margin_seconds"] + 119
    campaigns.configure({"managed_storage": config})
    campaign["tasks"].append({**campaign["tasks"][0], "task_id": "long"})
    campaign["tasks"][0]["resources"] = {"walltime_seconds": 60}
    campaign["tasks"][1]["resources"] = {"walltime_seconds": 61}
    with pytest.raises(CampaignError, match="scratch lease"):
        campaigns.create(campaign)
    assert quotas.calls == []


def test_plan_validates_declaration_without_cluster_io(campaign, monkeypatch):
    monkeypatch.setattr(campaigns, "SlurmAdapter", lambda settings: pytest.fail("accessed cluster"))
    missing = dict(campaign)
    missing.pop("result_bytes")
    with pytest.raises(CampaignError, match="result_bytes"):
        campaigns.plan(missing)
    assert campaigns.plan(campaign)["campaign_id"] == campaign["campaign_id"]


def test_concurrent_acceptance_and_idempotent_retry(campaign, monkeypatch):
    quotas = Quotas()
    monkeypatch.setattr(campaigns, "SlurmAdapter", lambda settings: quotas)
    requests = [{**campaign, "campaign_id": name, "result_bytes": 10} for name in ("first", "second")]
    with ThreadPoolExecutor(max_workers=2) as executor:
        accepted = list(executor.map(campaigns.create, requests))
    assert sorted(item["spec"]["backend"]["managed_storage"]["results"]["quota_pool"] for item in accepted) == ["home", "pi"]
    calls = list(quotas.calls)
    retried = campaigns.create(requests[0])
    assert retried["idempotent"]
    assert retried["spec"]["backend"] == accepted[0]["spec"]["backend"]
    assert quotas.calls == calls


def test_retry_expiry_stops_before_intent_and_same_path_renewal_resumes(campaign, config, monkeypatch):
    quotas = Quotas()
    monkeypatch.setattr(campaigns, "SlurmAdapter", lambda settings: quotas)
    campaigns.create(campaign)
    submissions = []
    stages = []
    expires_at = config["scratch"]["expires_at"]
    now = [expires_at]

    def submit(campaign, task, placement):
        submissions.append(campaign["spec"]["backend"]["managed_storage"]["scratch"]["expires_at"])
        return {"outcome": "accepted", "job_id": "1"}

    def stage(campaign):
        stages.append(campaign["id"])
        now[0] = config["scratch"]["expires_at"]
        return {}

    adapter = SimpleNamespace(stage=stage, submit=submit)
    monkeypatch.setattr(campaigns.planner, "select", lambda *args, **kwargs: {
        "warnings": [], "selected_partitions": ["cpu"], "qos": "normal", "qos_limits": {}, "account_limits": {},
    })
    clock = SimpleNamespace(wall=lambda: now[0], monotonic=lambda: 0)
    campaigns.tick(campaign["campaign_id"], adapter=adapter, clock=clock)
    assert stages == submissions == []
    assert campaigns.store.read(campaign["campaign_id"])["tasks"][0]["attempt"] == 0
    config["scratch"]["expires_at"] += 9000
    campaigns.configure({"managed_storage": config})
    campaigns.tick(campaign["campaign_id"], adapter=adapter, clock=clock)
    assert stages == [campaign["campaign_id"]]
    assert submissions == []
    assert campaigns.store.read(campaign["campaign_id"])["tasks"][0]["attempt"] == 0
    config["scratch"]["expires_at"] += 9000
    campaigns.configure({"managed_storage": config})
    campaigns.tick(campaign["campaign_id"], adapter=adapter, clock=clock)
    assert stages == [campaign["campaign_id"]]
    assert submissions == [config["scratch"]["expires_at"]]


def test_job_guard_requires_owned_existing_workspace(config, tmp_path):
    workspace = tmp_path / "workspace"
    config["scratch"]["path"] = str(workspace)
    backend = {"managed_storage": config}
    guard = managed_storage.job_guard(backend, 60)

    def can_start(script):
        return subprocess.run(["bash", "-c", script], capture_output=True).returncode == 0

    assert not can_start(guard)
    workspace.mkdir()
    assert can_start(guard)
    workspace.rmdir()
    workspace.symlink_to(tmp_path)
    assert not can_start(guard)
    workspace.unlink()
    workspace.mkdir()
    config["scratch"]["expires_at"] = int(time.time())
    assert not can_start(managed_storage.job_guard(backend, 60))


def test_runner_to_worker_to_verified_local_result(campaign, config, tmp_path, monkeypatch):
    """Use real stage, CPU job script, receipt checks and journal, without SSH, Slurm or Drive."""
    from pathlib import Path
    from controller import campaign_slurm, cluster_access, result_archive

    original = managed_storage._location
    for role in ("scratch", "home", "pi"):
        (tmp_path / role / "controller").mkdir(parents=True)

    def localize(value, role):
        location = original(value, role)
        return {**location, "path": str(tmp_path / role / "controller"), "quota_anchor": str(tmp_path / role)}

    monkeypatch.setattr(managed_storage, "_location", localize)
    monkeypatch.setattr(managed_storage, "_quota", lambda *_: (10000000, 0, 10000000))
    monkeypatch.setattr(campaigns.planner, "select", lambda *a, **kw: {
        "warnings": [], "selected_partitions": ["cpu"], "qos": "normal", "qos_limits": {}, "account_limits": {},
    })
    source = Path(campaign["bundle"]["path"])
    (source / "prepare.py").write_text(
        'from pathlib import Path\nimport os,sys\n'
        'data=Path(os.environ["HPC_ASSET_DATA"]).read_bytes()\n'
        '(Path(sys.argv[1]) / "result").write_bytes(data.upper())\n')
    data = tmp_path / "data.txt"
    data.write_bytes(b"sample")
    config["assets"] = {"DATA": {"kind": "dataset", "path": str(data), "size_bytes": 6,
                                 "sha256": hashlib.sha256(data.read_bytes()).hexdigest()}}
    campaigns.configure({"managed_storage": config})
    campaign.update(storage_bytes=100000, result_bytes=1024, assets=["DATA"])
    campaign["tasks"][0]["argv"] = ["python3", "prepare.py", "{output_dir}"]
    submissions = []

    class LocalCPU(campaign_slurm.SlurmAdapter):
        def __init__(self, settings):
            super().__init__(settings, cluster_access.LocalShell())

        def submit(self, accepted, task, placement):
            submissions.append(task["job_name"])
            subprocess.run(["bash"], input=campaign_slurm.script(self.settings, accepted, task, placement),
                           check=True, text=True, env={"PATH": "/usr/bin:/bin"})
            return {"outcome": "accepted", "job_id": "42"}

        def observe(self, accepted, tasks):
            return {t["job_name"]: {"state": "COMPLETED", "job_id": "42"} for t in tasks}

    monkeypatch.setattr(campaigns, "SlurmAdapter", LocalCPU)
    assert not campaigns.create(campaign)["idempotent"]
    campaigns.tick("study")
    assert campaigns.create(campaign)["idempotent"]
    campaigns.tick("study")
    result_archive.process(campaigns.slurm_adapter)
    campaigns.tick("study")
    final = campaigns.store.read("study")
    assert final["state"] == "completed", final.get("error") or final["result_archives"]
    assert len(submissions) == 1
    assert campaigns.artifact("study", "run", "result").read_bytes() == b"SAMPLE"
    assert final["result_archives"][0]["manifest"][0]["sha256"] == hashlib.sha256(b"SAMPLE").hexdigest()
