import hashlib
import shlex
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace

import pytest

import worker_pass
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
        kind = shlex.split(command)[-1]
        assert timeout == (26 if kind == "scratch" else 12)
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


def test_verified_cache_fits_without_upload_reservation(campaign, config, monkeypatch, tmp_path):
    digest = "a" * 64
    source = tmp_path / "asset"
    source.write_bytes(b"m" * 200)
    config["assets"] = {"PIN": {"kind": "model", "path": str(source),
                               "sha256": digest, "size_bytes": 200}}
    campaigns.configure({"managed_storage": config})
    request = {**campaign, "assets": ["PIN"], "asset_sha256": {"PIN": digest}}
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
    worker_pass.tick(campaign["campaign_id"], adapter=adapter, clock=clock)
    assert stages == submissions == []
    assert campaigns.store.read(campaign["campaign_id"])["tasks"][0]["attempt"] == 0
    config["scratch"]["expires_at"] += 9000
    campaigns.configure({"managed_storage": config})
    worker_pass.tick(campaign["campaign_id"], adapter=adapter, clock=clock)
    assert stages == [campaign["campaign_id"]]
    assert submissions == []
    held = campaigns.store.read(campaign["campaign_id"])
    assert held["tasks"][0]["attempt"] == 0
    assert held["error"] == "scratch_lease: scratch lease does not cover the attempt and expiry margin"
    config["scratch"]["expires_at"] += 9000
    campaigns.configure({"managed_storage": config})
    worker_pass.tick(campaign["campaign_id"], adapter=adapter, clock=clock)
    assert stages == [campaign["campaign_id"]]
    assert submissions == [config["scratch"]["expires_at"]]
    assert campaigns.store.read(campaign["campaign_id"])["error"] is None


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
    campaign.update(result_storage="local", storage_bytes=100000, result_bytes=1024, assets=["DATA"],
                    asset_sha256={"DATA": config["assets"]["DATA"]["sha256"]})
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
    worker_pass.tick("study")
    assert campaigns.create(campaign)["idempotent"]
    worker_pass.tick("study")
    result_archive.process(campaigns.slurm_adapter)
    worker_pass.tick("study")
    final = campaigns.store.read("study")
    assert final["state"] == "completed", final.get("error") or final["result_archives"]
    assert len(submissions) == 1
    assert campaigns.artifact("study", "run", "result").read_bytes() == b"SAMPLE"
    assert final["result_archives"][0]["manifest"][0]["sha256"] == hashlib.sha256(b"SAMPLE").hexdigest()


def test_drive_rclone_remote_is_opt_in_and_requires_direct_false(config):
    assert "rclone_remote" not in managed_storage.parse(config)["drive"]
    config["drive"] = {"folder_id": "fixture_folder", "direct": False, "rclone_remote": "gdrive"}
    assert managed_storage.parse(config)["drive"]["rclone_remote"] == "gdrive"
    for drive in [{"rclone_remote": "gdrive"}, {"direct": True, "rclone_remote": "gdrive"},
                  {"direct": False, "rclone_remote": "gdrive:"}, {"direct": False, "rclone_remote": "my drive"}]:
        config["drive"] = {"folder_id": "fixture_folder", **drive}
        with pytest.raises(CampaignError, match="rclone_remote|direct"):
            managed_storage.parse(config)


@pytest.mark.parametrize("project", [None, 5, "", ".", "..", "a/b", ".secrets", "token.json", "client_secret.json",
                                     "service-account.json", "x" * 102])
def test_layout_destination_requires_safe_project_id(config, project):
    config["drive"] = {"folder_id": "fixture_folder", "direct": False, "rclone_remote": "gdrive"}
    policy = managed_storage.parse(config)
    spec = {"storage_bytes": 30, "result_bytes": 5, "tasks": []}
    if project is not None:
        spec["project_id"] = project
    for choice in ("auto", "gdrive"):
        with pytest.raises(CampaignError):
            managed_storage.destination(policy, {**spec, "result_storage": choice})
    assert managed_storage.destination(policy, {**spec, "project_id": "thesis.v2"}) == "gdrive"
    if project is None:
        assert managed_storage.destination(policy, {**spec, "result_storage": "local"}) == "local"
        legacy = managed_storage.parse({**config, "drive": {"folder_id": "fixture_folder"}})
        assert managed_storage.destination(legacy, spec) == "gdrive"


def test_layout_acceptance_checks_project_before_publication_and_retry_is_identical(campaign, config, monkeypatch):
    config["drive"] = {"folder_id": "fixture_folder", "direct": False, "rclone_remote": "gdrive"}
    campaigns.configure({"managed_storage": config})
    quotas = Quotas()
    monkeypatch.setattr(campaigns, "SlurmAdapter", lambda settings: quotas)
    with monkeypatch.context() as patch:
        patch.setattr(campaigns.bundle_storage, "publish", lambda *args: pytest.fail("published bundle"))
        for project in (None, "..", ".secrets"):
            with pytest.raises(CampaignError):
                campaigns.create({**campaign, **({"project_id": project} if project else {})})
        with pytest.raises(CampaignError, match="project_id"):
            campaigns.plan(campaign)
    request = {**campaign, "project_id": "thesis"}
    assert campaigns.plan(request)["campaign_id"] == "study"
    accepted = campaigns.create(request)
    assert accepted["spec"]["project_id"] == "thesis"
    assert accepted["spec"]["backend"]["managed_storage"]["drive"]["rclone_remote"] == "gdrive"
    calls = list(quotas.calls)
    config["drive"] = {"folder_id": "fixture_folder"}
    campaigns.configure({"managed_storage": config})
    retried = campaigns.create(request)
    assert retried["idempotent"] and quotas.calls == calls
    with pytest.raises(CampaignError, match="different declaration"):
        campaigns.create({**request, "project_id": "other"})


def test_numbered_scratch_uses_only_matching_personal_quota(config):
    from controller import storage_placement
    config["scratch"].update(location("/scratch4/workspace/operator", "scratch"))
    managed_storage.parse(config)
    functions = {}
    exec(storage_placement._SCRATCH_QUOTA, functions)
    read = functions["scratch_quota"]
    report = "Space Used Soft Quota %Full\nscratch3 1.0TB 0B 5.0TB 20%\nscratch4 1.0KB 0B 5.0TB 0%"
    total, used, avail = read("scratch4", report, 10**14)
    assert total == 4_900_000_000_000 and used >= 1024 and avail == total - used
    assert read("scratch4", report, 100)[2] == 100
    for value in ("", report + "\nscratch4 0B 0B 5.0TB 0%", report.replace("1.0KB", "?"),
                  report.replace("5.0TB", "0B"), report.replace("1.0KB", "5.0TB")):
        with pytest.raises(ValueError):
            read("scratch4", value, 10**14)
    config["scratch"].update(location("/scratch-user/workspace/operator", "scratch"))
    with pytest.raises(CampaignError):
        managed_storage.parse(config)


def test_squota_cannot_consume_ssh_upload(tmp_path):
    from controller import storage_placement
    helper = tmp_path / "squota"
    helper.write_text("#!/bin/sh\ncat >/dev/null\necho 'scratch4 0B 0B 5.0TB 0%'\n")
    helper.chmod(0o700)
    program = storage_placement._PROBE.replace("/modules/user-resources/bin/squota", str(helper))
    program = program.replace("total > 15_000_000_000_000", "total > 0")
    program = program.replace('anchor.split("/")[1]', '"scratch4"')
    command = shlex.join(["python3", "-I", "-c", program, str(tmp_path), str(tmp_path), "site", "scratch"])
    payload = bytes(range(256)) * 64
    result = subprocess.run(["bash", "-ec", command + " >/dev/null; cat"], input=payload,
                            capture_output=True, check=True, timeout=10)
    assert result.stdout == payload


@pytest.mark.parametrize("choice,expected", [(None, "gdrive"), ("auto", "gdrive"), ("local", "local"), ("gdrive", "gdrive")])
def test_result_destination_is_planned_and_frozen(campaign, config, monkeypatch, choice, expected):
    quotas = Quotas()
    monkeypatch.setattr(campaigns, "SlurmAdapter", lambda settings: quotas)
    campaign["project_id"] = "retrieval"
    if choice:
        campaign["result_storage"] = choice
    assert campaigns.plan(campaign)["result_storage"] == expected
    assert not quotas.calls
    accepted = campaigns.create(campaign)
    policy = accepted["spec"]["backend"]["managed_storage"]
    assert policy["result_storage"] == expected
    config.pop("drive")
    campaigns.configure({"managed_storage": config})
    assert campaigns.create(campaign)["spec"] == accepted["spec"]
    with pytest.raises(CampaignError, match="Drive"):
        campaigns.create({**campaign, "campaign_id": "second", "result_storage": "gdrive"})
    second = {**campaign, "campaign_id": "second", "result_storage": "auto"}
    assert campaigns.plan(second)["result_storage"] == "local"
    assert campaigns.create(second)["spec"]["backend"]["managed_storage"]["result_storage"] == "local"


@pytest.mark.parametrize("bad", ["remote", "", {}, None, True])
def test_invalid_result_preference(campaign, bad):
    with pytest.raises(CampaignError, match="result_storage"):
        campaigns.plan({**campaign, "result_storage": bad})


def test_misplaced_result_preference_never_falls_through_to_drive(campaign):
    campaign["tasks"][0]["result_storage"] = "local"
    for operation in (campaigns.plan, campaigns.create):
        with pytest.raises(CampaignError, match="result_storage"):
            operation(campaign)


def test_slow_personal_quota_still_verifies_before_admission(tmp_path):
    helper = tmp_path / "squota"
    helper.write_text("#!/bin/sh\nsleep 7\necho 'scratch4 1.0KB 0B 5.0TB 0%'\n")
    helper.chmod(0o700)

    def command(probe, timeout):
        args = shlex.split(probe)
        code = args.index("-c") + 1
        args[code] = (args[code].replace("/modules/user-resources/bin/squota", str(helper))
                      .replace("total > 15_000_000_000_000", "total > 0")
                      .replace('anchor.split("/")[1]', '"scratch4"'))
        return subprocess.run(args, capture_output=True, text=True, timeout=timeout)

    path = str(tmp_path)
    quota = managed_storage._quota(command, {"quota_anchor": path, "path": path}, "scratch")
    assert quota and quota[0] == 4_900_000_000_000 and quota[1] >= 1024
