import hashlib
import json
import os
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor

import pytest

from controller import managed_assets
from controller.campaign_contract import CampaignError
from controller.campaign_slurm import script
from lib import paths


class LocalAdapter:
    def command(self, command, timeout, input=None):
        return subprocess.run(["bash", "-c", command], stdin=input, timeout=timeout,
                              capture_output=True, text=True)


@pytest.fixture
def pin(tmp_path):
    source = tmp_path / "image.sif"
    source.write_bytes(b"test image")
    return {"IMAGE": {"kind": "image", "path": str(source), "size_bytes": 10,
                      "sha256": hashlib.sha256(b"test image").hexdigest()}}


def test_atomic_asset_reuse_and_corruption(tmp_path, pin):
    root = str(tmp_path / "scratch")
    os.mkdir(root)
    asset, = managed_assets.resolve(pin, {"assets": ["IMAGE"]})
    with ThreadPoolExecutor(2) as pool:
        jobs = [pool.submit(managed_assets.stage, LocalAdapter(), root, [asset], "") for _ in range(2)]
        for job in jobs:
            job.result()
    original = tmp_path / "image.sif"
    original.unlink()
    managed_assets.stage(LocalAdapter(), root, [asset], "")
    target = tmp_path / "scratch" / "asset-cache" / asset["sha256"]
    assert target.read_bytes() == b"test image"
    assert not target.stat().st_mode & 0o222
    target.chmod(0o600)
    target.write_bytes(b"bad image!")
    with pytest.raises(RuntimeError, match="cache verification failed"):
        managed_assets.stage(LocalAdapter(), root, [asset], "")
    assert target.read_bytes() == b"bad image!"
    assert not list(target.parent.glob(".upload-*"))


def test_rejects_changed_source_and_owned_environment(tmp_path, pin):
    source = tmp_path / "image.sif"
    source.write_bytes(b"bad image!")
    asset, = managed_assets.resolve(pin, {"assets": ["IMAGE"]})
    (tmp_path / "scratch").mkdir()
    with pytest.raises(RuntimeError, match="differs from its pin"):
        managed_assets.stage(LocalAdapter(), str(tmp_path / "scratch"), [asset], "")
    for variable in ("HOME", "UV_CACHE_DIR", "APPTAINER_BIND", "SINGULARITYENV_HOME"):
        with pytest.raises(CampaignError, match="controller-owned"):
            managed_assets.validate({"tasks": [{"env": {variable: "/tmp"}}]})


@pytest.mark.parametrize("component", ["asset-cache", "locks", "digest.lock"])
def test_asset_staging_does_not_follow_cache_symlinks(tmp_path, pin, component):
    root = tmp_path / "scratch"
    root.mkdir()
    outside = tmp_path / "outside"
    outside.mkdir()
    asset, = managed_assets.resolve(pin, {"assets": ["IMAGE"]})
    cache = root / "asset-cache"
    if component == "asset-cache":
        cache.symlink_to(outside)
    else:
        cache.mkdir(mode=0o700)
        locks = cache / "locks"
        if component == "locks":
            locks.symlink_to(outside)
        else:
            locks.mkdir(mode=0o700)
            (locks / (asset["sha256"] + ".lock")).symlink_to(outside / "lock")
    with pytest.raises(RuntimeError, match="cache verification failed"):
        managed_assets.stage(LocalAdapter(), str(root), [asset], "")
    assert not list(outside.iterdir())


def test_scratch_reuses_unchanged_files_in_one_guarded_command(tmp_path, tmp_data_dir, pin, monkeypatch):
    root = tmp_path / "scratch"
    root.mkdir()
    second = tmp_path / "model"
    second.write_bytes(b"model")
    pin["MODEL"] = {"kind": "model", "path": str(second), "size_bytes": 5,
                    "sha256": hashlib.sha256(b"model").hexdigest()}
    assets = managed_assets.resolve(pin, {"assets": ["IMAGE", "MODEL"]})
    assert managed_assets.stage(LocalAdapter(), str(root), assets, "", scratch_host="site") == 0
    second.unlink()
    (tmp_path / "image.sif").unlink()
    guard = tmp_path / "guard"
    program = managed_assets._CACHE_PROGRAM.replace("actual = hashlib.sha256()", "raise AssertionError('rehash')")
    monkeypatch.setattr(managed_assets, "_CACHE_PROGRAM", program)
    assert managed_assets.stage(LocalAdapter(), str(root), assets + assets, f'echo check >> "{guard}"',
                                scratch_host="site") == 2
    assert guard.read_text().splitlines() == ["check"]


def test_scratch_rechecks_missing_stamps_and_changed_metadata(tmp_path, tmp_data_dir, pin):
    root = tmp_path / "scratch"
    root.mkdir()
    asset, = managed_assets.resolve(pin, {"assets": ["IMAGE"]})
    def stage(host="site"):
        return managed_assets.stage(LocalAdapter(), str(root), [asset], "", scratch_host=host)

    assert stage() == 0
    assert stage() == 1
    assert stage("other-site") == 0
    target = root / "asset-cache" / asset["sha256"]
    target.with_suffix(".verified").unlink()
    assert stage() == 0
    assert stage() == 1
    os.utime(target, ns=(0, 0))
    assert stage() == 0
    assert stage() == 1
    target.chmod(0o600)
    with pytest.raises(RuntimeError, match="cache verification failed"):
        stage()


def test_staging_rehashes_credited_asset_even_with_matching_stamp(tmp_path, tmp_data_dir, pin):
    root = tmp_path / "scratch"
    root.mkdir()
    asset, = managed_assets.resolve(pin, {"assets": ["IMAGE"]})
    adapter = LocalAdapter()
    managed_assets.stage(adapter, str(root), [asset], "", scratch_host="site")
    target = root / "asset-cache" / asset["sha256"]
    target.chmod(0o600)
    target.write_bytes(b"bad image!")
    target.chmod(0o400)
    info = target.stat()
    signature = [info.st_size, info.st_dev, info.st_ino, info.st_mtime_ns, info.st_ctime_ns, info.st_mode]
    target.with_suffix(".verified").write_text(json.dumps(signature))
    assert managed_assets.verified_cache(adapter.command, str(root), [asset]) == {asset["sha256"]}
    with pytest.raises(RuntimeError, match="cache hit is missing or changed"):
        managed_assets.stage(adapter, str(root), [{**asset, "cache_hit": True}], "", scratch_host="site")
    assert target.read_bytes() == b"bad image!"


@pytest.mark.parametrize("container", [False, True])
def test_managed_job_script(tmp_path, pin, container):
    root = tmp_path / "scratch"
    base = root / "campaigns" / "test"
    (base / "source").mkdir(parents=True)
    (base / "receipts").mkdir()
    output = base / "outputs" / "task"
    env = dict(PATH=os.environ["PATH"])
    argv = ["python3", "-c", "import json,os; print(json.dumps(dict(os.environ)))"]
    task_spec = {"argv": argv, "env": {"CUSTOM": "a b"}, "resources": {
        "walltime_seconds": 60, "cpus": 1, "memory_mb": 20, "gpu_count": 0}}
    if container:
        task_spec["container"] = "IMAGE"
        fake = tmp_path / "apptainer"
        fake.write_text('#!/usr/bin/env python3\nimport json,os,sys\n'
                        'print(json.dumps(sys.argv[1:]),flush=True)\n'
                        'os.execvp("env", sys.argv[sys.argv.index("env"):])\n')
        fake.chmod(0o700)
        env["PATH"] = str(tmp_path) + ":" + env["PATH"]
    assets = managed_assets.resolve(pin, {"assets": ["IMAGE"], "tasks": [task_spec]})
    lease = {"path": str(root), "expires_at": int(time.time()) + 500, "margin_seconds": 100}
    campaign = {"id": "test", "spec": {"backend": {"managed_storage": {"scratch": lease}, "assets": assets}}}
    task = {"spec": task_spec, "task_id": "task", "job_name": "job", "attempt": 1}
    settings = {"remote_root": str(root), "account": "test"}
    placement = {"selected_partitions": ["cpu"], "qos": "test"}

    result = subprocess.run(["bash", "-c", script(settings, campaign, task, placement)], env=env,
                            capture_output=True, text=True, check=True)
    payload = [json.loads(line) for line in result.stdout.splitlines()]
    runtime = base / "runtime" / "task" / "1"
    assert payload[-1]["HOME"] == str(runtime / "home")
    assert payload[-1]["UV_CACHE_DIR"] == str(runtime / "cache" / "uv")
    assert payload[-1]["CUSTOM"] == "a b"
    assert payload[-1]["HPC_ASSET_IMAGE"] == managed_assets.path(str(root), assets[0])
    assert output.is_dir()
    if container:
        assert "--cleanenv" in payload[0]
        assert "home,cwd,hostfs,bind-paths" in payload[0]
        assert f"{output}:{output}:rw" in payload[0]
        image = payload[-1]["HPC_ASSET_IMAGE"]
        assert f"{image}:{image}:ro" in payload[0]

    lease["expires_at"] = int(time.time()) + 120
    task["attempt"] = 2
    result = subprocess.run(["bash", "-c", script(settings, campaign, task, placement)], env=env,
                            capture_output=True, text=True)
    assert result.returncode == 1
    assert "lease cannot cover attempt" in result.stderr
    assert not (runtime.parent / "2").exists()


def test_credited_eviction_checks_for_space_before_replacement(tmp_path, tmp_data_dir, pin):
    asset, = managed_assets.resolve(pin, {"assets": ["IMAGE"]})
    asset["cache_hit"] = True
    root = tmp_path / "scratch"
    root.mkdir()
    adapter = LocalAdapter()
    target = root / "asset-cache" / asset["sha256"]
    managed_assets.stage(adapter, str(root), [asset], "", scratch_host="site", reserve_missing=lambda _: None)
    target.unlink()
    def refuse(_):
        raise RuntimeError("capacity refused")
    with pytest.raises(RuntimeError, match="capacity refused"):
        managed_assets.stage(adapter, str(root), [asset], "", reserve_missing=refuse, scratch_host="site")
    assert not target.exists()
    checked = []
    managed_assets.stage(adapter, str(root), [asset], "", reserve_missing=checked.append, scratch_host="site")
    assert checked == [asset] and target.read_bytes() == b"test image"


def test_quota_timeout_does_not_report_a_corrupt_cached_asset(tmp_path, pin):
    from controller.storage_placement import SQUOTA_TIMEOUT
    asset, = managed_assets.resolve(pin, {"assets": ["IMAGE"]})
    guard = f"echo '{SQUOTA_TIMEOUT}' >&2; exit 1"
    with pytest.raises(RuntimeError, match="personal scratch quota timed out"):
        managed_assets.stage(LocalAdapter(), str(tmp_path), [{**asset, "cache_hit": True}], guard)


def test_the_upload_command_has_no_quota_check_before_its_lock(tmp_path, pin):
    asset, = managed_assets.resolve(pin, {"assets": ["IMAGE"]})
    (tmp_path / "unity").mkdir()
    commands = []

    class Recording(LocalAdapter):
        def command(self, command, **kwargs):
            commands.append("echo quota >/dev/null; " in command)
            return super().command(command, **kwargs)

    managed_assets.stage(Recording(), str(tmp_path / "unity"), [asset], "", quota="echo quota >/dev/null; ")
    assert commands == [True, False], "the probe checks the quota, then the upload takes its lock at once"


def test_retry_retires_only_owned_partials_for_the_locked_pin(tmp_path, pin):
    root = tmp_path / "unity"
    root.mkdir()
    cache = root / "asset-cache"
    cache.mkdir(mode=0o700)
    asset, = managed_assets.resolve(pin, {"assets": ["IMAGE"]})
    interrupted = [cache / (prefix + asset["sha256"]) for prefix in (".upload-", ".stamp-")]
    unrelated = cache / (".upload-" + "e" * 64)
    for path in [*interrupted, unrelated]:
        path.write_bytes(b"incomplete")
        path.chmod(0o600)
    managed_assets.stage(LocalAdapter(), str(root), [asset], "")
    assert not any(path.exists() for path in interrupted)
    assert unrelated.read_bytes() == b"incomplete"
    interrupted[0].symlink_to(unrelated)
    with pytest.raises(RuntimeError):
        managed_assets.stage(LocalAdapter(), str(root), [asset], "")
    assert interrupted[0].is_symlink() and unrelated.read_bytes() == b"incomplete"


def test_a_verification_record_that_cannot_be_written_does_not_fail_staging(tmp_path, tmp_data_dir, pin):
    root = tmp_path / "scratch"
    root.mkdir()
    records = paths.controller_dir() / "asset-verifications"
    records.parent.mkdir(parents=True, exist_ok=True)
    records.write_text("not a directory")
    asset, = managed_assets.resolve(pin, {"assets": ["IMAGE"]})

    for _ in range(2):
        assert managed_assets.stage(LocalAdapter(), str(root), [asset], "", scratch_host="site") == 0
    assert (root / "asset-cache" / asset["sha256"]).read_bytes() == b"test image"
