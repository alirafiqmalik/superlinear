"""Persistent assets: home first, copies inside Unity, and the move to Drive after the idle period.

The cluster is a set of temporary directories (see test_runner_contract). Drive is a fake.
"""
import hashlib
import time
from pathlib import Path

import pytest

import worker_pass
from controller import asset_store, campaign_store as store, campaigns, drive_layout, managed_assets
from controller.campaign_contract import CampaignError
from test_drive_layout import ROOT, FakeDrive
from test_runner_contract import IMAGE, cluster, durable_image, pin, run, submit  # noqa: F401

DAY = 86400


@pytest.fixture
def drive(cluster, monkeypatch):
    fake = FakeDrive()
    monkeypatch.setattr(drive_layout, "_run", fake.run)
    monkeypatch.setattr(drive_layout._Drive, "sha256", lambda client, *args, **kw: fake.sha256(client, *args, **kw))
    policy = cluster.policy
    cluster.policy = lambda: {**policy(), "drive": {"folder_id": ROOT, "rclone_remote": "fixture", "direct": False}}
    cluster.configure()
    return fake


def cached(cluster, role, digest=None):
    return cluster.root / "roots" / role / "controller/asset-cache" / (digest or pin(cluster))


def entry(name=IMAGE):
    return campaigns.settings()["managed_storage"]["assets"][name]


def uploads(cluster):
    return [command for command in cluster.shell.commands if "/controller upload '" in command]


def test_home_is_first_and_pi_is_the_overflow(cluster):
    size = cluster.catalog[IMAGE]["size_bytes"]
    cluster.quota["home"] = (10_000, 0, size - 1)
    asset_store.publish([IMAGE], activate=True)
    assert entry()["location"] == "pi" and cached(cluster, "pi").is_file() and not cached(cluster, "home").exists()
    cluster.quota["home"] = (10_000, 0, size)
    cluster.shell.commands.clear()
    result, = asset_store.publish([IMAGE], activate=True)
    assert result["location"] == entry()["location"] == "home"
    assert cached(cluster, "home").is_file() and not cached(cluster, "pi").exists()
    assert not uploads(cluster), "a move between persistent roots stays inside Unity"
    assert run_one(cluster, "prepare")["state"] == "completed"


def run_one(cluster, name):
    request = cluster.declaration(name)
    status, body = submit(request)
    assert status == 202, body
    return run(request["campaign_id"])


def test_an_entry_without_a_location_stays_usable_and_a_used_copy_is_not_removed(cluster):
    durable_image(cluster)
    assert "location" not in entry()
    request = cluster.declaration("prepare")
    assert submit(request)[0] == 202
    asset_store.publish([IMAGE], activate=True)
    assert entry()["location"] == "home"
    assert cached(cluster, "pi").is_file(), "an accepted campaign still reads its frozen path"
    assert run(request["campaign_id"])["state"] == "completed"
    asset_store.publish([IMAGE], activate=True)
    assert not cached(cluster, "pi").exists()


def test_register_pins_a_file_that_is_already_on_unity(cluster):
    source = cluster.root / "model.sqsh"
    source.write_bytes(b"model weights")
    digest = hashlib.sha256(b"model weights").hexdigest()
    cluster.shell.commands.clear()
    result, = asset_store.register("MODEL", "model", str(source), format="squashfs")
    assert result == {"name": "MODEL", "kind": "model", "sha256": digest, "size_bytes": 13, "location": "home"}
    assert cached(cluster, "home", digest).read_bytes() == b"model weights"
    assert entry("MODEL")["format"] == "squashfs" and not uploads(cluster)
    source.write_bytes(b"other weights")
    with pytest.raises(ValueError, match="different file"):
        asset_store.register("MODEL", "model", str(source), format="squashfs")
    with pytest.raises(CampaignError, match="canonical"):
        asset_store.register("OTHER", "model", "/home/../etc/passwd")
    with pytest.raises(CampaignError, match="format"):
        asset_store.register("IMAGE_TWO", "image", str(source), format="squashfs")


def test_a_squashfs_asset_is_mounted_and_never_extracted(cluster):
    source = cluster.root / "model.sqsh"
    source.write_bytes(b"model weights")
    pinned, = asset_store.register("MODEL", "model", str(source), format="squashfs")
    cluster.catalog["MODEL"] = entry("MODEL")
    request = cluster.declaration("prepare")
    request["assets"].append("MODEL")
    request["asset_sha256"]["MODEL"] = pinned["sha256"]
    status, body = submit(request)
    assert status == 202, body
    worker_pass.tick(request["campaign_id"])
    call = cluster.apptainer()[0]
    assert f"{cached(cluster, 'home', pinned['sha256'])}:/hpc-assets/MODEL:image-src=/" in call
    assert "HPC_ASSET_MODEL=/hpc-assets/MODEL" in call
    assert f"{cached(cluster, 'home', pinned['sha256'])}:{cached(cluster, 'home', pinned['sha256'])}:ro" not in call


def test_the_lifecycle_is_off_by_default(cluster, drive):
    durable_image(cluster)
    cluster.shell.commands.clear()
    asset_store.maintain(time.time() + 400 * DAY)
    assert cached(cluster, "pi").is_file() and not cluster.shell.commands and not drive.writes


def test_unused_asset_goes_to_drive_after_the_idle_period_and_comes_back(cluster, drive):
    original = Path(cluster.catalog[IMAGE]["path"]).read_bytes()
    asset_store.publish([IMAGE], activate=True)
    campaigns.configure({"asset_idle_seconds": 15 * DAY})
    assert run_one(cluster, "prepare")["state"] == "completed"
    now = time.time()
    asset_store.maintain(now + 15 * DAY - 60)
    assert cached(cluster, "home").is_file() and "retired_at" not in entry()
    asset_store.maintain(now + 15 * DAY + 60)
    assert not cached(cluster, "home").exists() and entry()["retired_at"]
    assert drive.content[entry()["backup"]["file_id"]] == original
    assert entry()["backup"]["project_id"] == "synthetic-study"
    cluster.shell.commands.clear()
    asset_store.maintain(now + 30 * DAY)
    assert not cluster.shell.commands, "a retired asset costs nothing"
    assert run_one(cluster, "search")["state"] == "completed"
    assert cached(cluster, "home").read_bytes() == original
    assert "retired_at" not in entry() and entry()["location"] == "home"


def test_an_active_campaign_or_a_failed_backup_keeps_the_asset(cluster, drive, monkeypatch):
    asset_store.publish([IMAGE], activate=True)
    campaigns.configure({"asset_idle_seconds": 15 * DAY})
    request = cluster.declaration("prepare")
    assert submit(request)[0] == 202
    later = time.time() + 40 * DAY
    asset_store.maintain(later)
    assert cached(cluster, "home").is_file() and "backup" not in entry()
    campaigns.cancel(request["campaign_id"])
    with monkeypatch.context() as patch:
        patch.setattr(asset_store, "_back_up", lambda *a, **kw: (_ for _ in ()).throw(RuntimeError("Drive is full")))
        asset_store.maintain(later)
    assert cached(cluster, "home").is_file() and "retired_at" not in entry()
    asset_store.maintain(later)
    assert not cached(cluster, "home").exists() and entry()["retired_at"]


def test_a_changed_file_is_never_removed(cluster, drive):
    asset_store.publish([IMAGE], activate=True)
    campaigns.configure({"asset_idle_seconds": DAY})
    image = cached(cluster, "home")
    image.chmod(0o600)
    image.write_bytes(b"x" * image.stat().st_size)
    image.chmod(0o400)
    asset_store.maintain(time.time() + 5 * DAY)
    assert image.is_file() and "retired_at" not in entry()


def test_used_scratch_asset_is_promoted_without_an_upload(cluster):
    assert run_one(cluster, "prepare")["state"] == "completed"
    assert cached(cluster, "scratch").is_file() and "path" in entry()
    assert asset_store.waiting(campaigns.settings(), {pin(cluster)}) == []
    campaigns.configure({"asset_idle_seconds": 15 * DAY})
    assert asset_store.waiting(campaigns.settings(), {pin(cluster)}) == [IMAGE]
    cluster.shell.commands.clear()
    asset_store.maintain()
    assert entry()["location"] == "home" and cached(cluster, "home").is_file()
    assert not uploads(cluster)
    assert asset_store.waiting(campaigns.settings(), {pin(cluster)}) == []


def test_automatic_reclaim_removes_delivered_unity_copies(cluster, monkeypatch):
    from controller import result_archive
    cluster.configure(managed_storage={**cluster.policy(), "drive": {"retention_seconds": 0}})
    request = cluster.declaration("prepare", result_storage="local")
    assert submit(request)[0] == 202
    assert run(request["campaign_id"])["state"] == "completed"
    output = cluster.root / "roots/scratch/controller/campaigns" / request["campaign_id"] / "outputs/prepare"
    kept = [p for p in (cluster.root / "roots/home").rglob("chunks.jsonl")]
    assert (output / "receipt.json").is_file() and kept
    result_archive.reclaim_verified(campaigns.slurm_adapter)
    assert (output / "receipt.json").is_file(), "the setting is off by default"
    campaigns.configure({"automatic_reclaim": True})
    live = campaigns.settings()
    for role in ("scratch", "home", "pi"):
        live["managed_storage"][role].update(path=str(cluster.root / "roots" / role / "controller"),
                                             quota_anchor=str(cluster.root / "roots" / role))
    monkeypatch.setattr(campaigns, "settings", lambda: live)
    result_archive.reclaim_verified(campaigns.slurm_adapter)
    record, = store.read(request["campaign_id"])["result_archives"]
    assert record["state"] == "reclaimed" and record["error"] is None
    assert not (output / "receipt.json").exists() and not kept[0].exists()
    assert campaigns.artifact(request["campaign_id"], "prepare", "receipt.json").is_file()


def test_evict_and_copy_check_the_pin(cluster):
    adapter = campaigns.slurm_adapter()
    source = cluster.root / "file"
    source.write_bytes(b"good")
    asset = {"name": "X", "sha256": hashlib.sha256(b"good").hexdigest(), "size_bytes": 4}
    root = str(cluster.root / "roots/home/controller")

    def no_upload():
        raise RuntimeError("no upload is expected")

    source.write_bytes(b"evil")
    with pytest.raises(RuntimeError, match="no upload"):
        managed_assets.publish(adapter, root, asset, copies=[str(source)], upload=no_upload)
    assert not managed_assets.present(adapter, root, asset)
    source.write_bytes(b"good")
    assert managed_assets.publish(adapter, root, asset, copies=["/missing", str(source)], upload=no_upload) == "copied"
    assert managed_assets.publish(adapter, root, asset, upload=no_upload) == "present"
    managed_assets.evict(adapter, root, asset)
    assert not managed_assets.present(adapter, root, asset)
    managed_assets.evict(adapter, root, asset)


def test_the_drive_backup_is_recorded_before_the_unity_copy_is_removed(cluster, drive, monkeypatch):
    asset_store.publish([IMAGE], activate=True)
    campaigns.configure({"asset_idle_seconds": DAY})

    def crash(*args):
        raise RuntimeError("lost the cluster during the removal")

    monkeypatch.setattr(managed_assets, "evict", crash)
    asset_store.maintain(time.time() + 5 * DAY)
    assert cached(cluster, "home").is_file() and "retired_at" not in entry()
    assert entry()["backup"]["file_id"] in drive.content
