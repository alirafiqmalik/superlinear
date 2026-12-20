import shutil
import subprocess
from pathlib import Path

import pytest

from controller import checkpoint_recovery


class LocalAdapter:
    def __init__(self, root):
        self.settings = {"remote_root": str(root)}
        self.transfers = 0
        self.corrupt = False
        self.change_before_copy = None

    def command(self, command, timeout, input):
        if self.change_before_copy and '"action": "copy"' in input:
            self.change_before_copy.write_text("changed")
        return subprocess.run(["bash", "-c", command], input=input, timeout=timeout,
                              capture_output=True, text=True)

    def transfer(self, local, remote, *, pull, size_bytes):
        assert pull and size_bytes == Path(remote).stat().st_size
        self.transfers += 1
        shutil.copyfile(remote, local)
        if self.corrupt:
            local.write_text("corrupt")


@pytest.fixture
def recovery(tmp_path, monkeypatch):
    scratch = tmp_path / "scratch"
    output = scratch / "campaigns" / "campaign" / "outputs" / "task"
    output.mkdir(parents=True)
    monkeypatch.setattr(checkpoint_recovery.store, "root", lambda _: tmp_path / "controller" / "campaign")
    campaign = {"id": "campaign"}
    task = {"task_id": "task", "attempt": 2, "spec": {"checkpoints": ["nested/state.bin"]}}
    return LocalAdapter(scratch), output, tmp_path / "controller/campaign/checkpoints/task/2", campaign, task


def test_checkpoint_replaces_only_after_verification(recovery):
    adapter, output, local, campaign, task = recovery
    source = output / "nested/state.bin"
    source.parent.mkdir()
    source.write_text("first")
    checkpoint_recovery.preserve(adapter, campaign, task)
    latest = local / "nested/state.bin"
    assert latest.read_text() == "first"
    checkpoint_recovery.preserve(adapter, campaign, task)
    assert adapter.transfers == 1
    source.write_text("second")
    adapter.corrupt = True
    with pytest.raises(RuntimeError, match="transfer verification failed"):
        checkpoint_recovery.preserve(adapter, campaign, task)
    assert latest.read_text() == "first"
    assert source.read_text() == "second"
    assert not list(Path(adapter.settings["remote_root"]).glob("campaigns/*/.checkpoint-*"))
    adapter.corrupt = False
    checkpoint_recovery.preserve(adapter, campaign, task)
    assert latest.read_text() == "second"


@pytest.mark.parametrize("link", ["symlink", "hardlink", "parent"])
def test_checkpoint_skips_links_and_keeps_valid_files(recovery, tmp_path, link):
    adapter, output, local, campaign, task = recovery
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "state.bin").write_text("private")
    nested = output / "nested"
    if link == "parent":
        nested.symlink_to(outside, target_is_directory=True)
    else:
        nested.mkdir()
        destination = nested / "state.bin"
        if link == "hardlink":
            destination.hardlink_to(outside / "state.bin")
        else:
            destination.symlink_to(outside / "state.bin")
    task["spec"]["checkpoints"].append("good.bin")
    (output / "good.bin").write_text("good")
    receipts = checkpoint_recovery.preserve(adapter, campaign, task)
    assert [receipt["path"] for receipt in receipts] == ["good.bin"]
    assert not (local / "nested/state.bin").exists()
    assert (local / "good.bin").read_text() == "good"
    assert adapter.transfers == 1


def test_checkpoint_preserves_prior_copy_when_source_changes_after_inspection(recovery):
    adapter, output, local, campaign, task = recovery
    source = output / "nested/state.bin"
    source.parent.mkdir()
    source.write_text("first")
    checkpoint_recovery.preserve(adapter, campaign, task)
    source.write_text("second")
    adapter.change_before_copy = source
    with pytest.raises(RuntimeError, match="checkpoint changed before transfer"):
        checkpoint_recovery.preserve(adapter, campaign, task)
    assert adapter.transfers == 1
    assert (local / "nested/state.bin").read_text() == "first"
    assert source.read_text() == "changed"


def test_checkpoint_unchanged_skips_hashing_and_cleans_interrupted_copies(recovery, monkeypatch):
    adapter, output, local, campaign, task = recovery
    source = output / "nested/state.bin"
    source.parent.mkdir()
    source.write_text("first")
    checkpoint_recovery.preserve(adapter, campaign, task)

    stale_scratch = Path(adapter.settings["remote_root"]) / "campaigns/campaign/.checkpoint-task-2"
    stale_controller = local.parent / ".2-checkpoint-transfer"
    for directory in (stale_scratch, stale_controller):
        directory.mkdir()
        (directory / "checkpoint").write_text("partial")
    injected = checkpoint_recovery._REMOTE_PROGRAM.replace(
        "record = stream(source)", 'raise RuntimeError("remote checkpoint was hashed")',
    )
    monkeypatch.setattr(checkpoint_recovery, "_REMOTE_PROGRAM", injected)

    def fail_hash(*args, **kwargs):
        pytest.fail("local checkpoint was hashed")

    monkeypatch.setattr(checkpoint_recovery.result_snapshot, "stream", fail_hash)
    assert checkpoint_recovery.preserve(adapter, campaign, task)[0]["size_bytes"] == 5
    assert adapter.transfers == 1
    assert not stale_scratch.exists()
    assert not stale_controller.exists()
    assert (local / "nested/state.bin").read_text() == "first"


def test_checkpoint_insufficient_free_space_preserves_previous_copy(recovery, monkeypatch):
    from types import SimpleNamespace

    adapter, output, local, campaign, task = recovery
    source = output / "nested/state.bin"
    source.parent.mkdir()
    source.write_text("first")
    checkpoint_recovery.preserve(adapter, campaign, task)
    source.write_text("second")
    monkeypatch.setattr(checkpoint_recovery.os, "fstatvfs", lambda _: SimpleNamespace(f_bavail=0, f_frsize=4096))
    with pytest.raises(RuntimeError, match="insufficient controller space"):
        checkpoint_recovery.preserve(adapter, campaign, task)
    assert (local / "nested/state.bin").read_text() == "first"
    assert adapter.transfers == 1


def test_checkpoint_reverifies_when_local_metadata_changes(recovery):
    adapter, output, local, campaign, task = recovery
    source = output / "nested/state.bin"
    source.parent.mkdir()
    source.write_text("first")
    checkpoint_recovery.preserve(adapter, campaign, task)
    previous = local / "nested/state.bin"
    previous.write_text("alter")
    checkpoint_recovery.preserve(adapter, campaign, task)
    assert previous.read_text() == "first"
    assert adapter.transfers == 2
