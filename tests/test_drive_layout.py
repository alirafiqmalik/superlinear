import hashlib
import json
import os
import sys
from types import SimpleNamespace

import pytest

from controller import drive_layout as layout


ROOT = "fixture-root"
PREFIX = "unity_experiments/model/campaigns/campaign/task/a2"


class FakeDrive:
    def __init__(self):
        self.children = {ROOT: [], "root": [{"Name": "unity_experiments", "Path": "unity_experiments",
                                             "ID": ROOT, "IsDir": True, "MimeType": "inode/directory"}]}
        self.content = {}
        self.writes = []
        self.downloads = []
        self.no_hashes = False
        self.lost_reply = None

    def add(self, parent, name, data=None):
        identity = f"fixture-item-{len(self.children) + len(self.content)}"
        item = {"Name": name, "Path": name, "ID": identity, "IsDir": data is None,
                "MimeType": "inode/directory" if data is None else "application/octet-stream",
                "Size": -1 if data is None else len(data)}
        if data is None:
            self.children[identity] = []
        else:
            self.content[identity] = data
        self.children[parent].append(item)
        return item

    def target(self, target):
        connection, name = target.split(":", 1)
        remote, *options = connection.split(",")
        assert remote == "fixture"
        options = dict(option.split("=", 1) for option in options)
        assert options["skip_shortcuts"] == options["skip_dangling_shortcuts"] == "false"
        assert options["skip_gdocs"] == "false"
        return options["root_folder_id"], name

    def run(self, args, **kwargs):
        command, target, *_ = args
        if command == "listremotes":
            assert target == "--name"
            return b'[{"name":"fixture","type":"drive"}]'
        parent, name = self.target(args[2] if command == "copyto" else target)
        if command == "lsjson":
            assert not name and "--original" in args and "SHA256" in args
            items = [dict(item) for item in self.children[parent]]
            for item in items:
                item.setdefault("Metadata", {"owner": "owner", "permissions": json.dumps(
                    [{"role": "owner", "emailAddress": "owner"}])})
            for item in items:
                if not item["IsDir"] and not self.no_hashes:
                    item["Hashes"] = {"sha256": hashlib.sha256(self.content[item["ID"]]).hexdigest()}
            return json.dumps(items).encode()
        assert not [item for item in self.children[parent] if item["Name"] == name], "attempted to overwrite"
        self.writes.append((command, parent, name))
        if command == "mkdir":
            self.add(parent, name)
        else:
            assert command == "copyto"
            assert "--immutable" in args and "--ignore-existing" in args
            fd, = kwargs["pass_fds"]
            assert target == f":local,copy_links=true:/proc/self/fd/{fd}"
            self.add(parent, name, os.pread(fd, os.fstat(fd).st_size, 0))
            if name == self.lost_reply:
                raise layout.DriveTransferError("transient", "lost reply", True)
        return b""

    def sha256(self, drive, parent, name, size, output=None):
        item, = [item for item in self.children[parent] if item["Name"] == name]
        data = self.content[item["ID"]]
        assert len(data) == size
        self.downloads.append(name)
        if output is not None:
            output.write(data)
        return hashlib.sha256(data).hexdigest()

    def attempt(self):
        parent = ROOT
        for name in ("model", "campaigns", "campaign", "task", "a2"):
            item = next((item for item in self.children[parent] if item["Name"] == name), None)
            parent = (item or self.add(parent, name))["ID"]
        return parent

    def migrate(self):
        """Move existing folders by ID without changing the archived bytes."""
        original = self.children[ROOT]
        self.children[ROOT] = []
        projects = self.add(ROOT, "projects")["ID"]
        results = self.add(ROOT, "results")["ID"]
        self.add(ROOT, "campaigns")
        for item in original:
            if item["Name"].startswith("_"):
                self.children[ROOT].append(item)
                continue
            self.children[projects].append(item)
            for role in self.children[item["ID"]]:
                if role["Name"] == "campaigns":
                    self.children[results].extend(self.children[role["ID"]])
                    self.children[role["ID"]] = []
        catalog = next((i for i in self.children[ROOT] if i["Name"] == "_catalog"), None)
        return self.add((catalog or self.add(ROOT, "_catalog"))["ID"], "controller-layout-v1.json",
                        b'{"version":1}\n')


@pytest.fixture
def archive(tmp_path, monkeypatch):
    remote = FakeDrive()
    monkeypatch.setattr(layout, "_run", remote.run)
    monkeypatch.setattr(layout._Drive, "sha256", lambda drive, *args: remote.sha256(drive, *args))
    manifest = []
    for name, data in [("nested/table.txt", b"example data"), ("empty", b"")]:
        file = tmp_path / name
        file.parent.mkdir(parents=True, exist_ok=True)
        file.write_bytes(data)
        manifest.append({"path": name, "sha256": hashlib.sha256(data).hexdigest(), "size_bytes": len(data)})
    saved = []
    args = ("fixture", ROOT, "model", "campaign", "task", 2, tmp_path, manifest)
    return SimpleNamespace(remote=remote, manifest=manifest, saved=saved, local=tmp_path,
                           deliver=lambda: layout.deliver(*args, lambda: saved.append([dict(row) for row in manifest])),
                           verify=lambda: layout.verify(*args))


def test_deliver_ordered_manifest_and_read_only_verification(archive):
    archive.deliver()
    remote = archive.remote
    by_path = {row["path"]: row for row in archive.manifest}
    attempt = remote.attempt()
    receipt = by_path["nested/table.txt"]
    assert receipt["route"] == "A" and receipt["verified"] is True
    assert receipt["drive_path"] == PREFIX + "/files/nested/table.txt"
    assert receipt["drive_manifest_path"] == PREFIX + "/manifest.json"
    assert receipt["drive_attempt_id"] == attempt and receipt["drive_root_id"] == ROOT
    manifest = remote.content[receipt["drive_manifest_id"]]
    assert hashlib.sha256(manifest).hexdigest() == receipt["drive_manifest_sha256"]
    document = json.loads(manifest)
    assert document["attempt"] == 2 and document["project_id"] == "model"
    assert document["campaign_id"] == "campaign" and document["task_id"] == "task"
    assert document["drive_path"] == PREFIX
    assert [row["path"] for row in document["files"]] == ["empty", "nested/table.txt"]
    for row in document["files"]:
        assert all(by_path[row["path"]][key] == value for key, value in row.items())
    assert remote.downloads == []
    writes, saves = list(remote.writes), len(archive.saved)
    archive.manifest.reverse()
    archive.deliver()
    archive.verify()
    assert remote.writes == writes and len(archive.saved) == saves


def test_controller_results_archive_uses_campaign_path_and_records_project(archive):
    remote = archive.remote
    remote.migrate()
    archive.deliver()
    prefix = "unity_experiments/results/campaign/task/a2"
    item = archive.manifest[0]
    assert item["drive_path"] == prefix + "/files/nested/table.txt"
    manifest = json.loads(remote.content[item["drive_manifest_id"]])
    assert manifest["project_id"] == "model" and manifest["drive_path"] == prefix
    assert not any(parent == ROOT for _, parent, _ in remote.writes)
    writes = remote.writes.copy()
    archive.verify()
    archive.deliver()
    assert remote.writes == writes


def test_moved_attempt_reuses_exact_receipts_and_rejects_replacements(archive):
    archive.deliver()
    remote = archive.remote
    remote.migrate()
    writes = remote.writes.copy()
    receipts = [dict(item) for item in archive.manifest]
    archive.verify()
    archive.deliver()
    assert archive.manifest == receipts and remote.writes == writes
    item = receipts[0]
    for siblings in remote.children.values():
        for entry in siblings:
            if entry["ID"] == item["drive_id"]:
                entry["ID"] = "fixture-replaced"
                remote.content[entry["ID"]] = remote.content[item["drive_id"]]
    with pytest.raises(layout.DriveTransferError):
        archive.verify()
    assert remote.writes == writes


@pytest.mark.parametrize("change", ["invalid", "duplicate", "shortcut", "incomplete"])
def test_controller_layout_conflict_stops_before_publishing(archive, change):
    remote = archive.remote
    marker = remote.migrate()
    if change == "invalid":
        remote.content[marker["ID"]] = b'{"version":2}\n'
    elif change == "duplicate":
        remote.add(ROOT, "projects")
    elif change == "shortcut":
        marker["OrigID"] = "other-id"
    else:
        remote.children[ROOT].pop(1)
    with pytest.raises(layout.DriveTransferError):
        archive.deliver()
    assert not remote.writes


@pytest.mark.parametrize("lost_reply", ["table.txt", "manifest.json"])
def test_retry_reuses_completed_objects(archive, lost_reply):
    archive.remote.no_hashes = True
    archive.remote.lost_reply = lost_reply
    with pytest.raises(layout.DriveTransferError, match="lost reply"):
        archive.deliver()
    assert archive.saved and archive.saved[-1][1]["verified"] is True
    assert "drive_manifest_id" not in archive.saved[-1][1]
    archive.deliver()
    archive.verify()
    assert [name for action, _, name in archive.remote.writes if action == "copyto"] == ["empty", "table.txt", "manifest.json"]
    assert {"empty", "table.txt", "manifest.json"} <= set(archive.remote.downloads)


@pytest.mark.parametrize("collision", ["extra", "duplicate", "shortcut", "joined-id", "google-doc", "corrupt"])
def test_preflight_preserves_conflicting_objects(archive, collision):
    remote = archive.remote
    attempt = remote.attempt()
    expected = remote.add(attempt, "files")
    if collision == "extra":
        remote.add(expected["ID"], "extra", b"")
    elif collision == "duplicate":
        remote.add(attempt, "files")
    elif collision == "shortcut":
        expected["OrigID"] = "shortcut-other-id"
    elif collision == "joined-id":
        expected["ID"] = expected["OrigID"] = "fixture-target\tfixture-shortcut"
    elif collision == "google-doc":
        remote.add(expected["ID"], "empty", b"")["MimeType"] = "application/vnd.google-apps.document"
    else:
        remote.add(expected["ID"], "empty", b"wrong")
    with pytest.raises(layout.DriveTransferError):
        archive.deliver()
    assert not remote.writes and not archive.saved


@pytest.mark.parametrize("invalid", ["../escape", "nested//table.txt", "nested/./table.txt", "empty", "token.json"])
def test_rejects_invalid_receipt_paths_before_drive_io(archive, invalid):
    archive.manifest[0]["path"] = invalid
    with pytest.raises(layout.DriveTransferError) as caught:
        archive.deliver()
    assert caught.value.code == "input"
    assert not archive.remote.writes


def test_refuses_symlink_to_matching_local_bytes(archive):
    item = archive.local / "empty"
    item.unlink()
    target = archive.local / "other"
    target.write_bytes(b"")
    item.symlink_to(target)
    with pytest.raises(layout.DriveTransferError, match="local file"):
        archive.deliver()
    assert not archive.remote.writes


@pytest.mark.parametrize("change", ["local", "manifest", "file", "id", "missing"])
def test_reverification_fails_closed(archive, change):
    archive.deliver()
    remote = archive.remote
    receipt = archive.manifest[0]
    if change == "local":
        (archive.local / receipt["path"]).unlink()
    elif change in ("manifest", "file"):
        key = receipt["drive_manifest_id"] if change == "manifest" else receipt["drive_id"]
        remote.content[key] = b"!" * len(remote.content[key])
    else:
        for entries in remote.children.values():
            for item in list(entries):
                if item["ID"] == receipt["drive_id"]:
                    if change == "missing":
                        entries.remove(item)
                    else:
                        item["ID"] = "replaced-item"
                        remote.content[item["ID"]] = remote.content[receipt["drive_id"]]
    writes = list(remote.writes)
    with pytest.raises(layout.DriveTransferError):
        archive.verify()
    assert remote.writes == writes


def test_streaming_fallback_hashes_complete_bytes_and_bounds_size(tmp_path, monkeypatch):
    process = tmp_path / "rclone"
    process.write_text(f"#!{sys.executable}\nimport sys\nsys.stdout.buffer.write(b'a' * 2000000)\n")
    process.chmod(0o700)
    monkeypatch.setenv("PATH", str(tmp_path))
    drive = layout._Drive.__new__(layout._Drive)
    drive.remote = "fixture"
    assert drive.sha256(ROOT, "file", 2_000_000) == hashlib.sha256(b"a" * 2_000_000).hexdigest()
    with (tmp_path / "output").open("wb") as output:
        drive.sha256(ROOT, "file", 2_000_000, output)
    assert (tmp_path / "output").read_bytes() == b"a" * 2_000_000
    for size in (1_999_999, 2_000_001):
        with pytest.raises(layout.DriveTransferError, match="size differs"):
            drive.sha256(ROOT, "file", size)


@pytest.mark.parametrize("layout_mode", ["legacy", "moved", "current"])
@pytest.mark.parametrize("hashes", [False, True])
def test_restore_only_requested_result_from_drive(archive, layout_mode, hashes):
    remote = archive.remote
    if layout_mode == "current":
        remote.migrate()
    archive.deliver()
    if layout_mode == "moved":
        remote.migrate()
    remote.no_hashes = not hashes
    for item in archive.manifest:
        (archive.local / item["path"]).unlink()
    writes = list(remote.writes)
    target = archive.local / "export"
    layout.restore("fixture", ROOT, "model", "campaign", "task", 2, archive.manifest, "nested/table.txt", target)
    assert target.read_bytes() == b"example data"
    assert remote.downloads.count("table.txt") == 1 and "empty" not in remote.downloads
    assert remote.writes == writes


@pytest.mark.parametrize("change", ["project", "attempt", "path", "unverified", "wrong_id", "missing",
                                    "duplicate", "manifest", "missing_receipt", "bytes", "occupied"])
def test_selective_restore_fails_closed(archive, change):
    remote = archive.remote
    remote.migrate()
    archive.deliver()
    target = archive.local / "export"
    receipt = archive.manifest[0]
    if change == "unverified":
        receipt["verified"] = False
    elif change == "wrong_id":
        receipt["drive_id"] = archive.manifest[1]["drive_id"]
    elif change == "missing_receipt":
        del receipt["drive_manifest_id"]
    elif change == "missing":
        for entries in remote.children.values():
            entries[:] = [e for e in entries if e["ID"] != receipt["drive_id"]]
    elif change == "duplicate":
        parent = next(key for key, rows in remote.children.items() if any(e["ID"] == receipt["drive_id"] for e in rows))
        remote.add(parent, "table.txt", b"example data")
    elif change == "manifest":
        remote.content[receipt["drive_manifest_id"]] = b"invalid"
    elif change == "bytes":
        remote.no_hashes = True
        remote.content[receipt["drive_id"]] = b"changed data"
    elif change == "occupied":
        target.write_bytes(b"existing")
    with pytest.raises(layout.DriveTransferError):
        layout.restore("fixture", ROOT, "other" if change == "project" else "model", "campaign", "task",
                       1 if change == "attempt" else 2, archive.manifest,
                       "../nested/table.txt" if change == "path" else "nested/table.txt", target)
    if change == "occupied":
        assert target.read_bytes() == b"existing"
    else:
        assert not target.exists()


def test_restore_rejects_same_content_replacement_during_download(archive, monkeypatch):
    archive.deliver()
    remote = archive.remote
    read = remote.sha256

    def replace(drive, parent, name, size, output):
        digest = read(drive, parent, name, size, output)
        item, = remote.children[parent]
        remote.content["replacement-id"] = remote.content[item["ID"]]
        item["ID"] = "replacement-id"
        return digest

    monkeypatch.setattr(remote, "sha256", replace)
    target = archive.local / "export"
    with pytest.raises(layout.DriveTransferError, match="journal receipt"):
        layout.restore("fixture", ROOT, "model", "campaign", "task", 2, archive.manifest, "nested/table.txt", target)
    assert not target.exists()


@pytest.mark.parametrize("change", ["renamed", "moved", "shared", "multiple"])
def test_root_must_be_private_and_pinned(archive, change):
    entries = archive.remote.children["root"]
    if change == "renamed":
        entries[0].update(Path="archive", Name="archive")
    elif change == "moved":
        entries.clear()
    elif change == "shared":
        entries[0]["Metadata"] = {"owner": "owner", "permissions": '[{"role":"writer"}]'}
    else:
        entries.append(dict(entries[0]))
    with pytest.raises(layout.DriveTransferError):
        archive.deliver()
    assert archive.remote.writes == []


def test_payload_changed_under_same_id_at_publication(archive, monkeypatch):
    upload = layout._Drive.upload

    def replace(drive, folder, name, source, size):
        upload(drive, folder, name, source, size)
        if name == "manifest.json":
            identity = archive.manifest[0]["drive_id"]
            archive.remote.content[identity] = b"changed data"

    monkeypatch.setattr(layout._Drive, "upload", replace)
    with pytest.raises(layout.DriveTransferError, match="SHA-256"):
        archive.deliver()
    assert not any("drive_manifest_id" in row for row in archive.manifest)
