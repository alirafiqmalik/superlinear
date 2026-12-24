import csv
import hashlib
import io
import json
import os
import sys

import pytest

from controller import drive_catalog as catalog
from controller import drive_layout as layout
from test_drive_layout import FakeDrive, ROOT


def inventory_csv(rows):
    stream = io.StringIO(newline="")
    writer = csv.DictWriter(stream, catalog.COLUMNS)
    writer.writeheader()
    writer.writerows(sorted(rows, key=lambda row: (row["project_id"], row["source_path"], row["source_id"])))
    return stream.getvalue().encode()


def digest(data):
    return hashlib.sha256(data).hexdigest()


@pytest.fixture
def archive(monkeypatch):
    remote = FakeDrive()
    run = remote.run

    def handle(args, **kwargs):
        if args[0] == "cat":
            parent, name = remote.target(args[1])
            item, = [entry for entry in remote.children[parent] if entry["Name"] == name]
            return remote.content[item["ID"]]
        return run(args, **kwargs)

    monkeypatch.setattr(layout, "_run", handle)
    return catalog.Catalog("fixture", ROOT), remote


def receipt(drive):
    path = "example/legacy/pack.tar"
    blob = b"prefix-data-extra"
    return dict(project_id="example", role="legacy", source_id="original-001",
                source_path="Shared with me/backup/sample", sha256=digest(b"data"),
                size_bytes=4, drive_path=path, drive_id=drive.write(path, blob),
                object_sha256=digest(blob), object_bytes=len(blob), offset=7)


def test_initialization_is_repeatable_and_rejects_conflicts(archive):
    drive, remote = archive
    initial = drive.initialize("example")
    writes = remote.writes.copy()
    assert drive.initialize("example") == initial
    identity = dict(drive.projects())["example"]
    assert [item["Name"] for item in remote.children[identity]] == ["project.json"]
    metadata = json.loads(drive.read("example/project.json"))
    assert metadata["project_id"] == "example"
    assert metadata["folders"] == list(catalog.ROLES)
    with pytest.raises(layout.DriveTransferError):
        drive.write("example/project.json", b"unexpected")
    assert remote.writes == writes
    remote.add(ROOT, "example")
    with pytest.raises(ValueError):
        list(drive.projects())


@pytest.mark.parametrize("role", catalog.ROLES)
def test_first_archive_creates_only_the_required_folders(archive, role):
    drive, remote = archive
    metadata = drive.initialize("example")
    path = f"example/{role}/sample.bin"
    identity = drive.write(path, b"sample")
    project = dict(drive.projects())["example"]
    assert {item["Name"] for item in remote.children[project]} == {"project.json", role}
    writes = remote.writes.copy()
    assert drive.initialize("example") == metadata
    assert drive.write(path, b"sample") == identity
    assert remote.writes == writes


@pytest.mark.parametrize("name", ["_catalog", "_unmapped", "..", "a/b", ".secrets", "a\\b"])
def test_reserved_names(archive, name):
    drive, remote = archive
    with pytest.raises(ValueError):
        drive.initialize(name)
    assert not remote.writes


def test_distinct_sources_may_have_the_same_path_and_bytes(archive):
    drive, remote = archive
    row = receipt(drive)
    alias = dict(row, source_id="original-002", project_id="other")
    data = inventory_csv([alias, row])
    assert inventory_csv([row, alias]) == data
    drive.write("_catalog/inventory.csv", data)
    loaded = catalog.parse_inventory(drive.read("_catalog/inventory.csv"))
    assert list(loaded.values()) == [row, alias]
    writes = remote.writes.copy()
    assert drive.verify(loaded.values()) == 1
    remote.content[row["drive_id"]] = b"prefix-edit-extra"
    with pytest.raises(layout.DriveTransferError):
        drive.verify(loaded.values())
    assert remote.writes == writes


@pytest.mark.parametrize("changes", [
    {"source_id": ""}, {"project_id": "_catalog"}, {"role": "unknown"},
    {"drive_path": "example/legacy/../x"}, {"drive_path": "example/assets/.env"},
    {"drive_path": "_catalog/legacy/object"}, {"source_path": "/absolute/file"},
    {"size_bytes": 999}, {"offset": -1}, {"sha256": "bad"},
    {"size_bytes": 0}, {"size_bytes": 17, "offset": 0},
])
def test_reject_bad_receipts(archive, changes):
    row = receipt(archive[0])
    with pytest.raises(ValueError):
        catalog.parse_inventory(inventory_csv([dict(row, **changes)]))


def test_repeated_source_or_conflicting_receipt(archive):
    row = receipt(archive[0])
    for changes in ({}, {"source_id": "original-002", "sha256": digest(b"evil")},
                    {"source_id": "original-002", "drive_path": "other/assets/blob"}):
        with pytest.raises(ValueError):
            catalog.parse_inventory(inventory_csv([row, dict(row, **changes)]))


@pytest.mark.parametrize("change", ["duplicate", "replacement", "shared", "shortcut"])
def test_ambiguous_or_unexpected_object(archive, change):
    drive, remote = archive
    row = receipt(drive)
    parent = drive.folder("example/legacy")
    entry, = remote.children[parent]
    if change == "duplicate":
        remote.add(parent, "pack.tar", remote.content[row["drive_id"]])
    elif change == "replacement":
        entry["ID"] = "replaced-file"
        remote.content[entry["ID"]] = remote.content[row["drive_id"]]
    elif change == "shared":
        entry["Metadata"] = {"owner": "owner", "permissions": '[{"role":"reader"}]'}
    else:
        entry["OrigID"] = "original-file"
    with pytest.raises((ValueError, layout.DriveTransferError)):
        drive.verify([row])


@pytest.mark.parametrize("moved", [False, True])
def test_restore_uses_verified_range_and_never_overwrites(archive, tmp_path, monkeypatch, moved):
    drive, remote = archive
    row = receipt(drive)
    if moved:
        remote.migrate()
        drive = catalog.Catalog("fixture", ROOT)
    parent = drive.folder("projects/example/legacy" if moved else "example/legacy")
    def cat(command, *, stdout, **kwargs):
        assert command[:2] == ["rclone", "cat"]
        assert remote.target(command[2]) == (parent, "pack.tar")
        assert command[3:7] == ["--offset", "7", "--count", "4"]
        stdout.write(remote.content[row["drive_id"]][7:11])

    monkeypatch.setattr(catalog.subprocess, "run", cat)
    path = tmp_path / "output"
    drive.restore(row, path)
    assert path.read_bytes() == b"data"
    assert os.stat(path).st_mode & 0o777 == 0o600
    with pytest.raises(ValueError):
        drive.restore(row, path)
    with pytest.raises(ValueError):
        drive.restore(dict(row, sha256=digest(b"edit")), tmp_path / "invalid")
    assert not (tmp_path / "invalid").exists()
    link = tmp_path / "link"
    link.symlink_to(tmp_path)
    with pytest.raises(ValueError):
        drive.restore(row, link / "output2")
    drive.restore(dict(row, size_bytes=0, sha256=digest(b"")), tmp_path / "empty")
    assert not (tmp_path / "empty").read_bytes()


def test_moved_projects_initialization_and_historical_aliases(archive):
    drive, remote = archive
    previous = drive.initialize("example")
    pack = receipt(drive)
    alias = dict(pack, project_id="other", source_id="other-source")
    def extra(path, name, project, role):
        blob = remote.content[pack["drive_id"]]
        return dict(pack, drive_id=drive.write(path, blob), drive_path=path, source_id=name,
                    project_id=project, role=role)
    campaign = extra("example/campaigns/test/task/a1/files/result", "campaign-file", "example", "campaigns")
    unmapped = extra("_unmapped/legacy/pack.tar", "unknown-file", "_unmapped", "legacy")
    snapshot = inventory_csv([pack, alias, campaign, unmapped])
    drive.write("_catalog/inventory.csv", snapshot)
    remote.migrate()
    current = catalog.Catalog("fixture", ROOT)
    writes = remote.writes.copy()
    assert current.initialize("example") == previous
    assert current.read("_catalog/inventory.csv") == snapshot
    assert current.verify(catalog.parse_inventory(snapshot).values()) == 3
    assert current.check(pack) == current.check(alias)
    assert remote.writes == writes
    current.initialize("new-project")
    assert dict(current.projects()) == {k: current.folder(f"projects/{k}") for k in ("example", "new-project")}
    assert not any(item["Name"] == "new-project" for item in remote.children[ROOT])


def test_cli_verifies_inventory_and_lists_references(archive, tmp_data_dir, monkeypatch, capsys):
    from controller import campaigns

    drive, remote = archive
    row = receipt(drive)
    alias = dict(row, project_id="other", source_id="original-002")
    inventory = inventory_csv([row, alias])
    drive.write("_catalog/inventory.csv", inventory)
    monkeypatch.setattr(campaigns, "settings", lambda: {"managed_storage": {
        "drive": {"folder_id": ROOT, "rclone_remote": "fixture"}}})
    writes = remote.writes.copy()

    def run(*args):
        monkeypatch.setattr(sys, "argv", ["drive_catalog", *args])
        catalog.main()
        return json.loads(capsys.readouterr().out)

    assert run("verify") == {"records": 2, "verified_objects": 1, "inventory_sha256": digest(inventory)}
    assert run("files", "other") == [alias]
    assert run("files", "_unmapped") == []
    assert run("duplicates") == {row["sha256"]: ["original-001", "original-002"]}
    assert run("--inventory-sha256", digest(inventory), "projects") == [["example", drive.folder("example")]]
    with pytest.raises(SystemExit) as failure:
        run("--inventory-sha256", digest(b"other"), "verify")
    assert failure.value.code == 1
    remote.migrate()
    assert run("files", "other") == [dict(alias, current_drive_path="projects/example/legacy/pack.tar")]
    assert run("verify") == {"records": 2, "verified_objects": 1, "inventory_sha256": digest(inventory)}
    assert remote.writes == writes
