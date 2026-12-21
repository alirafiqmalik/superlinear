"""Operator tools for private Drive project archives. Never changes a source object."""

from __future__ import annotations

import argparse
import csv
import hashlib
import io
import json
import os
from pathlib import Path, PurePosixPath
import re
import subprocess
import tempfile

from controller import campaign_contract as contract, drive_layout as layout, storage_scan
from controller.drive_transfer_remote import DriveTransferError

ROLES = ("campaigns", "assets", "datasets", "studies", "legacy")
COLUMNS = ("project_id", "role", "source_id", "source_path", "sha256", "size_bytes",
           "drive_path", "drive_id", "object_sha256", "object_bytes", "offset")
LIMIT = 64 * 1024**2


def relative(name):
    path = PurePosixPath(name)
    if (not name or str(path) != name or path.is_absolute() or ".." in path.parts or not path.parts
            or storage_scan.denied_path(name) or re.search(r"[\x00-\x1f\\]", name)):
        raise ValueError("unsafe archive path")
    return path


def project_name(name):
    contract.safe_id(name, "project_id")
    relative(name)
    return name


def encoded(data):
    return (json.dumps(data, sort_keys=True, indent=2, ensure_ascii=True) + "\n").encode()


def inventory(rows):
    stream = io.StringIO(newline="")
    writer = csv.DictWriter(stream, COLUMNS)
    writer.writeheader()
    writer.writerows(sorted(rows, key=lambda row: (row["project_id"], row["source_path"], row["source_id"])))
    return stream.getvalue().encode()


def parse_inventory(data):
    if len(data) > LIMIT:
        raise ValueError("inventory too large")
    reader = csv.DictReader(io.StringIO(data.decode(), newline=""))
    if reader.fieldnames != list(COLUMNS):
        raise ValueError("unexpected inventory schema")
    rows = {}
    extents = {}
    objects = {}
    for row in reader:
        if set(row) != set(COLUMNS) or not all(row.values()):
            raise ValueError("incomplete archive entry")
        source = row["source_id"]
        if source in rows or not all(layout._identifier(row[k]) for k in ("source_id", "drive_id")):
            raise ValueError("invalid or repeated file identity")
        relative(row["source_path"])
        path = relative(row["drive_path"])
        if row["project_id"] != "_unmapped":
            project_name(row["project_id"])
        if path.parts[0] != "_unmapped":
            project_name(path.parts[0])
        if row["role"] not in ROLES or len(path.parts) < 3 or path.parts[1] not in ROLES:
            raise ValueError("invalid storage role")
        for key in ("offset", "size_bytes", "object_bytes"):
            if not re.fullmatch("[0-9]{1,19}", row[key]):
                raise ValueError("invalid extent")
            row[key] = int(row[key])
        if row["offset"] + row["size_bytes"] > row["object_bytes"]:
            raise ValueError("extent outside archive")
        if not all(layout.SHA256.fullmatch(row[k]) for k in ("sha256", "object_sha256")):
            raise ValueError("invalid hash")
        proof = (row["drive_path"], row["object_sha256"], row["object_bytes"])
        if objects.setdefault(row["drive_id"], proof) != proof:
            raise ValueError("conflicting archive object")
        extent = (row["drive_id"], row["offset"], row["size_bytes"])
        if extents.setdefault(extent, row["sha256"]) != row["sha256"]:
            raise ValueError("conflicting file receipts")
        if row["size_bytes"] == 0 and row["sha256"] != hashlib.sha256(b"").hexdigest():
            raise ValueError("invalid empty file")
        if row["size_bytes"] == row["object_bytes"] and row["sha256"] != row["object_sha256"]:
            raise ValueError("conflicting full-file receipt")
        rows[source] = row
    return rows


class Catalog:
    def __init__(self, remote, root):
        if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]{0,63}", remote) or not layout._identifier(root):
            raise ValueError("invalid Drive configuration")
        self.drive = layout._Drive(remote)
        self.drive.check_root(root)
        self.root = root
        self.project_root = "projects" if self.drive.controller_layout else ""
        self._folders = {(): root}

    def folder(self, path, *, create=False):
        parts = relative(path).parts if path else ()
        parent = self.root
        for i, name in enumerate(parts, 1):
            key = parts[:i]
            if key not in self._folders:
                self._folders[key] = layout._folder(self.drive, parent, name, create)
            parent = self._folders[key]
        return parent

    def locate(self, name, *, create_parent=False):
        path = relative(name)
        parent = self.folder("/".join(path.parts[:-1]), create=create_parent)
        return parent, layout._child(self.drive, parent, path.name, False)

    def publish(self, name, source, digest, size):
        """Write once. A lost reply can be adopted on the next pass."""
        folder, item = self.locate(name, create_parent=True)
        if item is None:
            source.seek(0)
            if os.fstat(source.fileno()).st_size != size or hashlib.file_digest(source, "sha256").hexdigest() != digest:
                raise ValueError("local archive differs from its receipt")
            source.seek(0)
            self.drive.upload(folder, relative(name).name, source, size)
            item = layout._child(self.drive, folder, relative(name).name, False, required=True)
        layout._check_file(self.drive, folder, item, digest, size)
        return item["ID"]

    def write(self, name, data):
        with tempfile.TemporaryFile() as f:
            f.write(data)
            f.flush()
            return self.publish(name, f, hashlib.sha256(data).hexdigest(), len(data))

    def initialize(self, project):
        """Declare the available roles. Publishing the first file creates its folder."""
        project_name(project)
        key = str(PurePosixPath(self.project_root, project, "project.json"))
        payload = encoded({"schema_version": 1, "project_id": project, "folders": list(ROLES)})
        return self.write(key, payload)

    def read(self, name):
        parent, entry = self.locate(name)
        if entry is None or not 0 <= entry["Size"] <= LIMIT:
            raise ValueError("missing or oversized catalogue object")
        data = layout._run(["cat", self.drive.target(parent, relative(name).name), "--count", str(LIMIT + 1)])
        layout._check_file(self.drive, parent, entry, hashlib.sha256(data).hexdigest(), len(data))
        return data

    def projects(self):
        seen = set()
        for item in self.drive.listing(self.folder(self.project_root)):
            if item["Name"].startswith("_"):
                continue
            if item["Name"] in seen:
                raise ValueError("ambiguous project")
            seen.add(item["Name"])
            yield project_name(item["Name"]), layout._entry(item, True)

    def _inventory_path(self, row):
        """Resolve a historical object by its physical owner, even for cross-project aliases."""
        path = relative(row["drive_path"])
        if not self.drive.controller_layout or path.parts[0] == "_unmapped":
            return str(path)
        if path.parts[1] == "campaigns":
            return str(PurePosixPath("results", *path.parts[2:]))
        return str(PurePosixPath(self.project_root, path))

    def check(self, row):
        path = self._inventory_path(row)
        folder, item = self.locate(path)
        if item is None or item["ID"] != row["drive_id"]:
            raise ValueError("missing or replaced archive object")
        layout._check_file(self.drive, folder, item, row["object_sha256"], row["object_bytes"])
        return self.drive.target(folder, relative(path).name)

    def verify(self, rows):
        checked = {}
        folders = {}
        for row in rows:
            proof = tuple(row[k] for k in ("drive_id", "object_sha256", "object_bytes"))
            path = self._inventory_path(row)
            if path not in checked:
                key = relative(path)
                parent = self.folder(str(key.parent))
                if parent not in folders:
                    listing = {}
                    for item in self.drive.listing(parent):
                        if item["Name"] in listing:
                            raise ValueError("ambiguous archive object")
                        listing[item["Name"]] = item
                    folders[parent] = listing
                item = folders[parent].get(key.name)
                if item is None or layout._entry(item, False) != row["drive_id"]:
                    raise ValueError("missing or replaced archive object")
                layout._check_file(self.drive, parent, item, row["object_sha256"], row["object_bytes"])
                checked[path] = proof
            elif checked[path] != proof:
                raise ValueError("conflicting archive receipts")
        return len(checked)

    def restore(self, row, output):
        """Read just the selected byte range. Publish with no replacement after verification."""
        target = self.check(row)
        output = Path(output)
        if output.exists() or output.is_symlink() or output.parent.resolve() != output.absolute().parent:
            raise ValueError("restore requires a fresh path in an existing real directory")
        with tempfile.NamedTemporaryFile(dir=output.parent) as tmp:
            size = row["size_bytes"]
            if size:
                command = ["rclone", "cat", target, "--offset", str(row["offset"]), "--count", str(size),
                           *layout.CONTROL]
                subprocess.run(command, env=layout._environment(), timeout=layout._timeout(size), check=True,
                               stdin=subprocess.DEVNULL, stdout=tmp, stderr=subprocess.DEVNULL)
            tmp.seek(0)
            if os.fstat(tmp.fileno()).st_size != size or hashlib.file_digest(tmp, "sha256").hexdigest() != row["sha256"]:
                raise ValueError("restored bytes do not match the archived file")
            os.fsync(tmp.fileno())
            os.link(tmp.name, output)
            directory = os.open(output.parent, os.O_DIRECTORY | os.O_RDONLY | os.O_NOFOLLOW)
            try:
                os.fsync(directory)
            finally:
                os.close(directory)


def main():
    from controller import campaigns, result_archive
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--inventory-sha256", help="require this independently saved inventory digest")
    sub = parser.add_subparsers(dest="action", required=True)
    sub.add_parser("projects")
    sub.add_parser("init").add_argument("project")
    sub.add_parser("verify")
    sub.add_parser("duplicates")
    sub.add_parser("files").add_argument("project")
    restore = sub.add_parser("restore")
    restore.add_argument("source_id")
    restore.add_argument("output", type=Path)
    args = parser.parse_args()
    policy = campaigns.settings().get("managed_storage", {}).get("drive", {})
    if not policy.get("rclone_remote") or not policy.get("folder_id"):
        parser.error("configure private Drive archives first")
    try:
        with result_archive._exclusive("drive.lock") as available:
            if not available:
                parser.error("a Drive transfer is active")
            catalog = Catalog(policy["rclone_remote"], policy["folder_id"])
            if args.action == "init":
                result = {"project_file": catalog.initialize(args.project)}
            elif args.action == "projects":
                result = list(catalog.projects())
            else:
                data = catalog.read("_catalog/inventory.csv")
                digest = hashlib.sha256(data).hexdigest()
                if args.inventory_sha256 is not None and args.inventory_sha256 != digest:
                    raise ValueError("inventory changed")
                rows = parse_inventory(data)
                if args.action == "restore":
                    catalog.restore(rows[args.source_id], args.output)
                    result = {"restored": args.source_id}
                elif args.action == "files":
                    if args.project != "_unmapped":
                        project_name(args.project)
                    result = [row for row in rows.values() if row["project_id"] == args.project]
                    if catalog.drive.controller_layout:
                        result = [dict(row, current_drive_path=catalog._inventory_path(row)) for row in result]
                elif args.action == "duplicates":
                    groups = {}
                    for file_id, row in rows.items():
                        if row["size_bytes"]:
                            groups.setdefault(row["sha256"], []).append(file_id)
                    result = {k: v for k, v in groups.items() if len(v) > 1}
                else:
                    result = {"records": len(rows), "verified_objects": catalog.verify(rows.values()),
                              "inventory_sha256": digest}
            print(json.dumps(result))
    except (ValueError, KeyError, OSError, csv.Error, subprocess.SubprocessError, DriveTransferError):
        parser.exit(1, "Archive operation failed. Check the root, permissions, receipts and destination.\n")


if __name__ == "__main__":
    main()
