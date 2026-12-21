"""Verified attempt archives below a provisioned unity_experiments Drive folder."""

from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import selectors
import subprocess
import tempfile
import time
from collections.abc import Callable

from controller import campaign_contract as contract, result_snapshot, storage_scan
from controller.drive_transfer import restore_target
from controller.drive_transfer_remote import DRIVE_ID, SHA256, DriveTransferError, check_name


FOLDER = "application/vnd.google-apps.folder"
MANIFEST = ("manifest.json",)
LAYOUT_MARKER = "controller-layout-v1.json"
LAYOUT_BODY = b'{"version":1}\n'
CONTROL = ("--ask-password=false", "--log-file=", "--dump=", "--retries=1", "--low-level-retries=1")


def _environment():
    return {k: v for k, v in os.environ.items() if not k.upper().startswith("RCLONE_")}


def _fail(code, message):
    raise DriveTransferError(code, message, code == "transient") from None


def _timeout(size):
    return min(7 * 86400, 300 + size // (256 * 1024))


def _run(args, *, timeout=120, pass_fds=()):
    try:
        return subprocess.run(["rclone", *args, *CONTROL], stdin=subprocess.DEVNULL,
                              stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, check=True,
                              timeout=timeout, pass_fds=pass_fds, env=_environment()).stdout
    except FileNotFoundError:
        _fail("unavailable", "rclone is unavailable")
    except (OSError, subprocess.SubprocessError):
        _fail("transient", "the rclone operation failed")


def _json(args):
    try:
        value = json.loads(_run(args))
    except (ValueError, UnicodeError):
        _fail("verification", "rclone returned an invalid listing")
    if not isinstance(value, list) or any(not isinstance(item, dict) for item in value):
        _fail("verification", "rclone returned an invalid listing")
    return value


def _identifier(value):
    return isinstance(value, str) and DRIVE_ID.fullmatch(value) is not None


class _Drive:
    def __init__(self, remote):
        found = _json(["listremotes", "--name", remote, "--exact", "--type", "drive", "--json"])
        if len(found) != 1 or found[0].get("name") != remote or found[0].get("type") != "drive":
            _fail("unavailable", "a named Google Drive rclone remote is required")
        self.remote = remote
        self.owner = None

    def check_root(self, identity):
        matches = self.listing("root")
        if len(matches) != 1 or matches[0]["Name"] != "unity_experiments" or _entry(matches[0], True) != identity:
            _fail("conflict", "expected the pinned unity_experiments folder in My Drive")
        self.controller_layout = _controller_layout(self, identity)

    def target(self, folder, name=""):
        # Connection-string options take precedence over the named remote's own options.
        return (f"{self.remote},root_folder_id={folder},shared_with_me=false,starred_only=false,"
                "team_drive=,impersonate=,resource_key=,size_as_quota=false,"
                f"trashed_only=false,auth_owner_only={str(folder == 'root').lower()},skip_shortcuts=false,"
                f"skip_dangling_shortcuts=false,skip_gdocs=false,show_all_gdocs=true,import_formats=:{name}")

    def listing(self, folder):
        options = ["--include", "/unity_experiments/"] if folder == "root" else []
        files = _json(["lsjson", self.target(folder), "--original", "--hash", "--hash-type", "SHA256",
                       "--metadata", "--drive-metadata-owner", "read", "--drive-metadata-permissions", "read",
                       "--no-modtime", *options])
        for item in files:
            name = item.get("Name")
            if not isinstance(name, str) or not name or item.get("Path") != name:
                _fail("verification", "rclone returned an invalid listing")
            metadata = item.get("Metadata") or {}
            owner = metadata.get("owner")
            try:
                permissions = json.loads(metadata.get("permissions", "null"))
            except (TypeError, ValueError):
                permissions = None
            if (not isinstance(owner, str) or not owner or self.owner not in (None, owner)
                    or not isinstance(permissions, list) or len(permissions) != 1
                    or not isinstance(permissions[0], dict) or permissions[0].get("role") != "owner"
                    or permissions[0].get("emailAddress") != owner):
                _fail("conflict", "the archive must be private to its owner")
            self.owner = owner
        return files

    def upload(self, folder, name, source, size):
        # The descriptor is held open on an already-validated regular file. Only this
        # synthetic link is followed, even if the original path is replaced during upload.
        fd = source.fileno()
        _run(["copyto", f":local,copy_links=true:/proc/self/fd/{fd}", self.target(folder, name),
              "--immutable", "--ignore-existing", "--no-check-dest=false", "--no-update-modtime"],
             timeout=_timeout(size), pass_fds=(fd,))

    def sha256(self, folder, name, size, output=None):
        deadline = time.monotonic() + _timeout(size)
        digest = hashlib.sha256()
        seen = 0
        try:
            with subprocess.Popen(["rclone", "cat", self.target(folder, name), *CONTROL],
                                  stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                                  stderr=subprocess.DEVNULL, env=_environment()) as process:
                try:
                    with selectors.DefaultSelector() as selector:
                        selector.register(process.stdout, selectors.EVENT_READ)
                        while True:
                            remaining = deadline - time.monotonic()
                            if remaining <= 0 or not selector.select(remaining):
                                _fail("transient", "the rclone read timed out")
                            data = os.read(process.stdout.fileno(), 1024 * 1024)
                            if not data:
                                break
                            seen += len(data)
                            if seen > size:
                                _fail("verification", "Drive file size differs from receipt")
                            digest.update(data)
                            if output is not None:
                                output.write(data)
                    if process.wait(timeout=max(0, deadline - time.monotonic())):
                        _fail("transient", "the rclone read failed")
                finally:
                    if process.poll() is None:
                        process.kill()
        except (OSError, subprocess.SubprocessError):
            _fail("transient", "the rclone read failed")
        if seen != size:
            _fail("verification", "Drive file size differs from receipt")
        return digest.hexdigest()


def _entry(item, directory):
    identity = item.get("ID")
    mime = item.get("MimeType")
    if (not _identifier(identity) or item.get("OrigID", identity) not in ("", identity)
            or item.get("IsDir") is not directory or not isinstance(mime, str) or not mime
            or (mime not in (FOLDER, "inode/directory") if directory
                else mime.startswith(("application/vnd.google-apps.", "inode/")))):
        _fail("conflict", "unexpected Drive object in the archive path")
    return identity


def _child(drive, folder, name, directory, *, required=False):
    return _named(drive.listing(folder), name, directory, required=required)


def _named(entries, name, directory, *, required=False):
    matches = [item for item in entries if item["Name"] == name]
    if len(matches) > 1:
        _fail("conflict", "duplicate Drive objects in the archive path")
    if matches:
        _entry(matches[0], directory)
        return matches[0]
    if required:
        _fail("verification", "a required Drive object is missing")
    return None


def _controller_layout(drive, root_id):
    entries = drive.listing(root_id)
    catalog = _named(entries, "_catalog", True)
    marker = catalog and _child(drive, catalog["ID"], LAYOUT_MARKER, False)
    if marker is None:
        return False
    _check_file(drive, catalog["ID"], marker, hashlib.sha256(LAYOUT_BODY).hexdigest(), len(LAYOUT_BODY))
    for name in ("projects", "campaigns", "results"):
        _named(entries, name, True, required=True)
    return True


def _folder(drive, parent, name, create):
    item = _child(drive, parent, name, True, required=not create)
    if item is None:
        _run(["mkdir", drive.target(parent, name)])
        item = _child(drive, parent, name, True, required=True)
    return item["ID"]


def _check_file(drive, folder, item, digest, size, *, metadata_only=False):
    if type(item.get("Size")) is not int or item["Size"] != size:
        _fail("verification", "Drive file size differs from receipt")
    hashes = item.get("Hashes", {})
    if not isinstance(hashes, dict):
        _fail("verification", "rclone returned an invalid hash")
    values = [value for key, value in hashes.items() if key.lower().replace("-", "") == "sha256" and value != ""]
    if not values and metadata_only:
        return
    actual = values[0] if values else drive.sha256(folder, item["Name"], size)
    if any(value != actual for value in values) or actual != digest:
        _fail("verification", "Drive file SHA-256 differs from receipt")


def _inputs(remote, root_id, project_id, campaign_id, task_id, attempt, manifest):
    if (any(not isinstance(value, str) or not contract.ID.fullmatch(value)
            for value in (remote, project_id, campaign_id, task_id))
            or not _identifier(root_id) or type(attempt) is not int or not 1 <= attempt <= 2**31 - 1
            or not isinstance(manifest, list) or not manifest):
        _fail("input", "invalid Drive archive identity or receipt list")
    paths = {}
    directories = set()
    for item in manifest:
        name = item.get("path") if isinstance(item, dict) else None
        digest = item.get("sha256") if isinstance(item, dict) else None
        size = item.get("size_bytes") if isinstance(item, dict) else None
        if (not isinstance(name, str) or not isinstance(digest, str) or not SHA256.fullmatch(digest)
                or type(size) is not int or not 0 <= size <= 2**63 - 1):
            _fail("input", "invalid Drive file receipt")
        try:
            name.encode("utf-8")
            if contract.relative(name) != name:
                _fail("input", "invalid Drive file path")
            path = ("files", *(check_name(part) for part in name.split("/")))
        except (contract.CampaignError, UnicodeError):
            _fail("input", "invalid Drive file path")
        if path in paths:
            _fail("input", "duplicate Drive file receipt")
        paths[path] = item
        directories.update(path[:index] for index in range(1, len(path)))
    if paths.keys() & directories:
        _fail("input", "a Drive path names both a file and a directory")
    return paths, directories


def _local_receipts(local, manifest):
    receipts = {}
    try:
        if not isinstance(local, Path) or not local.is_absolute() or storage_scan.denied_path(str(local)):
            _fail("input", "invalid local archive path")
        with result_snapshot.directory(str(local)) as root:
            for item in manifest:
                with result_snapshot.regular(root, item["path"]) as source:
                    signature = _file_signature(source)
                    result = result_snapshot.stream(source)
                    if (result != {key: item[key] for key in ("size_bytes", "sha256")}
                            or _file_signature(source) != signature):
                        _fail("verification", "local file differs from receipt")
                    receipts[item["path"]] = signature
    except (OSError, ValueError):
        _fail("verification", "a verified local file is required")
    return receipts


def _file_signature(source):
    info = os.fstat(source.fileno())
    return info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns


def _upload_local(drive, folder, local, name, item, signature):
    try:
        with result_snapshot.directory(str(local)) as root, result_snapshot.regular(root, item["path"]) as source:
            if _file_signature(source) != signature:
                _fail("verification", "local file changed during Drive delivery")
            drive.upload(folder, name, source, item["size_bytes"])
    except (OSError, ValueError):
        _fail("verification", "a verified local file is required")


def _inventory(drive, attempt_id, directories, paths):
    folders = {(): attempt_id}
    files = {}
    pending = [()]
    used = {attempt_id}
    while pending:
        parent = pending.pop()
        names = set()
        for item in drive.listing(folders[parent]):
            name = item["Name"]
            path = (*parent, name)
            if name in names or (path not in directories and path not in paths and path != MANIFEST):
                _fail("conflict", "unexpected or duplicate entries in Drive attempt archive")
            names.add(name)
            identity = _entry(item, path in directories)
            if identity in used:
                _fail("conflict", "a Drive object appears twice in the attempt archive")
            used.add(identity)
            if path in directories:
                folders[path] = identity
                pending.append(path)
            else:
                files[path] = item
    return folders, files


def _receipt(item, expected, *, required=False):
    if any(item.get(key, value) != value or (required and key not in item) for key, value in expected.items()):
        _fail("conflict", "the Drive object differs from its journal receipt")


def _record(item, expected, save):
    if any(item.get(key) != value for key, value in expected.items()):
        item.update(expected)
        save()


def _archive(remote, root_id, project_id, campaign_id, task_id, attempt, local, manifest, save, *, selected=None):
    paths, directories = _inputs(remote, root_id, project_id, campaign_id, task_id, attempt, manifest)
    if selected is None:
        signatures = _local_receipts(local, manifest)
    elif selected not in paths or any(item.get("verified") is not True for item in manifest):
        _fail("input", "a verified receipt for the requested file is required")
    drive = _Drive(remote)
    drive.check_root(root_id)
    attempt_path = (campaign_id, task_id, f"a{attempt}")
    original = (project_id, "campaigns", *attempt_path)
    layout = ("results", *attempt_path) if drive.controller_layout else original
    pinned = any("drive_id" in item or "drive_manifest_id" in item for item in manifest)
    # Relocating an attempt preserves its immutable manifest and journal path strings.
    old_prefix = "/".join(("unity_experiments", *original))
    relocated = pinned and any(item.get("drive_path") == "/".join((old_prefix, *path))
                               for path, item in paths.items())
    prefix = old_prefix if relocated else "/".join(("unity_experiments", *layout))
    writable = save is not None
    attempt_id = root_id
    ancestors = {root_id}
    for name in layout:
        attempt_id = _folder(drive, attempt_id, name, writable and not pinned)
        if attempt_id in ancestors:
            _fail("conflict", "a Drive folder appears twice in the archive path")
        ancestors.add(attempt_id)
    folders, files = _inventory(drive, attempt_id, directories, paths)
    archive = files.get(MANIFEST)
    if archive is None and (not writable or any("drive_manifest_id" in item for item in manifest)):
        _fail("verification", "the Drive manifest is missing")
    identity = {"drive_root_id": root_id, "drive_attempt_id": attempt_id, "route": "A"}
    for path, item in paths.items():
        expected = {**identity, "drive_path": "/".join((prefix, *path))}
        _receipt(item, expected, required=not writable)
        if path in files:
            entry = files[path]
            _receipt(item, {"drive_id": entry["ID"], "verified": True}, required=not writable)
            # Selective reads verify the exact manifest and inventory. A missing hash on a
            # sibling must never trigger a second payload download.
            _check_file(drive, folders[path[:-1]], entry, item["sha256"], item["size_bytes"],
                        metadata_only=selected is not None)
        elif archive is not None or "drive_id" in item or item.get("verified"):
            _fail("verification", "a required Drive file is missing")
    for path in sorted(directories - folders.keys(), key=lambda part: (len(part), part)):
        if not writable or archive is not None:
            _fail("verification", "a required Drive folder is missing")
        folders[path] = _folder(drive, folders[path[:-1]], path[-1], True)
    receipts = {}
    for path, item in sorted(paths.items()):
        folder = folders[path[:-1]]
        entry = files.get(path)
        if entry is None:
            _upload_local(drive, folder, local, path[-1], item, signatures[item["path"]])
            entry = _child(drive, folder, path[-1], False, required=True)
            _check_file(drive, folder, entry, item["sha256"], item["size_bytes"])
        receipt = {**identity, "drive_id": entry["ID"], "drive_path": "/".join((prefix, *path))}
        receipts[path] = {"path": item["path"], "sha256": item["sha256"], "size_bytes": item["size_bytes"], **receipt}
        if writable and archive is None:
            _record(item, {**receipt, "verified": True}, save)
    body = {"schema_version": 1, "project_id": project_id, "campaign_id": campaign_id, "task_id": task_id,
            "attempt": attempt, "drive_path": prefix, **identity, "files": list(receipts.values())}
    data = (json.dumps(body, sort_keys=True, ensure_ascii=True, indent=2) + "\n").encode()
    if archive is None:
        with tempfile.TemporaryFile() as source:
            source.write(data)
            source.flush()
            drive.upload(attempt_id, MANIFEST[0], source, len(data))
        final_folders, final_files = _inventory(drive, attempt_id, directories, paths)
        archive = final_files.get(MANIFEST)
        if (archive is None or folders != final_folders
                or any(path not in final_files or final_files[path]["ID"] != receipt["drive_id"]
                       for path, receipt in receipts.items())):
            _fail("verification", "the Drive archive changed during delivery")
        for path, receipt in receipts.items():
            _check_file(drive, final_folders[path[:-1]], final_files[path],
                        receipt["sha256"], receipt["size_bytes"])
    manifest_sha256 = hashlib.sha256(data).hexdigest()
    _check_file(drive, attempt_id, archive, manifest_sha256, len(data))
    for path, item in paths.items():
        receipt = receipts[path]
        proof = {**identity, "drive_path": receipt["drive_path"], "drive_id": receipt["drive_id"], "verified": True,
                 "drive_manifest_id": archive["ID"], "drive_manifest_sha256": manifest_sha256,
                 "drive_manifest_path": f"{prefix}/{MANIFEST[0]}"}
        _receipt(item, proof, required=not writable)
        if writable:
            _record(item, proof, save)
    if selected is not None:
        return drive, folders[selected[:-1]], paths[selected]


def deliver(remote: str, root_id: str, project_id: str, campaign_id: str, task_id: str, attempt: int,
            local: Path, manifest: list[dict], save: Callable[[], None]) -> None:
    """Resume immutable publication. The caller serializes delivery and persists receipt updates."""
    _archive(remote, root_id, project_id, campaign_id, task_id, attempt, local, manifest, save)


def verify(remote: str, root_id: str, project_id: str, campaign_id: str, task_id: str, attempt: int,
           local: Path, manifest: list[dict]) -> None:
    """Recheck local files, the exact Drive inventory, and the published manifest without writing."""
    _archive(remote, root_id, project_id, campaign_id, task_id, attempt, local, manifest, None)


def restore(remote: str, root_id: str, project_id: str, campaign_id: str, task_id: str, attempt: int,
            manifest: list[dict], path: str, target: Path) -> None:
    """Verify the published attempt and stream just the requested file to a fresh path."""
    if not isinstance(path, str):
        _fail("input", "a relative file path is required")
    selected = ("files", *path.split("/"))
    drive, folder, item = _archive(remote, root_id, project_id, campaign_id, task_id, attempt,
                                   None, manifest, None, selected=selected)
    with restore_target(target) as output:
        digest = drive.sha256(folder, selected[-1], item["size_bytes"], output)
        if digest != item["sha256"]:
            _fail("verification", "restored file SHA-256 differs from receipt")
        # rclone cat resolves the name within the pinned parent. Reject replacement in flight.
        entry = _child(drive, folder, selected[-1], False, required=True)
        _receipt(item, {"drive_id": entry["ID"]}, required=True)
        _check_file(drive, folder, entry, digest, item["size_bytes"], metadata_only=True)
