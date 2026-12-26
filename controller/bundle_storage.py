"""Immutable bundle bytes, shared by all clusters. A publisher or a cleaner holds lock(). A reader holds it, or a staging claim."""
from __future__ import annotations

import fcntl
import hashlib
import os
import re
import stat
import tarfile
import tempfile
from contextlib import contextmanager
from pathlib import Path

from controller import campaign_contract as contract
from lib import paths

SHA256 = re.compile(r"[a-f0-9]{64}")
BLOCK_SIZE = 1024 * 1024


@contextmanager
def lock():
    """One publisher or cleaner at a time, for all clusters. An acceptance holds it from its last check of the
    journal to its commit. Take it after campaigns.lock(), and use no network inside."""
    directory = paths.controller_dir() / "locks"
    directory.mkdir(parents=True, exist_ok=True)
    with (directory / "bundles.lock").open("a+b") as handle:
        fcntl.flock(handle, fcntl.LOCK_EX)
        yield


def sync_directory(path):
    descriptor = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def _directory(path):
    path.mkdir(mode=0o700, exist_ok=True)
    if path.is_symlink() or not path.is_dir():
        raise contract.Conflict("bundle storage directory is invalid")
    sync_directory(path.parent)
    return path


def object_dir():
    return paths.controller_dir() / "bundle-objects"


def object_path(digest):
    if not isinstance(digest, str) or not SHA256.fullmatch(digest):
        raise contract.Conflict("invalid bundle file digest")
    return object_dir() / digest[:2] / digest


@contextmanager
def regular_file(path):
    descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    with os.fdopen(descriptor, "rb") as stream:
        if not stat.S_ISREG(os.fstat(stream.fileno()).st_mode):
            raise contract.Conflict("bundle input must be a regular file")
        yield stream


def verified_files(manifest):
    files = manifest.get("files")
    if not isinstance(files, list) or not files:
        raise contract.Conflict("bundle inventory has no files")
    names, size = set(), 0
    for entry in files:
        name = entry["path"]
        if name != contract.relative(name) or name in names:
            raise contract.Conflict("bundle inventory contains an invalid or repeated path")
        names.add(name)
        object_path(entry["sha256"])
        length, mode = entry["size"], entry["mode"]
        if type(length) is not int or length < 0 or type(mode) is not int or not 0 <= mode <= 0o777:
            raise contract.Conflict("bundle inventory contains an invalid size or mode")
        size += length
    if size > contract.MAX_BUNDLE_BYTES or size != manifest.get("size_bytes"):
        raise contract.Conflict("bundle inventory has an invalid total size")
    if contract.digest(files) != manifest.get("sha256"):
        raise contract.Conflict("bundle inventory digest does not match")
    return files


class _MeasuredStream:
    def __init__(self, stream):
        self.stream = stream
        self.hash = hashlib.sha256()
        self.size = 0

    def read(self, count):
        block = self.stream.read(count)
        self.hash.update(block)
        self.size += len(block)
        return block

    def verify(self, entry):
        if self.size != entry["size"] or self.hash.hexdigest() != entry["sha256"]:
            raise contract.Conflict(f"bundle bytes do not match the inventory for {entry['path']}")


def _publish(entry, source):
    destination = object_path(entry["sha256"])
    if destination.exists():
        with regular_file(destination) as saved:
            if (os.fstat(saved.fileno()).st_size != entry["size"] or
                    hashlib.file_digest(saved, "sha256").hexdigest() != entry["sha256"]):
                raise contract.Conflict(f"stored bundle bytes are damaged for {entry['path']}")
            os.fsync(saved.fileno())
        sync_directory(destination.parent)
        sync_directory(object_dir())
        return False
    parent = _directory(destination.parent)
    measured = _MeasuredStream(source)
    with tempfile.NamedTemporaryFile(dir=parent, prefix=".partial-", delete=False) as pending:
        partial = Path(pending.name)
        try:
            while block := measured.read(BLOCK_SIZE):
                if measured.size > entry["size"]:
                    raise contract.Conflict(f"bundle input grew while reading {entry['path']}")
                pending.write(block)
            measured.verify(entry)
            pending.flush()
            os.fchmod(pending.fileno(), 0o400)
            os.fsync(pending.fileno())
            os.replace(partial, destination)
            sync_directory(parent)
        finally:
            partial.unlink(missing_ok=True)
    return True


def publish(bundle, manifest):
    """Publish bytes selected from a local source directory."""
    root = Path(bundle["path"])
    _directory(object_dir())
    for entry in verified_files(manifest):
        path = root / entry["path"]
        if not path.resolve().is_relative_to(root):
            raise contract.Conflict("bundle input left its source directory")
        with regular_file(path) as source:
            info = os.fstat(source.fileno())
            if (info.st_size, info.st_mode & 0o777) != (entry["size"], entry["mode"]):
                raise contract.Conflict(f"source changed during snapshot for {entry['path']}")
            if not _publish(entry, source) and hashlib.file_digest(source, "sha256").hexdigest() != entry["sha256"]:
                raise contract.Conflict(f"source changed during snapshot for {entry['path']}")


def import_archive(path, manifest):
    """Stream and validate a legacy archive against its accepted inventory."""
    files = verified_files(manifest)
    _directory(object_dir())
    with regular_file(path) as raw:
        with tarfile.open(fileobj=raw, mode="r|gz") as archive:
            for entry in files:
                member = archive.next()
                if not member or not member.isfile() or (member.name, member.size, member.mode & 0o777) != (
                        entry["path"], entry["size"], entry["mode"]):
                    raise contract.Conflict(f"legacy archive inventory differs at {entry['path']}")
                with archive.extractfile(member) as source:
                    if not _publish(entry, source) and hashlib.file_digest(source, "sha256").hexdigest() != entry["sha256"]:
                        raise contract.Conflict(f"legacy archive bytes differ at {entry['path']}")
            if archive.next() is not None:
                raise contract.Conflict("legacy archive contains extra files")
        raw.seek(0)
        return hashlib.file_digest(raw, "sha256").hexdigest()


@contextmanager
def staging_archive(files):
    """Create a private archive for one transfer. The transfer never reads canonical objects."""
    directory = _directory(paths.controller_dir() / "bundle-staging")
    with tempfile.TemporaryDirectory(prefix="source-", dir=directory) as scratch:
        path = Path(scratch) / "bundle.tar.gz"
        with tarfile.open(path, "w:gz", compresslevel=3) as archive:
            path.chmod(0o600)
            for entry in files:
                info = tarfile.TarInfo(entry["path"])
                info.size, info.mode = entry["size"], entry["mode"]
                with regular_file(object_path(entry["sha256"])) as source:
                    if os.fstat(source.fileno()).st_size != entry["size"]:
                        raise contract.Conflict(f"stored bundle size differs at {entry['path']}")
                    measured = _MeasuredStream(source)
                    archive.addfile(info, measured)
                    measured.verify(entry)
        yield path


def verify_objects(files):
    for entry in files:
        with regular_file(object_path(entry["sha256"])) as stream:
            if (os.fstat(stream.fileno()).st_size != entry["size"] or
                    hashlib.file_digest(stream, "sha256").hexdigest() != entry["sha256"]):
                raise contract.Conflict(f"stored bundle bytes are damaged for {entry['path']}")
