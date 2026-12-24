"""Standalone login-node code sent on stdin. Operate on exact files, never walk a result tree."""

import contextlib
import fcntl
import hashlib
import json
import os
import stat
from pathlib import PurePosixPath


@contextlib.contextmanager
def directory(path, create=False, parent=None):
    flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
    parts = PurePosixPath(path).parts
    if ".." in parts or ".secrets" in parts or (parent is None) != (parts[:1] == ("/",)):
        raise ValueError("unsafe directory")
    fd = os.open("/", flags) if parent is None else os.dup(parent)
    try:
        for part in parts[1:] if parent is None else parts:
            if create:
                try:
                    os.mkdir(part, 0o700, dir_fd=fd)
                except FileExistsError:
                    pass
            child = os.open(part, flags, dir_fd=fd)
            os.close(fd)
            fd = child
        yield fd
    finally:
        os.close(fd)


@contextlib.contextmanager
def regular(root, name):
    path = PurePosixPath(name)
    if path.is_absolute() or ".." in path.parts or path.name in (".secrets", "client_secret.json", "token.json", "service-account.json"):
        raise ValueError("unsafe file")
    with directory(str(path.parent), parent=root) as parent:
        fd = os.open(path.name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=parent)
        with os.fdopen(fd, "rb") as source:
            info = os.fstat(fd)
            if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or info.st_uid != os.getuid():
                raise ValueError("unsafe file")
            yield source


def stream(source, target=None):
    digest = hashlib.sha256()
    size = 0
    before = os.fstat(source.fileno())
    for chunk in iter(lambda: source.read(1024 * 1024), b""):
        digest.update(chunk)
        size += len(chunk)
        if target:
            target.write(chunk)
    if before.st_size != size or before.st_mtime_ns != os.fstat(source.fileno()).st_mtime_ns:
        raise ValueError("file changed during snapshot")
    return {"sha256": digest.hexdigest(), "size_bytes": size}


def inspect(root, names):
    result = []
    for name in names:
        try:
            with regular(root, name) as source:
                result.append({"path": name, **stream(source)})
        except FileNotFoundError:
            continue
    return result


def unlink(root, name):
    path = PurePosixPath(name)
    with directory(str(path.parent), parent=root) as parent:
        os.unlink(path.name, dir_fd=parent)


def discard_partial(parent, pending, names):
    """Remove only known temporary files. Preserve any unexpected entries."""
    try:
        os.stat(pending, dir_fd=parent, follow_symlinks=False)
    except FileNotFoundError:
        return
    with directory(pending, parent=parent) as root:
        folders = set()
        for name in names:
            folders.update(PurePosixPath(name).parents)
            with contextlib.suppress(FileNotFoundError):
                unlink(root, name)
        for folder in sorted(folders, key=lambda p: len(p.parts), reverse=True):
            if folder.parts:
                with contextlib.suppress(FileNotFoundError), directory(str(folder.parent), parent=root) as fd:
                    os.rmdir(folder.name, dir_fd=fd)
    os.rmdir(pending, dir_fd=parent)
    os.fsync(parent)


@contextlib.contextmanager
def partial(parent, target, names):
    pending = ".partial-" + target
    discard_partial(parent, pending, names)
    os.mkdir(pending, 0o700, dir_fd=parent)
    try:
        with directory(pending, parent=parent) as output:
            yield output
        os.rename(pending, target, src_dir_fd=parent, dst_dir_fd=parent)
        os.fsync(parent)
    finally:
        discard_partial(parent, pending, names)


@contextlib.contextmanager
def publication_lock(parent, name):
    # NFS requires a writable descriptor for an exclusive flock.
    flags = os.O_WRONLY | os.O_CREAT | os.O_NOFOLLOW | os.O_NONBLOCK
    fd = os.open("." + name + ".lock", flags, 0o600, dir_fd=parent)
    try:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or info.st_uid != os.getuid():
            raise ValueError("unsafe result lock")
        fcntl.flock(fd, fcntl.LOCK_EX)
        yield
    finally:
        os.close(fd)


def snapshot(request):
    source = request["source"]
    target = PurePosixPath(request["target"])
    names = request["names"]
    with directory(request["anchor"]) as anchor:
        relative = target.relative_to(request["anchor"])
        with directory(str(relative.parent), create=True, parent=anchor) as parent, publication_lock(parent, target.name):
            try:
                os.stat(target.name, dir_fd=parent, follow_symlinks=False)
            except FileNotFoundError:
                pass
            else:
                with directory(target.name, parent=parent) as existing:
                    return inspect(existing, names)
            with partial(parent, target.name, names) as output:
                receipts = []
                remaining = request["budget"]
                with directory(source) as root:
                    for name in names:
                        with contextlib.ExitStack() as stack:
                            try:
                                reader = stack.enter_context(regular(root, name))
                            except FileNotFoundError:
                                continue
                            remaining -= os.fstat(reader.fileno()).st_size
                            if remaining < 0:
                                raise ValueError("retained estimate exceeded")
                            dest = PurePosixPath(name)
                            with directory(str(dest.parent), create=True, parent=output) as folder:
                                fd = os.open(dest.name, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600, dir_fd=folder)
                                with os.fdopen(fd, "wb") as writer:
                                    receipt = {"path": name, **stream(reader, writer)}
                                    writer.flush()
                                    os.fsync(fd)
                                os.fsync(folder)
                            receipts.append(receipt)
                if inspect(output, names) != receipts:
                    raise ValueError("result copy differs")
                os.fsync(output)
            return receipts


def run(request):
    os.umask(0o077)
    if request["action"] == "stage":
        return snapshot(request)
    if request["action"] == "remove" and "anchor" in request:
        with directory(request["anchor"]):
            try:
                os.lstat(request["source"])
            except FileNotFoundError:
                return []
    with directory(request["source"]) as root:
        receipts = inspect(root, request["names"])
        if request["action"] == "remove":
            expected = {f["path"]: f for f in request["expected"]}
            if any(expected.get(f["path"]) != f for f in receipts):
                raise ValueError("preserve changed files")
            for item in receipts:
                unlink(root, item["path"])
        return receipts
