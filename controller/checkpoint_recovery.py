"""Preserve verified checkpoints while a managed task is still running."""

import fcntl
import inspect
import json
import os
import shlex
from pathlib import Path, PurePosixPath
from collections import OrderedDict
from threading import Lock

from controller import campaign_contract, campaign_store as store, cluster_access, result_snapshot
from controller.campaign_slurm import output_dir, remote_root


def _stamp(source):
    info = os.fstat(source.fileno())
    return [info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns]


def _discard_transfer(parent, name):
    try:
        with result_snapshot.directory(name, parent=parent) as folder:
            try:
                os.unlink("checkpoint", dir_fd=folder)
            except FileNotFoundError:
                pass
        os.rmdir(name, dir_fd=parent)
    except FileNotFoundError:
        pass


# These helpers use the same descriptor-based paths on the controller and login node.
_REMOTE_PROGRAM = (
    Path(result_snapshot.__file__).read_text() + "\n"
    + inspect.getsource(_stamp)
    + inspect.getsource(_discard_transfer).replace("result_snapshot.directory", "directory")
    + """
action = request["action"]
with directory(request["base"]) as base:
    temporary = request["temporary"]
    if action in ("inspect", "cleanup"):
        _discard_transfer(base, temporary)
    receipts = []
    if action == "inspect":
        try:
            with directory(request["source"]) as root:
                for name in request["names"]:
                    try:
                        with regular(root, name) as source:
                            stamp = _stamp(source)
                            if request["known"].get(name) == stamp:
                                receipts.append({"path": name, "stamp": stamp})
                                continue
                            record = stream(source)
                            if stamp == _stamp(source):
                                receipts.append({"path": name, "stamp": stamp, **record})
                    except (ValueError, OSError):
                        continue
        except FileNotFoundError:
            pass
    elif action == "copy":
        os.umask(0o077)
        with directory(request["source"]) as root, regular(root, request["name"]) as source:
            if _stamp(source) == request["stamp"]:
                os.mkdir(temporary, 0o700, dir_fd=base)
                with directory(temporary, parent=base) as folder:
                    fd = os.open("checkpoint", os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600, dir_fd=folder)
                    with os.fdopen(fd, "wb") as target:
                        receipt = stream(source, target)
                if _stamp(source) == request["stamp"]:
                    receipts.append(receipt)
print(json.dumps(receipts))
"""
)

_VERIFIED = OrderedDict()
_VERIFIED_LOCK = Lock()


def _remote(adapter, request, timeout=300):
    command = shlex.join(["python3", "-I", "-B", "-S", "-"])
    program = "import json\nrequest = json.loads(" + repr(json.dumps(request)) + ")\n" + _REMOTE_PROGRAM
    result = adapter.command(command, timeout=timeout, input=program)
    if result.returncode:
        raise RuntimeError("checkpoint remote " + request["action"] + " failed")
    return json.loads(result.stdout)


def _local_stamp(root, name):
    try:
        with result_snapshot.regular(root, name) as source:
            return _stamp(source)
    except FileNotFoundError:
        return None


def _verified_local(root, name, expected):
    try:
        with result_snapshot.regular(root, name) as source:
            identity = _stamp(source)
            if result_snapshot.stream(source) == expected and identity == _stamp(source):
                return identity
    except FileNotFoundError:
        pass
    return None


def _preserve_file(adapter, request, local, folder, name, expected):
    pending_name = "." + local.name + "-checkpoint-transfer"
    with result_snapshot.directory(str(local.parent)) as parent:
        _discard_transfer(parent, pending_name)
        quota = os.fstatvfs(parent)
        if expected["size_bytes"] > quota.f_bavail * quota.f_frsize:
            raise RuntimeError("insufficient controller space for checkpoint transfer")
        os.mkdir(pending_name, 0o700, dir_fd=parent)
        try:
            timeout = cluster_access.transfer_timeout(expected["size_bytes"])
            if _remote(adapter, {**request, "action": "copy", "name": name}, timeout=timeout) != [expected]:
                raise RuntimeError("checkpoint changed before transfer")
            adapter.transfer(local.parent / pending_name / "checkpoint",
                             request["base"] + "/" + request["temporary"] + "/checkpoint", pull=True, size_bytes=expected["size_bytes"])
            with result_snapshot.directory(pending_name, parent=parent) as pending_fd:
                with result_snapshot.regular(pending_fd, "checkpoint") as source:
                    if result_snapshot.stream(source) != expected:
                        raise RuntimeError("checkpoint transfer verification failed")
                    os.fchmod(source.fileno(), 0o600)
                    os.fsync(source.fileno())
                relative = PurePosixPath(name)
                with result_snapshot.directory(str(relative.parent), create=True, parent=folder) as dest:
                    os.replace("checkpoint", relative.name, src_dir_fd=pending_fd, dst_dir_fd=dest)
                    os.fsync(dest)
                    with result_snapshot.regular(dest, relative.name) as copied:
                        return _stamp(copied)
        finally:
            _discard_transfer(parent, pending_name)
            _remote(adapter, {**request, "action": "cleanup"}, timeout=30)


def preserve(adapter, campaign, task):
    """Pull changes and publish each verified checkpoint as an atomic replacement."""
    names = list(dict.fromkeys(campaign_contract.relative(name) for name in task["spec"].get("checkpoints", [])))
    if not names:
        return []
    task_id = campaign_contract.safe_id(task["task_id"], "task_id")
    attempt = task["attempt"]
    if type(attempt) is not int or attempt < 1:
        raise ValueError("checkpoint recovery requires a recorded attempt")
    local = store.root(campaign["id"]) / "checkpoints" / task_id / str(attempt)
    source = output_dir(adapter.settings, campaign, task)
    base = remote_root(adapter.settings, campaign)
    preserved = []
    with result_snapshot.directory(str(local), create=True) as folder:
        fcntl.flock(folder, fcntl.LOCK_EX)
        with result_snapshot.directory(str(local.parent)) as parent:
            _discard_transfer(parent, "." + local.name + "-checkpoint-transfer")
        request = {"source": source, "base": base, "temporary": f".checkpoint-{task_id}-{attempt}"}
        key = (source, local)
        with _VERIFIED_LOCK:
            prior = _VERIFIED.pop(key, {})
        valid = {name: cached for name, cached in prior.items()
                 if name in names and _local_stamp(folder, name) == cached[1]}
        known = {name: values[0] for name, values in valid.items()}
        timeout = cluster_access.transfer_timeout(campaign.get("spec", {}).get("storage_bytes", 0))
        receipts = _remote(adapter, {**request, "action": "inspect", "names": names, "known": known}, timeout=timeout)
        verified = {}
        for receipt in receipts:
            name = receipt["path"]
            if name not in names:
                raise RuntimeError("unexpected checkpoint receipt")
            identity = receipt["stamp"]
            if "sha256" in receipt:
                expected = {field: receipt[field] for field in ("sha256", "size_bytes")}
                destination = _verified_local(folder, name, expected)
                if destination is None:
                    destination = _preserve_file(adapter, {**request, "stamp": identity},
                                                 local, folder, name, expected)
            else:
                _, destination, expected = valid[name]
            verified[name] = (identity, destination, expected)
            preserved.append({"path": name, **expected})
        with _VERIFIED_LOCK:
            _VERIFIED[key] = verified
            while len(_VERIFIED) > 4096:
                _VERIFIED.popitem(last=False)
    return preserved
