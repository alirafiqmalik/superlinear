"""Pinned files and scratch launch paths for managed campaigns."""

import hashlib
import json
import re
import shlex
import subprocess
from pathlib import Path
from stat import S_ISREG

from controller.campaign_contract import CampaignError, Conflict, Unavailable
from controller import storage_placement, storage_scan


_NAME = re.compile(r"[A-Z][A-Z0-9_]{0,63}")
_DIGEST = re.compile(r"[a-f0-9]{64}")
_PUBLIC = ("name", "kind", "size_bytes", "sha256")
_CACHES = {
    "XDG_CACHE_HOME": "xdg",
    "UV_CACHE_DIR": "uv",
    "APPTAINER_CACHEDIR": "apptainer",
    "VLLM_CACHE_ROOT": "vllm",
    "TRITON_CACHE_DIR": "triton",
    "HF_HOME": "huggingface",
    "HF_HUB_CACHE": "huggingface/hub",
    "HF_DATASETS_CACHE": "huggingface/datasets",
    "TORCH_HOME": "torch",
}
_RESERVED = set(_CACHES) | {
    "HOME", "TMPDIR", "TMP", "TEMP", "XDG_CONFIG_HOME", "XDG_DATA_HOME",
    "XDG_STATE_HOME", "XDG_RUNTIME_DIR", "HF_TOKEN_PATH",
    "HUGGINGFACE_HUB_CACHE", "TRANSFORMERS_CACHE", "PYTHONPYCACHEPREFIX",
    "BASH_ENV", "ENV", "LD_PRELOAD", "LD_LIBRARY_PATH", "SINGULARITY_TMPDIR",
    "GOOGLE_APPLICATION_CREDENTIALS", "AWS_SHARED_CREDENTIALS_FILE",
}
_RESERVED_PREFIXES = ("APPTAINER", "SINGULARITY", "SBATCH_", "SLURM_")
_KINDS = {"image", "runtime", "model", "dataset"}


def validate(specification):
    names = specification.get("assets", [])
    if not isinstance(names, list) or any(not isinstance(name, str) or not _NAME.fullmatch(name) for name in names):
        raise CampaignError("assets must be a list of uppercase asset names")
    if len(names) != len(set(names)):
        raise CampaignError("asset names must be unique")
    for task in specification.get("tasks", []):
        selected = set(task.get("outputs", []) + task.get("checkpoints", []))
        for name in selected:
            path = Path(name)
            if (path.parts[0] == ".controller" or storage_scan.denied_path(name)
                    or any(str(parent) in selected for parent in path.parents)):
                raise CampaignError("managed results must be separate files outside reserved directories")
        if "container" in task and (
            not isinstance(task["container"], str) or task["container"] not in names
        ):
            raise CampaignError("task.container must name a declared asset")
        for key in task.get("env", {}):
            if key in _RESERVED or key.startswith(_RESERVED_PREFIXES):
                raise CampaignError(f"task.env {key} is controller-owned for managed storage")


def _local_path(value):
    if not isinstance(value, str) or not value.startswith("/") or "\x00" in value:
        raise CampaignError("asset source must be an absolute local file path")
    path = Path(value)
    if ".." in path.parts or storage_scan.denied_path(value):
        raise CampaignError("asset source must be outside private credential directories")
    return path


def resolve(catalog, specification):
    validate(specification)
    if not isinstance(catalog, dict):
        raise CampaignError("managed_storage.assets must be a mapping")
    resolved = []
    lengths = {}
    for name in specification.get("assets", []):
        asset = catalog.get(name)
        if not isinstance(asset, dict):
            raise CampaignError(f"unknown managed asset {name}")
        kind, digest, size = (asset.get(key) for key in ("kind", "sha256", "size_bytes"))
        if not isinstance(kind, str) or kind not in _KINDS:
            raise CampaignError(f"invalid managed asset kind for {name}")
        if not isinstance(digest, str) or not re.fullmatch(r"[a-f0-9]{64}", digest):
            raise CampaignError(f"invalid managed asset digest for {name}")
        if type(size) is not int or size <= 0 or lengths.setdefault(digest, size) != size:
            raise CampaignError(f"invalid managed asset size for {name}")
        path = _local_path(asset.get("path"))
        resolved.append(dict(name=name, kind=kind, sha256=digest, size_bytes=size, path=str(path)))
    images = {item["name"] for item in resolved if item["kind"] == "image"}
    if any("container" in task and task["container"] not in images for task in specification.get("tasks", [])):
        raise CampaignError("task.container must name an image asset")
    return resolved


def require_pins(specification, assets):
    """A declaration pins the digest of every asset it names; a replaced catalog entry cannot change its inputs."""
    pins = specification.get("asset_sha256", {})
    if (not isinstance(pins, dict) or set(pins) != {asset["name"] for asset in assets}
            or any(not isinstance(digest, str) or not _DIGEST.fullmatch(digest) for digest in pins.values())):
        raise CampaignError("asset_sha256 must give one 64-digit lowercase hex digest for each name in assets")
    for asset in assets:
        if pins[asset["name"]] != asset["sha256"]:
            raise Conflict(f"managed asset {asset['name']} catalog digest differs from asset_sha256")


def require_sources(assets):
    """Each pinned source exists as one regular, single-link file of the pinned size. Staging still hashes it."""
    for asset in assets:
        local = _local_path(asset["path"])
        try:
            info = local.lstat()
            present = (local.resolve(strict=True) == local and S_ISREG(info.st_mode)
                       and info.st_nlink == 1 and info.st_size == asset["size_bytes"])
        except OSError:
            present = False
        if not present:
            raise Unavailable(f"managed asset {asset['name']} source is missing or differs from its pinned size")


def reject_unmanaged(specification):
    """Without managed storage nothing would bind an asset or start a container, so the job would run without them."""
    if ("assets" in specification or "asset_sha256" in specification
            or any(isinstance(task, dict) and "container" in task for task in specification.get("tasks", []))):
        raise CampaignError("assets, asset_sha256 and task.container require managed storage")


def public(assets):
    """The resolved assets without controller-host paths, for project evidence."""
    return [{key: asset[key] for key in _PUBLIC} for asset in assets]


def path(root, asset):
    return root.rstrip("/") + "/asset-cache/" + asset["sha256"]


_CACHE_PROGRAM = """\
from contextlib import ExitStack
import fcntl
import hashlib
import json
import os
import secrets
import signal
import stat
import sys

root, operation, requested = sys.argv[1:]
uid = os.getuid()
directory_flags = os.O_PATH | os.O_DIRECTORY | os.O_NOFOLLOW
read_flags = os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW

def open_directory(name, parent=None, create=False, private=False):
    if create:
        try:
            os.mkdir(name, 0o700, dir_fd=parent)
        except FileExistsError:
            pass
    fd = os.open(name, directory_flags, dir_fd=parent)
    stack.callback(os.close, fd)
    info = os.fstat(fd)
    if private and (info.st_uid != uid or info.st_mode & 0o077):
        raise PermissionError("unsafe asset cache directory")
    return fd

def safe_file(info):
    return (stat.S_ISREG(info.st_mode) and info.st_uid == uid and info.st_nlink == 1
            and not info.st_mode & 0o077)

def signature(info):
    return [info.st_size, info.st_dev, info.st_ino, info.st_mtime_ns, info.st_ctime_ns, info.st_mode]

def valid_asset(info, size):
    return safe_file(info) and info.st_size == size and not info.st_mode & 0o222

def stamp_matches(digest, size):
    asset = os.stat(digest, dir_fd=cache, follow_symlinks=False)
    if not valid_asset(asset, size):
        return False
    fd = os.open(digest + ".verified", read_flags, dir_fd=cache)
    with os.fdopen(fd, "rb") as stream:
        info = os.fstat(stream.fileno())
        return (safe_file(info) and info.st_size <= 512 and
                stream.read(513) == json.dumps(signature(asset)).encode())

def write_stamp(digest, info):
    temporary = ".stamp-" + secrets.token_hex(16)
    fd = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600, dir_fd=cache)
    try:
        with os.fdopen(fd, "wb") as stream:
            stream.write(json.dumps(signature(info)).encode())
        os.replace(temporary, digest + ".verified", src_dir_fd=cache, dst_dir_fd=cache)
    finally:
        unlink_temporary(temporary)

def unlink_temporary(name):
    try:
        os.unlink(name, dir_fd=cache)
    except FileNotFoundError:
        pass

def verify(name, digest, size):
    fd = os.open(name, read_flags, dir_fd=cache)
    with os.fdopen(fd, "rb") as stream:
        before = os.fstat(stream.fileno())
        if not valid_asset(before, size):
            raise ValueError("unsafe asset cache file")
        actual = hashlib.sha256()
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            actual.update(block)
        if actual.hexdigest() != digest or signature(os.fstat(stream.fileno())) != signature(before):
            raise ValueError("asset cache verification failed")
        return before

def receive(stream, size):
    remaining = size
    while remaining:
        block = sys.stdin.buffer.read(min(remaining, 1024 * 1024))
        if not block:
            raise ValueError("asset upload is shorter than the pin")
        stream.write(block)
        remaining -= len(block)
    if sys.stdin.buffer.read(1):
        raise ValueError("asset upload exceeds the pin")

def stage_asset(digest, size):
    fd = os.open(digest + ".lock", os.O_WRONLY | os.O_CREAT | os.O_NOFOLLOW | os.O_NONBLOCK,
                 0o600, dir_fd=locks)
    try:
        if not safe_file(os.fstat(fd)):
            raise PermissionError("unsafe asset cache lock")
        fcntl.flock(fd, fcntl.LOCK_EX)
        try:
            info = verify(digest, digest, size)
        except FileNotFoundError:
            if operation != "upload":
                print("HPC_ASSET_MISSING")
                return
            temporary = ".upload-" + secrets.token_hex(16)
            upload = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600, dir_fd=cache)
            try:
                with os.fdopen(upload, "wb") as stream:
                    receive(stream, size)
                    os.fchmod(stream.fileno(), 0o400)
                verify(temporary, digest, size)
                os.rename(temporary, digest, src_dir_fd=cache, dst_dir_fd=cache)
                info = os.stat(digest, dir_fd=cache, follow_symlinks=False)
            finally:
                unlink_temporary(temporary)
        write_stamp(digest, info)
        print("HPC_ASSET_READY")
    finally:
        os.close(fd)

def interrupted(signum, frame):
    sys.exit(1)

for signum in (signal.SIGTERM, signal.SIGINT, signal.SIGHUP):
    signal.signal(signum, interrupted)

with ExitStack() as stack:
    directory = open_directory("/")
    for component in root.strip("/").split("/"):
        directory = open_directory(component, directory)
    if os.fstat(directory).st_uid != uid:
        sys.exit("scratch workspace is not owned by the operator")
    cache = open_directory("asset-cache", directory, create=operation != "admit", private=True)
    if operation == "admit":
        for digest, size in json.loads(requested).items():
            try:
                if stamp_matches(digest, size):
                    print(digest)
            except OSError:
                continue
    else:
        locks = open_directory("locks", cache, create=True, private=True)
        for digest, size in json.loads(requested).items():
            stage_asset(digest, size)
"""


def _cache_command(root, operation, requested):
    return shlex.join(["python3", "-I", "-B", "-S", "-c", _CACHE_PROGRAM,
                       root, operation, json.dumps(requested)])


def verified_cache(command, root, assets, *, seconds=8):
    requested = {asset["sha256"]: asset["size_bytes"] for asset in assets}
    if not requested:
        return set()
    probe = f"timeout --kill-after=1s {seconds}s " + _cache_command(root, "admit", requested)
    try:
        result = command(probe, timeout=seconds + 4)
    except (OSError, subprocess.SubprocessError, UnicodeError):
        return set()
    return set() if result.returncode else requested.keys() & set(result.stdout.splitlines())


def stage(adapter, root, assets, guard, *, reserve_missing=None):
    """Verify and publish each asset under its cache lock."""
    def run(operation, **kwargs):
        result = adapter.command(prefix + _cache_command(root, operation, requested), timeout=timeout, **kwargs)
        if result.returncode and storage_placement.SQUOTA_TIMEOUT in (result.stderr or "").splitlines():
            raise RuntimeError(storage_placement.SQUOTA_TIMEOUT)
        return result

    required = {asset["sha256"] for asset in assets if asset.get("cache_hit")}
    seen = set()
    prefix = "set -eu\numask 077\n" + guard + "\n"
    for asset in assets:
        digest = asset["sha256"]
        if digest in seen:
            continue
        seen.add(digest)
        size = asset["size_bytes"]
        requested = {digest: size}
        timeout = min(7 * 86400, 900 + size // (1024 * 1024))
        result = run("probe")
        if result.returncode == 0 and "HPC_ASSET_READY" in result.stdout.splitlines():
            continue
        if digest in required:
            if reserve_missing is None or result.returncode or "HPC_ASSET_MISSING" not in result.stdout.splitlines():
                raise RuntimeError("an asset counted as a cache hit is missing or changed; restore the pinned copy before staging")
            reserve_missing(asset)
        if result.returncode or "HPC_ASSET_MISSING" not in result.stdout.splitlines():
            raise RuntimeError(f"managed asset {asset['name']} cache verification failed")
        local = _local_path(asset["path"])
        try:
            if local.resolve(strict=True) != local or not S_ISREG(local.lstat().st_mode) or local.stat().st_nlink != 1:
                raise RuntimeError(f"managed asset {asset['name']} must be a regular file with no symlink components")
            stream = local.open("rb")
        except OSError:
            raise RuntimeError(f"managed asset {asset['name']} source is unavailable") from None
        with stream:
            if stream.seek(0, 2) != size:
                raise RuntimeError(f"managed asset {asset['name']} source differs from its pin")
            stream.seek(0)
            if hashlib.file_digest(stream, "sha256").hexdigest() != digest:
                raise RuntimeError(f"managed asset {asset['name']} source differs from its pin")
            stream.seek(0)
            result = run("upload", input=stream)
        if result.returncode or "HPC_ASSET_READY" not in result.stdout.splitlines():
            raise RuntimeError(f"managed asset {asset['name']} publication failed")


def launch_environment(base, task, assets, root):
    runtime = base + "/runtime/" + task["task_id"] + "/" + str(task["attempt"])
    env = {key: runtime + "/cache/" + part for key, part in _CACHES.items()}
    env.update(HOME=runtime + "/home", TMPDIR=runtime + "/tmp", APPTAINER_TMPDIR=runtime + "/tmp",
               XDG_CONFIG_HOME=runtime + "/config", XDG_DATA_HOME=runtime + "/data",
               XDG_STATE_HOME=runtime + "/state", XDG_RUNTIME_DIR=runtime + "/xdg-runtime")
    env.update({f"HPC_ASSET_{asset['name']}": path(root, asset) for asset in assets})
    return runtime, env


def container_argv(argv, environment, assets, root, source, output, runtime, image, gpu):
    command = ["apptainer", "exec", "--containall", "--cleanenv", "--no-eval",
               "--no-mount", "home,cwd,hostfs,bind-paths", "--pwd", source]
    if gpu:
        command.append("--nv")
    mounts = [(source, "ro"), (output, "rw"), (runtime, "rw")]
    mounts.extend((asset_path, "ro") for asset_path in sorted({path(root, asset) for asset in assets}))
    for mount, mode in mounts:
        if set(":,\n\r") & set(mount):
            raise RuntimeError("managed container bind paths contain an unsupported character")
        command.extend(["--bind", f"{mount}:{mount}:{mode}"])
    image_path = next(path(root, asset) for asset in assets if asset["name"] == image)
    command.extend([image_path, "env", "--", *(f"{key}={value}" for key, value in environment.items()), *argv])
    return command
