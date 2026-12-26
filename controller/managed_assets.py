"""Pinned files and scratch launch paths for managed campaigns."""

import contextlib
import hashlib
import json
import re
import shlex
import subprocess
import tempfile
from pathlib import Path
from stat import S_ISREG

from controller.campaign_contract import CampaignError, Conflict, Unavailable
from controller import clusters, storage_placement, storage_scan
from lib import paths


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
_MOUNT = "/hpc-assets/"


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


def resolve(catalog, specification, *, config=None):
    """The pinned record of each named asset. A persistent asset carries the root of its location,
    home or PI. An entry from before home placement has no location and stays under the PI root."""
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
        record = dict(name=name, kind=kind, sha256=digest, size_bytes=size)
        record.update({key: asset[key] for key in ("format", "cpu_type") if asset.get(key)})
        if asset.get("source") == "unity":
            record["unity_root"] = config[asset.get("location", "pi")]["path"]
        else:
            record["path"] = str(_local_path(asset.get("path")))
        resolved.append(record)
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


def cpu_types(observed, settings, partitions=()):
    """The CPU types of the nodes in these partitions, else in all partitions that the controller uses. A cluster
    can also have service nodes of another type."""
    used = set(partitions) or {*settings["allowed_partitions"], *settings["cpu_partitions"]}
    return {node["cpu_type"] for node in observed.get("nodes", []) if node.get("cpu_type") and used.intersection(node["partitions"])}


def require_cpu_type(assets, types):
    """Refuse a program for another CPU type than the nodes of this cluster have."""
    for asset in assets:
        if types and asset.get("cpu_type", next(iter(types))) not in types:
            raise CampaignError(f"managed asset {asset['name']} is for {asset['cpu_type']} CPUs, and this cluster has {', '.join(sorted(types))}")


def require_task_cpu_types(assets, tasks, observed, settings):
    """Refuse a program that a task cannot run on the nodes of its own partitions. On a cluster that is not the
    default, each program needs a CPU type."""
    programs = [asset for asset in assets if asset["kind"] in ("image", "runtime")]
    if clusters.current():
        for asset in programs:
            if not asset.get("cpu_type"):
                raise CampaignError(f"managed asset {asset['name']} has no CPU type. Register it again on this cluster.")
    for task in tasks:
        types = cpu_types(observed, settings, task["resources"].get("partitions") or ())
        require_cpu_type(assets, types)
        if clusters.current() and programs and len(types) > 1:
            # Slurm can start the task on any node of its partitions, so all of them need the type of the program.
            raise CampaignError(f"task {task['task_id']} can run on nodes with CPU types {', '.join(sorted(types))}. "
                                "Name partitions of one CPU type in resources.partitions.")


def require_sources(assets):
    """Check local inputs offline. Acceptance checks Unity pins before acquiring scratch."""
    for asset in assets:
        if "unity_root" in asset:
            continue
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
    return asset.get("unity_root", root).rstrip("/") + "/asset-cache/" + asset["sha256"]


_CACHE_PROGRAM = """\
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
import fcntl
import hashlib
import json
import os
import signal
import stat
import sys

root, operation, requested, *source = sys.argv[1:]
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

def verified_stamp(digest, size):
    asset = os.stat(digest, dir_fd=cache, follow_symlinks=False)
    if not valid_asset(asset, size):
        return None
    current = json.dumps(signature(asset))
    fd = os.open(digest + ".verified", read_flags, dir_fd=cache)
    with os.fdopen(fd, "rb") as stream:
        info = os.fstat(stream.fileno())
        if safe_file(info) and info.st_size <= 512 and stream.read(513) == current.encode():
            return current

def write_stamp(digest, info):
    temporary = ".stamp-" + digest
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

def receive(stream, size, origin):
    remaining = size
    while remaining:
        block = origin.read(min(remaining, 1024 * 1024))
        if not block:
            raise ValueError("asset source is shorter than the pin")
        stream.write(block)
        remaining -= len(block)
    if origin.read(1):
        raise ValueError("asset source exceeds the pin")

@contextmanager
def open_origin():
    if operation == "upload":
        yield sys.stdin.buffer
        return
    with os.fdopen(os.open(source[0], read_flags), "rb") as stream:
        if not stat.S_ISREG(os.fstat(stream.fileno()).st_mode):
            raise ValueError("asset source is not a regular file")
        yield stream

def evict(digest, size):
    try:
        os.stat(digest, dir_fd=cache, follow_symlinks=False)
    except FileNotFoundError:
        pass
    else:
        if not verified_stamp(digest, size):
            raise ValueError("asset changed since verification, preserved")
        os.unlink(digest, dir_fd=cache)
    unlink_temporary(digest + ".verified")
    print("HPC_ASSET_EVICTED")

def stage_asset(digest, size):
    fd = os.open(digest + ".lock", os.O_WRONLY | os.O_CREAT | os.O_NOFOLLOW | os.O_NONBLOCK,
                 0o600, dir_fd=locks)
    try:
        if not safe_file(os.fstat(fd)):
            raise PermissionError("unsafe asset cache lock")
        fcntl.flock(fd, fcntl.LOCK_EX)
        temporary = ".upload-" + digest
        for pending in (temporary, ".stamp-" + digest):
            try:
                info = os.stat(pending, dir_fd=cache, follow_symlinks=False)
            except FileNotFoundError:
                continue
            if not safe_file(info):
                raise PermissionError("unexpected asset temporary file")
            unlink_temporary(pending)
        if operation == "evict":
            return evict(digest, size)
        if operation == "reuse":
            try:
                current = verified_stamp(digest, size)
            except OSError:
                return
            if current:
                print(digest, current)
            return
        try:
            info = verify(digest, digest, size)
        except FileNotFoundError:
            if operation not in ("upload", "copy"):
                print("HPC_ASSET_MISSING")
                return
            upload = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600, dir_fd=cache)
            try:
                with os.fdopen(upload, "wb") as stream, open_origin() as origin:
                    receive(stream, size, origin)
                    os.fchmod(stream.fileno(), 0o400)
                    stream.flush()
                    os.fsync(stream.fileno())
                verified = verify(temporary, digest, size)
                os.rename(temporary, digest, src_dir_fd=cache, dst_dir_fd=cache)
                info = os.stat(digest, dir_fd=cache, follow_symlinks=False)
                if (not valid_asset(info, size) or not os.path.samestat(verified, info)
                        or verified.st_mtime_ns != info.st_mtime_ns):
                    raise ValueError("asset changed during publication")
            finally:
                unlink_temporary(temporary)
        write_stamp(digest, info)
        print("HPC_ASSET_VERIFIED", digest, json.dumps(signature(info)))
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
        sys.exit("asset root is not owned by the operator")
    try:
        cache = open_directory("asset-cache", directory, create=operation in ("probe", "upload", "copy"), private=True)
    except FileNotFoundError:
        if operation != "admit":
            raise
        sys.exit(0)  # No cache yet, so no asset is there.
    if os.fstat(cache).st_dev != os.fstat(directory).st_dev:
        sys.exit("asset cache crosses a filesystem boundary")
    if operation == "verify":
        # Hashing releases the interpreter lock, so several pins use several CPUs of the job.
        with ThreadPoolExecutor(4) as pool:
            list(pool.map(lambda pin: verify(pin[0], *pin), json.loads(requested).items()))
    elif operation == "admit":
        for digest, size in json.loads(requested).items():
            try:
                if verified_stamp(digest, size):
                    print(digest)
            except FileNotFoundError:
                continue
            except OSError as error:
                print("HPC_ASSET_UNREADABLE", digest, error.strerror)
    else:
        locks = open_directory("locks", cache, create=True, private=True)
        for digest, size in json.loads(requested).items():
            stage_asset(digest, size)
"""


def _cache_command(root, operation, requested, *source):
    return shlex.join(["python3", "-I", "-B", "-S", "-c", _CACHE_PROGRAM,
                       root, operation, json.dumps(requested), *source])


def job_checks(assets):
    """Verify each durable pin inside the allocation, even after a long queue wait."""
    by_root = {}
    for asset in assets:
        if "unity_root" in asset:
            by_root.setdefault(asset["unity_root"], {})[asset["sha256"]] = asset["size_bytes"]
    return [_cache_command(root, "verify", pins) for root, pins in by_root.items()]


def verified_cache(command, root, assets, *, seconds=8, strict=False):
    """The digests with a verified copy in root. With strict, a cache that cannot be read is an error, not a miss."""
    requested = {asset["sha256"]: asset["size_bytes"] for asset in assets}
    if not requested:
        return set()
    probe = f"timeout --kill-after=1s {seconds}s " + _cache_command(root, "admit", requested)
    try:
        result = command(probe, timeout=seconds + 4)
    except (OSError, subprocess.SubprocessError, UnicodeError):
        result = None
    lines = result.stdout.splitlines() if result else []
    unreadable = [line.split(" ", 2)[-1] for line in lines if line.startswith("HPC_ASSET_UNREADABLE ")]
    if strict and (result is None or result.returncode or unreadable):
        cause = unreadable[0] if unreadable else (result.stderr.strip().splitlines() or ["no answer"])[-1] if result else "no answer"
        raise Unavailable(f"a managed asset cache cannot be read: {cause[-200:]}")
    return set() if result is None or result.returncode else requested.keys() & set(lines)


class MissingUnity(Unavailable):
    def __init__(self, missing):
        self.names = [a["name"] for a in missing]
        super().__init__(f"managed asset {self.names[0]} is unavailable or changed on Unity")


def require_unity(command, assets):
    remote = [a for a in assets if "unity_root" in a]
    missing = []
    for root in dict.fromkeys(a["unity_root"] for a in remote):
        selected = [a for a in remote if a["unity_root"] == root]
        hits = verified_cache(command, root, selected, strict=True)
        missing.extend(a for a in selected if a["sha256"] not in hits)
    if missing:
        raise MissingUnity(missing)
    for asset in remote:
        asset["cache_hit"] = True


def _save_verification(directory, digest, output):
    """Keep the signature from the full hash independently of Unity's writable stamp."""
    prefix = "HPC_ASSET_VERIFIED " + digest + " "
    for line in output.splitlines():
        if not line.startswith(prefix):
            continue
        try:
            directory.mkdir(mode=0o700, parents=True, exist_ok=True)
            with tempfile.TemporaryDirectory(dir=directory) as temporary:
                receipt = Path(temporary) / digest
                receipt.write_bytes(line[len(prefix):].encode())
                receipt.replace(directory / digest)
        except OSError:
            pass
        return


def _reuse_scratch(adapter, root, assets, prefix, directory):
    """Check matching local and remote records in one guarded request, under each digest lock."""
    requested = {}
    expected = {}
    for asset in assets:
        digest = asset["sha256"]
        if "unity_root" in asset or digest in requested:
            continue
        try:
            with (directory / digest).open("rb") as stream:
                signature = stream.read(513)
        except OSError:
            continue
        if 0 < len(signature) <= 512 and signature.isascii():
            requested[digest] = asset["size_bytes"]
            expected[digest + " " + signature.decode("ascii")] = digest
    if not requested:
        return set()
    result = adapter.command(prefix + _cache_command(root, "reuse", requested), timeout=90)
    if result.returncode:
        if storage_placement.SQUOTA_TIMEOUT in (result.stderr or "").splitlines():
            raise RuntimeError(storage_placement.SQUOTA_TIMEOUT)
        return set()
    return {expected[line] for line in result.stdout.splitlines() if line in expected}


def _timeout(size):
    return min(7 * 86400, 900 + size // (1024 * 1024))


def _ready(result):
    return result.returncode == 0 and "HPC_ASSET_READY" in result.stdout.splitlines()


@contextlib.contextmanager
def local_source(asset):
    """The pinned controller-host file, open at its start after a full hash."""
    local = _local_path(asset["path"])
    try:
        if local.resolve(strict=True) != local or not S_ISREG(local.lstat().st_mode) or local.stat().st_nlink != 1:
            raise RuntimeError(f"managed asset {asset['name']} must be a regular file with no symlink components")
        stream = local.open("rb")
    except OSError:
        raise RuntimeError(f"managed asset {asset['name']} source is unavailable") from None
    with stream:
        if stream.seek(0, 2) != asset["size_bytes"]:
            raise RuntimeError(f"managed asset {asset['name']} source differs from its pin")
        stream.seek(0)
        if hashlib.file_digest(stream, "sha256").hexdigest() != asset["sha256"]:
            raise RuntimeError(f"managed asset {asset['name']} source differs from its pin")
        stream.seek(0)
        yield stream


def _persistent(adapter, root, operation, asset, *source, **kwargs):
    return adapter.command(_cache_command(root, operation, {asset["sha256"]: asset["size_bytes"]}, *source),
                           timeout=_timeout(asset["size_bytes"]), **kwargs)


def present(adapter, root, asset):
    """Hash the file in a persistent root and renew its stamp. False when it is missing; a changed file raises."""
    result = _persistent(adapter, root, "probe", asset)
    if _ready(result):
        return True
    if result.returncode or "HPC_ASSET_MISSING" not in result.stdout.splitlines():
        raise RuntimeError(f"managed asset {asset['name']} cache verification failed")
    return False


def publish(adapter, root, asset, *, copies=(), upload):
    """Give a persistent root one verified copy: keep the present file, else copy a file that is
    already on Unity, else send the stream that upload() opens. The pin decides every time."""
    if present(adapter, root, asset):
        return "present"
    if any(_ready(_persistent(adapter, root, "copy", asset, source)) for source in copies):
        return "copied"
    with upload() as stream:
        result = _persistent(adapter, root, "upload", asset, input=stream)
    if not _ready(result):
        raise RuntimeError(f"managed asset {asset['name']} publication failed")
    return "uploaded"


def evict(adapter, root, asset):
    """Remove one persistent copy. The caller first verified a different copy."""
    result = adapter.command(_cache_command(root, "evict", {asset["sha256"]: asset["size_bytes"]}), timeout=90)
    if result.returncode or "HPC_ASSET_EVICTED" not in result.stdout.splitlines():
        raise RuntimeError(f"managed asset {asset['name']} was not removed")


def stage(adapter, root, assets, guard, *, quota="", reserve_missing=None, scratch_host=None):
    """Verify and publish each asset under its cache lock. Return the number of reused scratch digests.
    guard and quota are shell checks. The slow quota check runs with the probe before an upload, not in
    the upload command, which must take its lock at once (SlurmAdapter.writers_stopped)."""
    def run(operation, **kwargs):
        check = "" if "unity_root" in asset else entry if operation == "upload" else entry + quota
        result = adapter.command(check + _cache_command(target, operation, requested), timeout=timeout, **kwargs)
        if result.returncode and storage_placement.SQUOTA_TIMEOUT in (result.stderr or "").splitlines():
            raise RuntimeError(storage_placement.SQUOTA_TIMEOUT)
        if directory is not None and "unity_root" not in asset and _ready(result):
            _save_verification(directory, digest, result.stdout)
        return result

    required = {asset["sha256"] for asset in assets if asset.get("cache_hit") and "unity_root" not in asset}
    seen = set()
    entry = "set -eu\numask 077\n" + guard + "\n"
    directory = None
    reused = set()
    if scratch_host:
        scope = hashlib.sha256(json.dumps([scratch_host, root]).encode()).hexdigest()
        directory = paths.controller_dir() / "asset-verifications" / scope
        reused = _reuse_scratch(adapter, root, assets, entry + quota, directory)
        seen.update((root, digest) for digest in reused)
    for asset in assets:
        digest = asset["sha256"]
        target = asset.get("unity_root", root)
        if (target, digest) in seen:
            continue
        seen.add((target, digest))
        size = asset["size_bytes"]
        requested = {digest: size}
        timeout = _timeout(size)
        result = run("probe")
        if _ready(result):
            continue
        if "unity_root" in asset:
            raise RuntimeError(f"managed asset {asset['name']} failed Unity verification")
        if digest in required:
            if reserve_missing is None or result.returncode or "HPC_ASSET_MISSING" not in result.stdout.splitlines():
                raise RuntimeError("an asset counted as a cache hit is missing or changed; restore the pinned copy before staging")
            reserve_missing(asset)
        if result.returncode or "HPC_ASSET_MISSING" not in result.stdout.splitlines():
            raise RuntimeError(f"managed asset {asset['name']} cache verification failed")
        with local_source(asset) as stream:
            result = run("upload", input=stream)
        if not _ready(result):
            raise RuntimeError(f"managed asset {asset['name']} publication failed")
    return len(reused)


def launch_environment(base, task, assets, root):
    runtime = base + "/runtime/" + task["task_id"] + "/" + str(task["attempt"])
    env = {key: runtime + "/cache/" + part for key, part in _CACHES.items()}
    env.update(HOME=runtime + "/home", TMPDIR=runtime + "/tmp", APPTAINER_TMPDIR=runtime + "/tmp",
               XDG_CONFIG_HOME=runtime + "/config", XDG_DATA_HOME=runtime + "/data",
               XDG_STATE_HOME=runtime + "/state", XDG_RUNTIME_DIR=runtime + "/xdg-runtime")
    env.update({f"HPC_ASSET_{asset['name']}": path(root, asset) for asset in assets})
    return runtime, env


def container_argv(argv, environment, assets, root, source, output, runtime, image, gpu, writable=()):
    command = ["apptainer", "exec", "--containall", "--cleanenv", "--no-eval",
               "--no-mount", "home,cwd,hostfs,bind-paths", "--pwd", source]
    if gpu:
        command.append("--nv")
    mounts = [(source, "ro"), (output, "rw"), (runtime, "rw"), *((shared, "rw") for shared in writable)]
    mounts.extend((asset_path, "ro") for asset_path in sorted(
        {path(root, asset) for asset in assets if asset.get("format") != "squashfs"}))
    for mount, mode in mounts:
        if set(":,\n\r") & set(mount):
            raise RuntimeError("managed container bind paths contain an unsupported character")
        command.extend(["--bind", f"{mount}:{mount}:{mode}"])
    for asset in assets:
        if asset.get("format") == "squashfs":
            command.extend(["--bind", f"{path(root, asset)}:{_MOUNT}{asset['name']}:image-src=/"])
            environment = {**environment, f"HPC_ASSET_{asset['name']}": _MOUNT + asset["name"]}
    image_path = next(path(root, asset) for asset in assets if asset["name"] == image)
    command.extend([image_path, "env", "--", *(f"{key}={value}" for key, value in environment.items()), *argv])
    return command
