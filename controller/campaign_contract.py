"""Portable campaign declaration and immutable source snapshots.

Callers describe argument vectors and output files. Only the controller knows
SSH, Slurm, or remote paths. Validation and planning never submit work.
"""

from __future__ import annotations

import fnmatch
import graphlib
import hashlib
import json
import os
import re
from pathlib import Path, PurePosixPath

from controller import hardware_class, storage_scan

ID = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,100}$")
TOKEN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]*$")
ENV = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
PRIVATE_NAMES = (".secrets", "client_secret.json", "token.json", "service-account.json")
BASE_EXCLUDES = (*PRIVATE_NAMES, ".git", ".venv", "venv", "node_modules", "__pycache__", ".pytest_cache",
                 ".env", ".env.*", ".ssh", "id_rsa", "id_ed25519", "id_ecdsa", "*.pyc", "*.pem", "*.key")
MAX_BUNDLE_BYTES = 256 * 1024 * 1024


class CampaignError(ValueError):
    status = 400


class Conflict(CampaignError):
    status = 409


class Unavailable(CampaignError):
    """Storage, a lease, or a pinned asset source is not available now; the same request can succeed later."""
    status = 503


def reject_credentials(value):
    """Reject credential locations and known credential fields before journaling a declaration."""
    if isinstance(value, dict):
        for key, item in value.items():
            if re.search(r"(^|[_-])(access_token|refresh_token|api_key|client_secret|password|private_key|token)$", key, re.I):
                raise CampaignError("credential fields are forbidden in campaign JSON")
            reject_credentials(key)
            reject_credentials(item)
    elif isinstance(value, list):
        for item in value:
            reject_credentials(item)
    elif isinstance(value, str) and (any(name in value for name in PRIVATE_NAMES)
                                    or re.search(r"(?:^|\s)--(?:api[-_]key|token|password|client[-_]secret)(?:[=\s]|$)", value, re.I)):
        raise CampaignError("credential paths are forbidden in campaign JSON")


def safe_id(value, label="identity"):
    if not isinstance(value, str) or not ID.fullmatch(value) or value in (".", ".."):
        raise CampaignError(f"{label} must contain letters, digits, '.', '_', or '-'")
    return value


def relative(value):
    if not isinstance(value, str) or not value or any(c in value for c in "\0\r\n"):
        raise CampaignError("output paths must be nonempty relative paths")
    path = PurePosixPath(value)
    if path.is_absolute() or ".." in path.parts or str(path) == ".":
        raise CampaignError("output paths must stay inside the task output directory")
    if storage_scan.denied_path(str(path)):
        raise CampaignError("credential files cannot be declared as outputs")
    return str(path)


def _positive(value, label, maximum, minimum=1):
    if isinstance(value, bool) or not isinstance(value, int) or not minimum <= value <= maximum:
        raise CampaignError(f"{label} must be an integer from {minimum} to {maximum}")
    return value


def _optional(resources, key, pattern, message):
    """The value at key when it is absent, None, empty, or a string that matches pattern."""
    value = resources.get(key)
    if value is not None and (not isinstance(value, str) or (value and not re.fullmatch(pattern, value))):
        raise CampaignError(message)
    return value


def _device(value, subject):
    """Check one exact device: its Slurm type, and the name and memory that the job must attest."""
    gpu_type, expected = value.get("gpu_type"), value.get("expected_gpu_name")
    if not isinstance(gpu_type, str) or not TOKEN.fullmatch(gpu_type):
        raise CampaignError(f"{subject} an exact resources.gpu_type")
    if not isinstance(expected, str) or not expected.strip() or any(c in expected for c in "\0\n\r"):
        raise CampaignError(f"{subject} expected_gpu_name for in-job attestation")
    value["expected_gpu_memory_mb"] = _positive(value.get("expected_gpu_memory_mb"), "expected_gpu_memory_mb", 1048576)


ONE_GPU_MODEL = ("gpu_type", "expected_gpu_name", "expected_gpu_memory_mb", "expected_gpu_uuid", "gpu_request_by_constraint")


def _neutral_gpus(resources):
    """A GPU request that any cluster can fit: a count and a minimum memory. The cluster gives the rest."""
    _positive(resources["min_gpu_memory_mb"], "min_gpu_memory_mb", 1048576)
    if not resources["gpu_count"]:
        raise CampaignError("resources.min_gpu_memory_mb requires gpu_count")
    named = [key for key in (*ONE_GPU_MODEL, "gpu_options", "constraint", "partitions", "nodelist", "qos") if resources.get(key)]
    if named:
        raise CampaignError("resources.min_gpu_memory_mb lets the cluster choose the hardware; remove " + ", ".join(named))


def _gpu_options(resources):
    if set(ONE_GPU_MODEL) & resources.keys():
        raise CampaignError("resources.gpu_options replaces gpu_type, the expected_gpu fields and gpu_request_by_constraint")
    return gpu_models(resources["gpu_options"], "resources.gpu_options")


def gpu_models(options, field):
    """The GPU models that one job accepts. Slurm gives the first free one, and the job attests which one it got.
    `feature` is the node feature that selects the model, when the GPU type alone does not (two A100 sizes).
    It is null for each model of a cluster without such features. There the partition decides the model."""
    if not isinstance(options, list) or not 1 <= len(options) <= 32:
        raise CampaignError(f"{field} must list 1 to 32 GPU models")
    for option in options:
        if (not isinstance(option, dict)
                or option.keys() - {"feature"} != {"gpu_type", "expected_gpu_name", "expected_gpu_memory_mb"}):
            raise CampaignError("each GPU option needs gpu_type, expected_gpu_name and expected_gpu_memory_mb")
        _device(option, "GPU options require")
        option.setdefault("feature", option["gpu_type"])
        if option["feature"] is not None and (not isinstance(option["feature"], str) or not TOKEN.fullmatch(option["feature"])):
            raise CampaignError("a GPU option feature must be one node feature, or null for each option")
    features = {option["feature"] for option in options}
    if None in features and len(features) > 1:
        raise CampaignError(f"{field} must give a node feature for each GPU model or for none")
    if len({option["feature"] or option["gpu_type"] for option in options}) != len(options):
        raise CampaignError(f"{field} must not repeat a node feature or a GPU type without one")
    return sorted(options, key=lambda option: option["feature"] or option["gpu_type"])


def expand_nodes(expression):
    """Expand bounded Slurm nodelists without a controller-side shell call."""
    if not expression:
        return set()
    result = set()
    for token in re.findall(r"[^,\[\]]+(?:\[[^\]]+\])?", expression):
        match = re.fullmatch(r"([^\[]+)\[([^\]]+)\]", token)
        if not match:
            result.add(token)
            continue
        prefix, ranges = match.groups()
        for item in ranges.split(","):
            bounds = item.split("-")
            if len(bounds) == 1:
                result.add(prefix + bounds[0])
            elif len(bounds) == 2 and all(b.isdigit() for b in bounds):
                start, end = map(int, bounds)
                if end < start:
                    raise CampaignError("nodelist range end is before its start")
                if end - start > 10000:
                    raise CampaignError("nodelist range exceeds 10000 nodes")
                result.update(prefix + str(i).zfill(len(bounds[0])) for i in range(start, end + 1))
            else:
                raise CampaignError("invalid nodelist expression")
    return result


def validate_storage_bytes(value):
    if "storage_bytes" in value:
        return _positive(value["storage_bytes"], "storage_bytes", 2**63 - 1)
    return None


def validate(raw, *, check_storage=True):
    if not isinstance(raw, dict) or type(raw.get("schema_version")) is not int or raw["schema_version"] != 1:
        raise CampaignError("campaign schema_version must be 1")
    value = json.loads(json.dumps(raw))
    reject_credentials(value)
    safe_id(value.get("campaign_id"), "campaign_id")
    if check_storage:
        validate_storage_bytes(value)
    bundle = value.get("bundle")
    if not isinstance(bundle, dict) or not isinstance(bundle.get("path"), str) or not bundle["path"].strip():
        raise CampaignError("bundle.path must name a local source directory")
    source = Path(bundle["path"]).expanduser().resolve()
    reject_credentials(str(source))
    if not source.is_dir():
        raise CampaignError("bundle.path must be an existing directory")
    bundle["path"] = str(source)
    exclude = bundle.setdefault("exclude", [])
    if not isinstance(exclude, list) or not all(isinstance(x, str) and x for x in exclude):
        raise CampaignError("bundle.exclude must be a list of patterns")
    tasks = value.get("tasks")
    if not isinstance(tasks, list) or not 1 <= len(tasks) <= 10000:
        raise CampaignError("tasks must contain 1 to 10000 tasks")
    seen, locks = set(), {}
    for task in tasks:
        if not isinstance(task, dict):
            raise CampaignError("each task must be an object")
        identity = safe_id(task.get("task_id"), "task_id")
        if identity in seen:
            raise CampaignError(f"duplicate task_id: {identity}")
        seen.add(identity)
        argv = task.get("argv")
        if not isinstance(argv, list) or not argv or not all(isinstance(x, str) and x and "\0" not in x for x in argv):
            raise CampaignError("task.argv must be a nonempty string argument vector")
        env = task.setdefault("env", {})
        if not isinstance(env, dict) or any(not ENV.fullmatch(k) or k.startswith("HPC_") or not isinstance(v, str) or "\0" in v for k, v in env.items()):
            raise CampaignError("task.env must map valid names to strings; HPC_ names are controller-owned")
        outputs = task.get("outputs")
        if not isinstance(outputs, list) or not outputs:
            raise CampaignError("task.outputs must declare at least one required file")
        task["outputs"] = [relative(x) for x in outputs]
        if "checkpoints" in task:
            if not isinstance(task["checkpoints"], list):
                raise CampaignError("task.checkpoints must be a list of files")
            task["checkpoints"] = [relative(x) for x in task["checkpoints"]]
        resources = task.setdefault("resources", {})
        if not isinstance(resources, dict):
            raise CampaignError("task.resources must be an object")
        for key, default, maximum, minimum in (("gpu_count", 0, 64, 0), ("cpus", 4, 1024, 1), ("memory_mb", 32768, 4194304, 1), ("walltime_seconds", 3600, 2592000, 1)):
            resources[key] = _positive(resources.get(key, default), key, maximum, minimum)
        partitions = resources.setdefault("partitions", [])
        if not isinstance(partitions, list) or not all(isinstance(p, str) and TOKEN.fullmatch(p) for p in partitions):
            raise CampaignError("resources.partitions must be a list of partition names")
        _optional(resources, "qos", TOKEN, "resources.qos must be a Slurm QOS name")
        constraint = resources.setdefault("constraint", "")
        if not isinstance(constraint, str) or (constraint and not re.fullmatch(r"[A-Za-z0-9_.-]+(?:&[A-Za-z0-9_.-]+)*", constraint)):
            raise CampaignError("constraint supports exact features joined with '&'")
        expand_nodes(_optional(resources, "nodelist", r"[A-Za-z0-9_.\[\],-]+", "nodelist must be a Slurm node list"))
        _optional(resources, "expected_gpu_uuid", TOKEN, "expected_gpu_uuid must be a device identifier")
        if "min_gpu_memory_mb" in resources:
            _neutral_gpus(resources)
        if resources["gpu_count"]:
            safe_id(task.get("model_class"), "model_class")
            if "gpu_options" in resources:
                resources["gpu_options"] = _gpu_options(resources)
            elif "min_gpu_memory_mb" not in resources:
                gpu_type = resources.get("gpu_type")
                by_constraint = resources.get("gpu_request_by_constraint", False)
                if not isinstance(by_constraint, bool):
                    raise CampaignError("gpu_request_by_constraint must be a boolean")
                _device(resources, "GPU tasks require")
                if by_constraint and gpu_type not in constraint.split("&"):
                    raise CampaignError("constraint GPU requests require the exact gpu_type feature")
            resources["gpu_memory_tolerance_mb"] = _positive(resources.get("gpu_memory_tolerance_mb", 1024), "gpu_memory_tolerance_mb", 2048, 0)
            fingerprint = hardware_class.fingerprint(resources)
            cls = task["model_class"]
            if cls in locks and locks[cls] != fingerprint:
                raise Conflict(f"model_class {cls} cannot use different hardware within a campaign")
            locks[cls] = fingerprint
        dependencies = task.setdefault("depends_on", [])
        if not isinstance(dependencies, list) or not all(isinstance(x, str) for x in dependencies):
            raise CampaignError("depends_on must be a list of task identities")
    graph = {t["task_id"]: t["depends_on"] for t in tasks}
    for dependencies in graph.values():
        for dep in set(dependencies):
            if dep not in graph:
                raise CampaignError(f"unknown dependency: {dep}")
    try:
        graphlib.TopologicalSorter(graph).prepare()
    except graphlib.CycleError:
        raise CampaignError("task dependencies contain a cycle") from None
    value["max_concurrent"] = _positive(value.get("max_concurrent", 4), "max_concurrent", 128)
    pool = value.get("work_pool", False)
    if not isinstance(pool, bool):
        raise CampaignError("work_pool must be a boolean")
    if pool and any(graph.values()):
        raise CampaignError("work_pool tasks are interchangeable and cannot use depends_on")
    value["max_attempts"] = _positive(value.get("max_attempts", 2), "max_attempts", 100 if pool else 10)
    return value


def digest(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def inventory(bundle):
    root = Path(bundle["path"])
    reject_credentials(str(root.resolve()))
    exclusions = (*BASE_EXCLUDES, *bundle.get("exclude", []))
    files, size = [], 0
    for directory, dirs, names in os.walk(root, followlinks=False):
        base = Path(directory).relative_to(root)
        def excluded(name):
            path = str(base / name)
            return (storage_scan.denied_path(path) or
                    any(fnmatch.fnmatch(name, p) or fnmatch.fnmatch(path, p) for p in exclusions))
        dirs[:] = sorted(d for d in dirs if not excluded(d))
        for name in [*dirs, *sorted(name for name in names if not excluded(name))]:
            path = Path(directory) / name
            if path.is_symlink():
                raise CampaignError(f"bundle symlinks are unsupported: {path.relative_to(root)}")
            if path.is_file():
                if path.stat().st_nlink != 1:
                    raise CampaignError("bundle files must not be hard links")
                with path.open("rb") as stream:
                    info = os.fstat(stream.fileno())
                    size += info.st_size
                    if size > MAX_BUNDLE_BYTES:
                        raise CampaignError("bundle exceeds 256 MiB; exclude model caches and large results")
                    sha = hashlib.file_digest(stream, "sha256").hexdigest()
                files.append({"path": str(path.relative_to(root)), "sha256": sha, "size": info.st_size, "mode": info.st_mode & 0o777})
    if not files:
        raise CampaignError("bundle has no files after exclusions")
    return {"sha256": digest(files), "files": files, "size_bytes": size, "exclusions": list(exclusions)}
