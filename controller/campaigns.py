"""Durable portable campaigns: stage, submit, reconcile, retry, and return files.

This module is the controller's small public interface. Scientific commands
and evaluations remain opaque. Tests replace its Slurm adapter or the Cluster access transport under it.
"""

from __future__ import annotations

import fcntl
import hashlib
import json
import os
import re
import stat
import subprocess
import threading
import time
from unicodedata import category
from collections import Counter, defaultdict
from contextlib import contextmanager
from pathlib import Path
from typing import NamedTuple
from urllib.parse import urlencode

from lib import paths
from controller import allocation, bundle_storage, campaign_contract as contract, campaign_lifecycle as lifecycle, campaign_planner as planner, campaign_store as store, catalog, events, gpu_idle, hardware_class
from controller import cluster_access, clusters, managed_assets, managed_storage, scratch_lease, storage_index, storage_placement
from controller.campaign_slurm import SlurmAdapter
from controller.cluster_access import clean_ssh_host, clean_ssh_identity

DEFAULTS = {"ssh_host": "unity", "ssh_identity": "", "manual_login": False, "account": "", "remote_root": "", "storage_locations": [], "gpu_models": [], "billing_units_per_hour": 1, "allowed_partitions": ["gpu", "gpu-preempt"],
            "managed_storage": {}, "automatic_scratch": False, "scratch_idle_seconds": 0, "asset_idle_seconds": 0, "automatic_reclaim": False,
            "cpu_partitions": ["cpu", "cpu-preempt"], "qos": "normal", "mail_user": "", "poll_seconds": 30, "catalog_max_age_seconds": 3600,
            "max_active_tasks": 32, "max_active_gpus": 32, "max_new_tasks_per_pass": 4, "max_concurrent_stagings": 3, "admission_budget_seconds": 10, "allow_preemptible": True, "sample_gpu_metrics": True, "gpu_idle_limit_seconds": gpu_idle.DEFAULT_LIMIT_SECONDS, "retry_backoff_seconds": 60, "max_fetch_attempts": 5, "storage_index": {}}
# What a cluster other than the default one starts with. Its operator names the account, the partitions, the GPU models,
# and the storage. The settings in DEFAULT_CLUSTER_ONLY use commands that only the first cluster has.
NEW_CLUSTER = {**DEFAULTS, "allowed_partitions": [], "cpu_partitions": []}
DEFAULT_CLUSTER_ONLY = ("automatic_scratch", "scratch_idle_seconds", "asset_idle_seconds", "automatic_reclaim", "storage_index")
MAX_STAGERS = 8
OBSERVE_BATCH = 200
SLOW_PASS_SECONDS = 60
PASS_END_SECONDS = 200  # one submission in progress: two remote commands of at most 90 s


class Signal:
    """Wakes the threads that wait for work. A set() between seen() and wait() is not lost."""

    def __init__(self):
        self._condition, self._count = threading.Condition(), 0

    def seen(self):
        return self._count

    def set(self):
        with self._condition:
            self._count += 1
            self._condition.notify_all()

    def wait(self, seen, seconds):
        with self._condition:
            self._condition.wait_for(lambda: self._count != seen, seconds)


upload_wanted = Signal()
pass_wanted = Signal()
_lanes = {}
_lanes_lock = threading.Lock()  # Never held with campaigns.lock. It covers only the start and the stop of threads.


def _scratch_defaults(value):
    if not value["automatic_scratch"]:
        return
    if isinstance(value["storage_index"], dict):
        value["storage_index"] = {"reclaim_grace_hours": 0, **value["storage_index"]}
    managed = value["managed_storage"]
    if managed and isinstance(managed, dict) and isinstance(managed.get("drive", {}), dict):
        value["managed_storage"] = {**managed, "drive": {"retention_seconds": 0, **managed.get("drive", {})}}


def settings():
    """The settings of this thread's cluster. The environment and the telemetry settings belong to the default cluster."""
    cluster = clusters.current()
    out = dict(NEW_CLUSTER if cluster else DEFAULTS)
    try:
        saved = json.loads((clusters.directory() / "backend.json").read_text())
        out.update({key: val for key, val in saved.items() if key in DEFAULTS})
    except (OSError, ValueError):
        pass
    if cluster:
        out["ssh_host"] = cluster
        return out
    try:
        telemetry = json.loads((paths.controller_dir() / "telemetry.json").read_text())
    except (OSError, ValueError):
        telemetry = {}
    out["ssh_host"] = out["ssh_host"] or telemetry.get("ssh_host", "unity")
    out["ssh_identity"] = out["ssh_identity"] or telemetry.get("ssh_identity", "")
    out["account"] = os.environ.get("UNITY_ACCOUNT", out["account"])
    out["remote_root"] = os.environ.get("UNITY_CONTROLLER_REMOTE_ROOT", out["remote_root"])
    _scratch_defaults(out)
    return out


def configure(changes, cluster=None):
    """Change the settings of one cluster. The first settings of a cluster add it, and its lane starts at once."""
    if cluster is not None:
        if cluster in clusters.names():
            cluster = clusters.find(cluster)
        elif not isinstance(changes, dict) or not changes.get("account"):
            raise contract.CampaignError(f"cluster {cluster!r} is not configured; its first settings need an account")
        else:
            cluster = clean_ssh_host(cluster)
    with clusters.lane(cluster), lock():
        value = _configure(changes)
    with _lanes_lock:
        if _lanes and cluster not in _lanes:
            _start_lane(cluster)
    return value


def update_storage_policy(changes):
    from controller import storage_policy
    with lock():
        value = settings()
        storage_policy.update(value, changes)
        return storage_policy.read(_configure(value))


def _configure(changes):
    if not isinstance(changes, dict) or changes.keys() - DEFAULTS.keys():
        raise contract.CampaignError("unknown backend setting")
    value = {**settings(), **changes}
    _scratch_defaults(value)
    for key in ("scratch_idle_seconds", "asset_idle_seconds"):
        contract._positive(value[key], key, 2**31 - 1, 0)
    value["ssh_host"] = clean_ssh_host(value["ssh_host"])
    value["ssh_identity"] = clean_ssh_identity(value["ssh_identity"])
    cluster = clusters.current()
    if cluster and value["ssh_host"] != cluster or not cluster and value["ssh_host"] in clusters.others():
        raise contract.CampaignError("ssh_host is the name of the cluster, and each cluster has one name")
    recipient = value["mail_user"]
    if not isinstance(recipient, str) or (recipient and (
            len(recipient) > 254 or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._%+-]*@[A-Za-z0-9](?:[A-Za-z0-9.-]*[A-Za-z0-9])?", recipient))):
        raise contract.CampaignError("mail_user must be one email address or an empty string to disable notifications")
    for key in ("account", "qos"):
        if value[key] and not contract.TOKEN.fullmatch(value[key]):
            raise contract.CampaignError(f"{key} must be a Slurm identifier")
    root = value["remote_root"]
    contract.reject_credentials(root)
    if root and (not isinstance(root, str) or not re.fullmatch(r"/[A-Za-z0-9_./-]+", root) or ".." in Path(root).parts or root == "/"):
        raise contract.CampaignError("remote_root must be an absolute directory without whitespace or parent traversal")
    storage_placement.parse_locations(value["storage_locations"])
    managed = managed_storage.parse(value["managed_storage"])
    try:
        index = storage_index.parse(value["storage_index"])
    except ValueError as exc:
        raise contract.CampaignError(str(exc)) from exc
    if managed and (value["storage_locations"] or index["auto_reclaim"]):
        raise contract.CampaignError("managed_storage requires empty storage_locations and disabled auto_reclaim")
    if value["gpu_models"] != [] or cluster:
        value["gpu_models"] = contract.gpu_models(value["gpu_models"], "gpu_models")
    for key in ("allowed_partitions", "cpu_partitions"):
        if (not isinstance(value[key], list) or not value[key] and key == "allowed_partitions"
                or not all(isinstance(p, str) and contract.TOKEN.fullmatch(p) for p in value[key])):
            raise contract.CampaignError(f"{key} must contain partition names")
    if cluster:
        _check_new_cluster(cluster, value)
    for key, minimum, maximum in (("poll_seconds", 15, 3600), ("catalog_max_age_seconds", 60, 86400), ("max_active_tasks", 1, 128), ("max_active_gpus", 1, 128), ("max_new_tasks_per_pass", 1, 128), ("max_concurrent_stagings", 1, MAX_STAGERS), ("admission_budget_seconds", 1, 300), ("retry_backoff_seconds", 1, 86400), ("max_fetch_attempts", 1, 100), ("gpu_idle_limit_seconds", 0, 86400), ("billing_units_per_hour", 1, 10**6)):
        contract._positive(value[key], key, maximum, minimum)
    for key in ("allow_preemptible", "sample_gpu_metrics", "automatic_scratch", "automatic_reclaim", "manual_login"):
        if not isinstance(value[key], bool):
            raise contract.CampaignError(f"{key} must be boolean")
    scratch_lease.configure(value, settings())
    with settings_lock():
        _check_quota_pools(cluster, value)
        _check_asset_directories(cluster, value)
        _check_cpu_types(cluster, value)
        paths.write_json(clusters.directory() / "backend.json", value)
    value.pop("_lease", None)
    return value


@contextmanager
def settings_lock():
    """One check and write of the settings of any cluster at a time, because a check reads all clusters.
    Take it after campaigns.lock. It is short and local: no network inside."""
    directory = paths.controller_dir() / "locks"
    directory.mkdir(parents=True, exist_ok=True)
    with (directory / "settings.lock").open("a+b") as handle:
        fcntl.flock(handle, fcntl.LOCK_EX)
        yield


def _check_new_cluster(cluster, value):
    """The rules for each cluster other than the default one. Two clusters can share a file system, so the name of
    the cluster is in each workspace path."""
    changed = [key for key in DEFAULT_CLUSTER_ONLY if value[key] != DEFAULTS[key]]
    if changed:
        raise contract.CampaignError(f"only the default cluster supports {', '.join(changed)}")
    workspace = cluster + "-controller-workspace"
    managed = value["managed_storage"]
    roots = [value["remote_root"], *(location["path"] for location in (*value["storage_locations"], *filter(None, [managed.get("scratch")])))]
    if any(root and workspace not in Path(root).parts for root in roots):
        raise contract.CampaignError(f"each storage path of cluster {cluster!r} must be in a directory with the name {workspace}")


def _check_quota_pools(cluster, value):
    """The same pool name on two clusters means one shared quota, whose reservations are counted together."""
    def anchors(value):
        managed = value["managed_storage"]
        locations = [*value["storage_locations"], *(managed[role] for role in ("scratch", "home", "pi") if role in managed)]
        return {location["quota_pool"]: location["quota_anchor"] for location in locations}
    mine = anchors(value)
    for other in {None, *clusters.others()} - {cluster}:
        with clusters.lane(other):
            for pool, anchor in anchors(settings()).items():
                if mine.get(pool, anchor) != anchor:
                    raise contract.CampaignError(f"another cluster uses the name {pool!r} for a different quota_pool")


def _check_asset_directories(cluster, value):
    """Only the default cluster removes assets by itself, so no other cluster may use one of its asset directories."""
    def roots(value, roles):
        managed = value["managed_storage"]
        return {managed[role]["path"] for role in roles if isinstance(managed.get(role), dict)}
    if cluster:
        with clusters.lane():
            shared = roots(value, ("scratch", "pi")) & roots(settings(), ("home", "pi"))
    else:
        mine, shared = roots(value, ("home", "pi")), set()
        for other in clusters.others():
            with clusters.lane(other):
                shared |= mine & roots(settings(), ("scratch", "pi"))
    if shared:
        raise contract.CampaignError("another cluster cannot use an asset directory of the default cluster, because "
                                     "the default cluster removes assets there by itself")


def _check_cpu_types(cluster, value):
    """The same file cannot be a program for two CPU types on two clusters."""
    types = {entry["sha256"]: entry["cpu_type"] for entry in value["managed_storage"].get("assets", {}).values()
             if isinstance(entry, dict) and "cpu_type" in entry}
    for other in {None, *clusters.others()} - {cluster}:
        with clusters.lane(other):
            for name, entry in settings()["managed_storage"].get("assets", {}).items():
                mine = types.get(entry.get("sha256"))
                if mine and entry.get("cpu_type", mine) != mine:
                    raise contract.Conflict(f"managed asset {name} is a program for {entry['cpu_type']} CPUs on cluster "
                                            f"{other or settings()['ssh_host']!r}")


def slurm_adapter(campaign=None, live=None):
    """The Slurm adapter for one campaign now: the campaign's frozen backend (alias,
    identity, account, remote root) with current mail and GPU idle policies. Without a
    campaign: the current backend settings, for the catalog refresh."""
    live = settings() if live is None else live
    if campaign is None:
        return SlurmAdapter(live)
    return SlurmAdapter({**campaign["spec"]["backend"], "mail_user": live["mail_user"],
                         "gpu_idle_limit_seconds": live["gpu_idle_limit_seconds"]})


def probe(adapter=None):
    value = settings()
    if not value["account"]:
        raise contract.CampaignError("configure backend.account before probing")
    return catalog.refresh(adapter or slurm_adapter(live=value))


def _requested_lane(declaration):
    """The lane of the cluster that a declaration names, else the lane of the default cluster."""
    named = isinstance(declaration, dict) and "cluster" in declaration
    return clusters.lane(clusters.find(declaration["cluster"]) if named else None)


def _shared_drive():
    """The Drive for the results of a cluster without managed storage: the one of the default cluster, or {}.
    The controller sends the results itself, so it needs its own rclone remote, and the cluster needs no credential."""
    if not clusters.current():
        return {}
    with clusters.lane():
        drive = managed_storage.parse(settings()["managed_storage"]).get("drive", {})
    return {"drive": drive} if drive.get("rclone_remote") else {}


def _managed(backend):
    """The managed storage of this thread's cluster, with the Drive that all clusters share, or {}."""
    managed = managed_storage.parse(backend["managed_storage"])
    return {**managed, **_shared_drive()} if managed else {}


def plan(raw):
    with _requested_lane(raw):
        backend = settings()
        planned = planner.plan(raw, backend)
        managed = _managed(backend)
        planned["result_storage"] = managed_storage.destination(managed or _shared_drive(), raw)
        if managed:
            specification = contract.validate(raw)
            _, _, assets = managed_storage.declaration(managed, specification, planned["bundle"]["size_bytes"])
            managed_assets.require_task_cpu_types(assets, specification["tasks"], catalog.load(), backend)
            planned["assets"] = managed_assets.public(assets)
        else:
            managed_assets.reject_unmanaged(raw)
        return planned


@contextmanager
def lock():
    """One acceptance, cancellation, Worker pass, or change of the settings at a time for this thread's cluster."""
    directory = clusters.directory() / "locks"
    directory.mkdir(parents=True, exist_ok=True)
    with (directory / "campaigns.lock").open("a+b") as handle:
        fcntl.flock(handle, fcntl.LOCK_EX)
        yield


def create(raw):
    specification = contract.validate(raw, check_storage=False)
    bundle = contract.inventory(specification["bundle"])
    if specification["bundle"].get("sha256") and specification["bundle"]["sha256"] != bundle["sha256"]:
        raise contract.Conflict("bundle digest does not match declaration")
    request_hash = contract.digest({"spec": specification, "source_sha256": bundle["sha256"]})
    identity = specification["campaign_id"]
    try:
        accepted = store.read(identity)
    except FileNotFoundError:
        pass
    else:
        if accepted["request_hash"] != request_hash:
            raise contract.Conflict("campaign_id already identifies a different declaration or source")
        accepted["idempotent"] = True
        return accepted
    with _requested_lane(specification):
        try:
            return _accept(specification, bundle, request_hash)
        except managed_assets.MissingUnity as missing:
            from controller import asset_store
            try:
                asset_store.restore(missing.names, specification["asset_sha256"])
            except (ValueError, OSError, RuntimeError, subprocess.SubprocessError) as error:
                raise contract.Unavailable(str(missing)) from error
            return _accept(specification, bundle, request_hash)


def _still_fits(measured):
    """Compare the free bytes that acceptance measured with the reservations now. Another cluster can share
    the pool and accept during the slow measurement. Local only: it reads the journal and the import claims."""
    from controller import asset_store
    if measured:
        reserved = asset_store.reservations()
        for check in measured:
            failure = check(reserved)
            if failure:
                raise contract.Unavailable(failure)


def _already_accepted(identity, request_hash, hardware):
    """True when the journal has this campaign. A different one with its name, or a Model class that is locked to
    other hardware or to another cluster, is a conflict."""
    existing, locked = store.prior_acceptance(identity, [model_class for model_class, _ in hardware])
    if existing is not None:
        if existing != request_hash:
            raise contract.Conflict("campaign_id already identifies a different declaration or source")
        return True
    conflict = hardware_class.conflicting_class(hardware, locked)
    if conflict is not None:
        raise contract.Conflict(f"model_class {conflict} is locked to different hardware; use an explicit new scientific regime")
    return False


def _accept(specification, bundle, request_hash):
    identity = specification["campaign_id"]
    with lock():
        hardware = hardware_class.class_locks(specification["tasks"], clusters.current())
        already = _already_accepted(identity, request_hash, hardware)
        if not already:
            live = settings()
            planner.fit_to_cluster(specification, live)
            backend = live.copy()
            automatic = backend.pop("automatic_scratch")
            for key in ("scratch_idle_seconds", "asset_idle_seconds", "automatic_reclaim", "gpu_models", "billing_units_per_hour"):
                backend.pop(key)
            locations = storage_placement.parse_locations(backend.pop("storage_locations"))
            managed = _managed(backend)
            backend.pop("managed_storage")
            backend.pop("storage_index", None)
            shared = {} if managed else _shared_drive()
            destination = managed_storage.destination(managed or shared, specification)
            if not managed:
                managed_assets.reject_unmanaged(specification)
                if destination == "gdrive":
                    backend.update(shared)
            if not backend["account"]:
                raise contract.CampaignError("configure controller backend account before accepting campaigns")
            budget = contract.validate_storage_bytes(specification)
            measured = []
            if managed:
                if locations:
                    raise contract.CampaignError("managed_storage requires empty storage_locations")
                scratch_bytes, result_bytes, assets = managed_storage.declaration(managed, specification, bundle["size_bytes"])
                managed_assets.require_task_cpu_types(assets, specification["tasks"], catalog.load(), backend)
                command = slurm_adapter(live=backend).command
                managed_assets.require_unity(command, assets)
                if automatic:
                    managed["scratch"] = scratch_lease.ensure(live, command)
                scratch = managed["scratch"]
                local = [a for a in assets if "unity_root" not in a]
                hits = managed_assets.verified_cache(command, scratch["path"], local) if scratch["eligible"] else set()
                for asset in local:
                    if asset["sha256"] in hits:
                        asset["cache_hit"] = True
                from controller import asset_store
                placement = managed_storage.select(
                    managed, scratch_bytes, result_bytes, assets, asset_store.reservations(),
                    store.active_assets(scratch), command,
                    walltime_seconds=max(task["resources"]["walltime_seconds"] for task in specification["tasks"]),
                    measured=measured,
                )
                placement["result_storage"] = destination
                backend.update(remote_root=scratch["path"], quota_anchor=scratch["quota_anchor"],
                               quota_pool=scratch["quota_pool"], managed_storage=placement, assets=assets)
            elif locations:
                if budget is None or budget < bundle["size_bytes"]:
                    raise contract.CampaignError(f"storage_bytes must be declared and cover the {bundle['size_bytes']}-byte bundle")
                location = storage_placement.select(locations, budget, store.storage_reservations(),
                                                    slurm_adapter(live=backend).command, measured)
                backend.update(remote_root=location.path, quota_anchor=location.quota_anchor, quota_pool=location.quota_pool)
            elif not backend["remote_root"]:
                raise contract.CampaignError("configure controller backend remote_root or storage_locations before accepting campaigns")
            with bundle_storage.lock():
                # The checks above can be slow, and another cluster can accept in the meantime.
                _already_accepted(identity, request_hash, hardware)
                _still_fits(measured)
                bundle_storage.publish(specification["bundle"], bundle)
                specification["bundle_manifest"] = bundle
                specification["backend"] = backend
                store.accept(identity, specification, request_hash, hardware,
                             {"source_sha256": bundle["sha256"], "task_count": len(specification["tasks"])}, bundle_published=True)
            upload_wanted.set()
    value = store.read(identity)
    value["idempotent"] = already
    return value


def _fit_allocation(task, placement, observed, limits, free):
    """The task and its placement as they fit into the free hours, and the hours that they reserve, or None."""
    resources = task["spec"]["resources"]
    # A task gets a shorter limit only once. An attempt from before version 0.38.1 has no record.
    declared_only = task.get("shortened") or task["observation"] and lifecycle.ran_out_of_shorter_limit(task, task["observation"])
    fitted = allocation.fit(resources, placement["selected_partitions"], observed, limits, free,
                            lambda: [] if declared_only else store.run_seconds(task["spec"].get("model_class")))
    if fitted is None:
        return None
    partitions, seconds, hours = fitted
    spec = {**task["spec"], "resources": {**resources, "walltime_seconds": seconds}}
    return {**task, "spec": spec}, {**placement, "selected_partitions": partitions}, hours


def _intent(campaign, task, placement=None):
    """The intent also records the time limit and the partitions that the job requests."""
    attempt = task["attempt"] + 1
    digest = hashlib.sha256(f"{campaign['id']}/{task['task_id']}/{attempt}".encode()).hexdigest()[:20]
    name = f"{campaign['id'][:64]}-{task['task_id'][:10]}-{digest}"
    step = lifecycle.intent(attempt, name)
    granted = placement and {"walltime_seconds": allocation.minutes(task["spec"]["resources"]["walltime_seconds"]),
                             "partitions": placement["selected_partitions"]}
    store.record_intent(campaign["id"], task["task_id"], step, granted)
    return {**task, "attempt": attempt, "job_name": name, "state": step.state, "job_id": None,
            "observation": None, "eligible_at": 0.0, "granted": granted}


def _file_receipts(campaign, task, local, names, *, allow_empty=False):
    """Receipts for the safe retrieved files among names, and the names without one.
    Controller diagnostics may be empty; declared outputs may not."""
    root, receipts, missing = local.resolve(), [], []
    for name in names:
        path = local / name
        try:
            info = path.lstat()
        except (OSError, ValueError):
            info = None
        if (info is None or not stat.S_ISREG(info.st_mode) or not path.resolve().is_relative_to(root)
                or not allow_empty and info.st_size == 0):
            missing.append(name)
            continue
        with path.open("rb") as stream:
            digest = hashlib.file_digest(stream, "sha256").hexdigest()
        query = urlencode({"task_id": task["task_id"], "path": name})
        receipts.append({"path": name, "sha256": digest, "size_bytes": info.st_size,
                         "download_url": f"/api/v1/campaigns/{campaign['id']}/artifacts?{query}", "local_path": str(path)})
    return receipts, missing


def record_controller_artifacts(campaign, task):
    """Retain the retrieved evidence of known attempts, without making logs required outputs or promoting
    scientific completion. Returns the receipts, so delivery records the same ones without hashing again."""
    names = set()
    for attempt in [a for a in campaign.get("attempts", []) if a["task_id"] == task["task_id"]] + [task]:
        number = attempt.get("attempt", 0)
        if isinstance(number, int) and 0 < number <= task["attempt"]:
            names.update((hardware_class.hardware_evidence(number), hardware_class.gpu_samples(number), gpu_idle.evidence(number)))
        if attempt.get("job_name"):
            names.update(attempt["job_name"] + "." + suffix for suffix in ("out", "err"))
    local = store.root(campaign["id"]) / "results" / task["task_id"]
    diagnostics = _file_receipts(campaign, task, local, sorted(names), allow_empty=True)[0]
    if diagnostics:
        store.record_diagnostics(campaign["id"], task["task_id"], diagnostics)
    return diagnostics


def _collect(campaign, task, adapter, successful, archive=None):
    local = store.root(campaign["id"]) / "results" / task["task_id"] if archive else adapter.collect(campaign, task)
    diagnostics = record_controller_artifacts(campaign, task)
    if not successful and any(receipt["path"] == gpu_idle.evidence(task["attempt"]) for receipt in diagnostics):
        raise contract.Conflict(gpu_idle.REASON)
    spec = task["spec"]
    hardware_path = local / hardware_class.hardware_evidence(task["attempt"])
    if not hardware_path.is_file():
        raise contract.Conflict("job ended without hardware attestation; outputs cannot be marked complete")
    hardware = json.loads(hardware_path.read_text())
    problem = hardware_class.attestation_problem(spec["resources"], task["task_id"], task["attempt"], hardware)
    if problem:
        raise contract.Conflict(problem)
    if spec["resources"]["gpu_count"] and "gpu_options" not in spec["resources"]:
        store.bind_observed(spec["model_class"], hardware_class.observed(hardware["gpus"]))
    names = spec["outputs"]
    if archive:
        expected = {item["path"]: item["sha256"] for item in archive["manifest"]}
        names = [name for name in names if name in expected]
    policy = campaign["spec"]["backend"].get("managed_storage", {})
    if archive and policy.get("result_storage") == "gdrive":
        artifacts = []
        missing = dict.fromkeys(names)
        for item in archive["manifest"]:
            name = item["path"]
            if name in missing and item["size_bytes"]:
                query = urlencode({"task_id": task["task_id"], "path": name, "attempt": task["attempt"]})
                artifacts.append({"path": name, "size_bytes": item["size_bytes"], "sha256": item["sha256"],
                                  "download_url": f"/api/v1/campaigns/{campaign['id']}/artifacts?{query}"})
                del missing[name]
        missing = list(missing)
    else:
        if archive and policy.get("result_storage") == "local":
            from controller import result_archive
            local = result_archive._local(archive)
        artifacts, missing = _file_receipts(campaign, task, local, names)
    if archive:
        missing.extend(name for name in spec["outputs"] if name not in expected)
        if any(expected[item["path"]] != item["sha256"] for item in artifacts):
            raise contract.Conflict("local result differs from the verified snapshot")
    metadata = {"files": artifacts, "controller_files": diagnostics,
                "missing": missing, "hardware": hardware, "attempt": task["attempt"], "job_id": task["job_id"]}
    if artifacts and "drive" in campaign["spec"]["backend"]:
        # Before the task completes, so a restart in between cannot lose the upload.
        store.request_archive(campaign["id"], task["task_id"], task["attempt"], state="local", manifest=[
            {**{key: item[key] for key in ("path", "size_bytes", "sha256")}, "cluster": clusters.current()} for item in artifacts])
    step = lifecycle.delivered(metadata, successful=successful)
    store.record_transition(campaign["id"], task["task_id"], step.state, **step.fields)


def _campaign_failed(identity, step, exc):
    """One campaign's step raised: show it on the campaign and in events.jsonl; the pass goes on.
    When the journal cannot record it, the exception ends the pass."""
    detail = str(exc) or type(exc).__name__
    line = f"{identity}: {step}: {detail}"
    try:
        changed = store.record_campaign_error(identity, step, detail)
    except Exception:
        events.record("campaign-error", line, ok=False, campaign_id=identity)
        raise
    if changed:
        events.record("campaign-error", line, ok=False, campaign_id=identity)


def _resolved(campaign, step):
    """The step succeeded for this campaign: clear the error it recorded, and no other."""
    error = campaign.get("error")
    if store.error_step(error) == step:
        store.clear_campaign_error(campaign["id"], error)
        campaign["error"] = None


class _Look(NamedTuple):
    """What one Slurm query said about an attempt, and the task record that the query was for."""
    task: tuple
    observation: dict | Exception | None


def _identity(task):
    return task["state"], task["job_name"], task["job_id"]


def _slurm_ended(task, backend):
    """Once Slurm has ended a managed attempt, archive retries must outlive sacct history."""
    return (backend.get("managed_storage") and task["state"] == lifecycle.FETCHING
            and (task.get("observation") or {}).get("state") in lifecycle.SLURM_TERMINAL)


def _ask(slurm, tasks):
    """What Slurm reports for these tasks, by job name. A value can be an exception. When a query
    fails, halves of it find the attempts that cause that, so they do not hold back the others.
    When both halves fail, Slurm itself does not answer, and the search ends."""
    def query(part):
        try:
            return slurm.observe({"created_at": min(task["attempt_created_at"] for task in part)}, part)
        except Exception as exc:
            return exc

    found, answer = {}, query(tasks)
    while isinstance(answer, Exception) and len(tasks) > 1:
        halves = tasks[:len(tasks) // 2], tasks[len(tasks) // 2:]
        answers = [query(half) for half in halves]
        good = [value for value in answers if not isinstance(value, Exception)]
        for value in good:
            found.update(value)
        if len(good) == 2:
            return found
        if not good:
            break
        tasks, answer = next((half, value) for half, value in zip(halves, answers) if isinstance(value, Exception))
    return {**found, **(dict.fromkeys((task["job_name"] for task in tasks), answer) if isinstance(answer, Exception) else answer)}


def _look(identity, adapter):
    """Ask Slurm about every active attempt, with one query for each cluster access. This runs before
    the campaign lock is taken, so a slow scheduler holds back no acceptance or cancel. _reconcile
    uses an answer only while the task record is the one that the query was for."""
    groups, looks, live = {}, {}, settings()
    for task in store.tasks_in_states(lifecycle.ACTIVE):
        backend = task["campaign_backend"]
        if task["job_name"] and identity in (None, task["campaign_id"]) and not _slurm_ended(task, backend):
            groups.setdefault((backend.get("ssh_host"), backend.get("ssh_identity")), []).append(task)
    for tasks in groups.values():
        for start in range(0, len(tasks), OBSERVE_BATCH):
            batch = tasks[start:start + OBSERVE_BATCH]
            try:
                slurm = adapter or slurm_adapter({"spec": {"backend": batch[0]["campaign_backend"]}}, live)
                found = _ask(slurm, batch)
            except Exception as exc:
                found = dict.fromkeys((task["job_name"] for task in batch), exc)
            for task in batch:
                looks[task["campaign_id"], task["task_id"]] = _Look(_identity(task), found.get(task["job_name"]))
    return looks


def _reconcile(campaign, looks, adapter, clock):
    """Record what Slurm reported. A failure for one task ends in the campaign error after its siblings advanced."""
    backend = campaign["spec"]["backend"]
    cancelling = campaign["state"] == lifecycle.CANCELLING
    pool = bool(campaign["spec"].get("work_pool"))
    active = [t for t in campaign["tasks"] if t["state"] in lifecycle.ACTIVE and t.get("job_name")]
    failure = None
    if active:
        withdrawn = Counter(a["task_id"] for a in campaign["attempts"] if a["state"] == lifecycle.CANCELLED and not a["job_id"])
        decisions = []
        for task in active:
            if _slurm_ended(task, backend):
                raw = task["observation"]
            else:
                look = looks.get((campaign["id"], task["task_id"]))
                if look is None or look.task != _identity(task):
                    continue
                raw = look.observation
            if isinstance(raw, cluster_access.LoginClosed):
                continue  # No error: the task waits for the login.
            if isinstance(raw, Exception):
                failure = failure or raw
                continue
            if raw:
                task["job_id"] = raw["job_id"]
            decisions.append((task, lifecycle.observed(task, raw, cancelling=cancelling,
                                                       max_attempts=campaign["spec"]["max_attempts"] + withdrawn[task["task_id"]],
                                                       now=clock.wall(), pool=pool)))
        ending = [task["job_id"] for task, decision in decisions if decision.effect == lifecycle.CANCEL_JOB]
        late = [task for task, decision in decisions if decision.effect == lifecycle.WITHDRAW]
        if late:
            try:
                answers = adapter.withdraw(campaign, late)
            except cluster_access.LoginClosed:
                answers, late = {}, []
            except Exception as exc:
                answers = dict.fromkeys((task["job_name"] for task in late), lifecycle.uncertain_receipt(str(exc)))
            for task in late:
                step = lifecycle.withdrawn(answers[task["job_name"]], cancelling=cancelling, now=clock.wall())
                store.record_transition(campaign["id"], task["task_id"], step.state, **step.fields)
        if ending:
            try:
                adapter.cancel(ending)
            except Exception as exc:
                failure = failure or (None if isinstance(exc, cluster_access.LoginClosed) else exc)
                decisions = [(task, decision) for task, decision in decisions if decision.effect != lifecycle.CANCEL_JOB]
        for task, decision in decisions:
            if decision.step:
                store.record_transition(campaign["id"], task["task_id"], decision.step.state, **decision.step.fields)
            if decision.effect not in (lifecycle.SALVAGE, lifecycle.RETRIEVE):
                continue
            observation = decision.step.fields["observation"]
            archive = None
            if backend.get("managed_storage"):
                archive = store.request_archive(campaign["id"], task["task_id"], task["attempt"])
                if archive["state"] in ("pending", "staged", "protected"):
                    continue
            if decision.effect == lifecycle.SALVAGE:
                diagnostics = []
                try:
                    if not backend.get("managed_storage"):
                        adapter.collect(campaign, task)
                    diagnostics = record_controller_artifacts(campaign, task)
                except cluster_access.LoginClosed:
                    continue  # The task stays in fetching, and the next pass after the login opens repeats it.
                except Exception:
                    pass
                idle = any(receipt["path"] == gpu_idle.evidence(task["attempt"]) for receipt in diagnostics)
                step = lifecycle.salvaged(task, observation, cancelling=cancelling, failure_reason=gpu_idle.REASON if idle else None,
                                          retry_backoff_seconds=backend["retry_backoff_seconds"], now=clock.wall(), pool=pool)
            else:
                try:
                    _collect(campaign, task, adapter, lifecycle.scheduler_succeeded(observation), archive)
                    continue
                except cluster_access.LoginClosed:
                    continue  # No fetch attempt is used.
                except Exception as exc:
                    step = lifecycle.undelivered(observation, str(exc), conflict=isinstance(exc, contract.Conflict),
                                                 max_fetch_attempts=backend["max_fetch_attempts"],
                                                 retry_backoff_seconds=backend["retry_backoff_seconds"], now=clock.wall())
            store.record_transition(campaign["id"], task["task_id"], step.state, **step.fields)
    if cancelling:
        for task in campaign["tasks"]:
            step = lifecycle.cancel_request(task)
            if step:
                store.record_transition(campaign["id"], task["task_id"], step.state, **step.fields)
    if failure:
        raise failure


class Clock:
    """The Worker's time source. wall(): epoch seconds, for times that are stored or
    compared with stored times. monotonic(): seconds for durations inside this process."""

    def wall(self):
        return time.time()

    def monotonic(self):
        return time.monotonic()


def _demand(resources):
    """What one task adds to the admission totals: one task on one node, its CPUs, and its GPUs."""
    return {"tasks": 1, "node": 1, "cpu": resources["cpus"], "gres/gpu": resources["gpu_count"]}


def _active_totals():
    """The demand of the tasks whose Slurm job has not ended, counted once for an admission pass, by the QOS each task
    runs under: its resources.qos, else its own campaign's frozen default QOS."""
    totals = defaultdict(Counter)
    for task in store.tasks_in_states(lifecycle.IN_SLURM):
        resources = task["spec"]["resources"]
        totals[planner.qos_for(resources, task["campaign_backend"])].update(_demand(resources))
    return totals


def tick(identity=None, adapter=None, clock=None, stop=None):
    """One restart-safe pass. Tests supply an adapter and a clock, never SSH or Slurm.
    After stop is set, the pass submits nothing more. A refusal ends the submissions of the campaign
    under that QOS in this pass.
    A failure while handling one campaign is recorded on that campaign; the pass goes on."""
    clock = Clock() if clock is None else clock
    looks = _look(identity, adapter)
    with lock():
        locked = clock.monotonic()
        controller_limits = settings()
        identities = [identity] if identity else store.identities_excluding(lifecycle.CAMPAIGN_TERMINAL)
        reconciled = []
        for campaign_id in identities:
            try:
                campaign = store.worker_read(campaign_id, attempt_identities=True)
                _reconcile(campaign, looks, adapter or slurm_adapter(campaign, controller_limits), clock)
                state = store.roll_up(campaign_id) or campaign["state"]
                _resolved(campaign, "reconcile")
            except Exception as exc:
                _campaign_failed(campaign_id, "reconcile", exc)
            else:
                if state not in lifecycle.CAMPAIGN_TERMINAL:
                    reconciled.append(campaign_id)
        admission_started = clock.monotonic()
        admission_attempts = admission_progress = 0
        deferred_eligible = False
        active = _active_totals()
        observed = planner.UNREAD
        for campaign_id in reconciled:
            if deferred_eligible:
                break
            try:
                campaign = store.worker_read(campaign_id)
                backend = campaign["spec"]["backend"]
                slurm = adapter or slurm_adapter(campaign, controller_limits)
                states = {t["task_id"]: t["state"] for t in campaign["tasks"]}
                running = sum(t["state"] in lifecycle.IN_SLURM for t in campaign["tasks"])
                refused = set()
                cancelling = campaign["state"] == lifecycle.CANCELLING
                for task in campaign["tasks"]:
                    decision = lifecycle.admission(task, states, cancelling=cancelling, now=clock.wall())
                    if decision.step:
                        store.record_transition(campaign["id"], task["task_id"], decision.step.state, **decision.step.fields)
                        continue
                    if decision.effect != lifecycle.ADMIT:
                        continue
                    if not campaign["staged"]:
                        break
                    overall = sum(active.values(), Counter())
                    if running >= campaign["spec"]["max_concurrent"] or overall["tasks"] >= controller_limits["max_active_tasks"]:
                        break
                    requested = _demand(task["spec"]["resources"])
                    if overall["gres/gpu"] + requested["gres/gpu"] > controller_limits["max_active_gpus"]:
                        continue
                    over_budget = stop is not None and stop.is_set() or clock.monotonic() - admission_started >= controller_limits["admission_budget_seconds"]
                    try:
                        if observed is planner.UNREAD:
                            observed = catalog.load()
                            free_hours = allocation.free_hours(observed, controller_limits, store.attempts_for_hours)
                        placement = planner.select(task["spec"]["resources"], backend, observed, now=clock.wall())
                    except Exception as exc:
                        _campaign_failed(campaign_id, "placement", exc)
                        break
                    _resolved(campaign, "placement")
                    if placement["warnings"] or not placement["selected_partitions"]:
                        store.record_task_error(campaign["id"], task["task_id"], "; ".join(placement["warnings"]) or "no eligible exact hardware partition; refresh backend probe")
                        continue
                    def exceeds(limits, jobs, tres, used):
                        """A Slurm policy's job limits cap the task count; its TRES limits cap CPUs, nodes, and GPUs."""
                        ceilings = [("tasks", limits.get(key)) for key in jobs] + [*planner.tres_limits(limits.get(tres)).items()]
                        return any(ceiling is not None and used[key] + requested[key] > ceiling for key, ceiling in ceilings)
                    if (placement["qos"] in refused
                            or exceeds(placement["qos_limits"], ("max_submit_jobs", "max_jobs"), "max_tres_per_user", active[placement["qos"]])
                            or exceeds(placement["account_limits"], ("max_submit_jobs", "max_jobs", "grp_submit_jobs", "grp_jobs"), "grp_tres", overall)):
                        continue
                    hours = 0
                    if free_hours is not None:
                        fitted = _fit_allocation(task, placement, observed, controller_limits, free_hours)
                        if fitted is None:
                            store.record_task_error(campaign["id"], task["task_id"], allocation.held(
                                task["spec"]["resources"], placement["selected_partitions"], observed, controller_limits, free_hours))
                            continue
                        task, placement, hours = fitted
                    if admission_attempts >= controller_limits["max_new_tasks_per_pass"] or over_budget:
                        deferred_eligible = True
                        break
                    if backend.get("managed_storage"):
                        try:
                            managed_storage.refresh_lease(backend, settings()["managed_storage"], clock.wall(),
                                                          task["spec"]["resources"]["walltime_seconds"])
                        except contract.CampaignError as exc:
                            _campaign_failed(campaign_id, "scratch_lease", exc)
                            break
                        _resolved(campaign, "scratch_lease")
                    task = _intent(campaign, task, placement)
                    if free_hours is not None:
                        # The hours stay used unless Slurm proves that it made no job.
                        free_hours -= hours
                    admission_attempts += 1
                    try:
                        receipt = slurm.submit(campaign, task, placement)
                    except Exception as exc:
                        receipt = lifecycle.uncertain_receipt(str(exc))
                    step = lifecycle.submitted(receipt, now=clock.wall(), retry_backoff_seconds=backend["retry_backoff_seconds"])
                    store.record_submission(campaign["id"], task["task_id"], task["attempt"], receipt, step)
                    if step.state == lifecycle.WAITING:
                        refused.add(placement["qos"])
                    if free_hours is not None and step.state in (lifecycle.WAITING, lifecycle.REJECTED):
                        free_hours += hours
                    if step.state in lifecycle.ACTIVE:
                        admission_progress += 1
                        running += 1
                        active[placement["qos"]].update(requested)
                store.roll_up(campaign["id"])
                _resolved(campaign, "admission")
            except Exception as exc:
                _campaign_failed(campaign_id, "admission", exc)
                active = _active_totals()
        return {"locked_seconds": round(clock.monotonic() - locked, 3), "admission_attempts": admission_attempts, "admission_progress": admission_progress,
                "admission_seconds": round(clock.monotonic() - admission_started, 3),
                "deferred_eligible": deferred_eligible,
                "continue_immediately": bool(admission_progress and deferred_eligible)}


def cancel(identity, adapter=None):
    """Record the request first. When scancel fails, the campaign shows the error and the next Worker
    pass sends it again for each job that still lives."""
    with clusters.lane(store.cluster_of(identity)), lock():
        campaign = store.read(identity)
        state = lifecycle.cancel_campaign(campaign["state"])
        if state is None:
            return campaign
        store.record_cancel_request(identity, state)
        slurm = adapter or slurm_adapter(campaign)
        jobs = [t["job_id"] for t in campaign["tasks"] if t["state"] in lifecycle.IN_SLURM and t["job_id"]]
        try:
            slurm.cancel(jobs)
        except cluster_access.LoginClosed:
            pass  # The Worker sends it again when the login is open.
        except Exception as exc:
            _campaign_failed(identity, "reconcile", exc)
        for task in campaign["tasks"]:
            step = lifecycle.cancel_request(task)
            if step:
                store.record_transition(identity, task["task_id"], step.state, **step.fields)
    store.roll_up(identity)
    return store.read(identity)


def close_uncertain(identity, task_id, attempt, operator, reason, adapter=None):
    contract.safe_id(task_id, "task_id")
    if type(attempt) is not int or attempt < 1:
        raise ValueError("attempt must be a positive integer")
    for label, value, limit in (("operator", operator, 100), ("reason", reason, 500)):
        if not isinstance(value, str) or not value.strip():
            raise ValueError(f"{label} is required")
        if len(value) > limit or any(category(char) in ("Cc", "Cf", "Cs") for char in value):
            raise ValueError(f"{label} must have at most {limit} characters and contain no control characters")
    with clusters.lane(store.cluster_of(identity)):
        campaign = store.read(identity)
        task = next((row for row in campaign["tasks"] if row["task_id"] == task_id), None)
        if task is None:
            raise FileNotFoundError(f"unknown campaign task: {identity}/{task_id}")
        if task["attempt"] != attempt or task["state"] != lifecycle.UNCERTAIN or task["job_id"]:
            raise contract.Conflict("this is no longer the task's uncertain attempt")
        current = next(row for row in campaign["attempts"] if row["task_id"] == task_id and row["attempt"] == attempt)
        slurm = adapter or slurm_adapter(campaign)
        answer = slurm.withdraw(campaign, [task], check_slurm_since=current["created_at"])[task["job_name"]]
        if answer["outcome"] != lifecycle.WITHDRAWN:
            raise contract.Conflict(answer.get("error", "a submission receipt records a Slurm job"))
        with lock():
            cancelling = store.campaign_state(identity)["state"] == lifecycle.CANCELLING
            step = lifecycle.withdrawn(answer, cancelling=cancelling, now=time.time())
            store.record_uncertain_close(identity, task_id, attempt, task["job_name"], operator.strip(), reason.strip(), step)
            store.roll_up(identity)
        return store.read(identity)


def artifact(identity, task_id, output, project=None, attempt=None, stream=False):
    from controller import project_results
    return project_results.artifact(identity, task_id, output, project, attempt, stream)


class Worker:
    """The Worker thread of one cluster: its clock, its catalog refresh schedule, and its stop signal."""

    def __init__(self, *, clock=None, adapter=None, refresh_catalog=None, stop=None):
        self.clock = Clock() if clock is None else clock
        self.adapter = adapter
        self.refresh_catalog = probe if refresh_catalog is None else refresh_catalog
        self.stop = threading.Event() if stop is None else stop
        self.catalog_schedule = catalog.RefreshSchedule(self.clock.monotonic())
        self.login_closed = False

    def run_pass(self):
        """One pass: refresh the catalog when due, then tick. Catalog failure must never
        suppress receipt reconciliation or fetch. Returns tick's report, or None when no
        campaign needs work, or when the campaigns wait for a person to log in."""
        if not store.identities_excluding(lifecycle.CAMPAIGN_TERMINAL):
            return None
        closed = cluster_access.login_closed()
        if closed != self.login_closed:
            self.login_closed = closed
            name = settings()["ssh_host"]
            events.record("cluster-login", f"the login to {name} is closed, so its campaigns wait. Run: ssh {name}" if closed
                          else f"the login to {name} is open again", ok=not closed)
        if closed:
            return None
        if self.catalog_schedule.claim(self.clock.monotonic()):
            try:
                self.refresh_catalog()
            except Exception as exc:
                events.record("campaign-probe-error", str(exc), ok=False)
        report = tick(adapter=self.adapter, clock=self.clock, stop=self.stop)
        if report["locked_seconds"] > SLOW_PASS_SECONDS:
            events.record("campaign-pass-slow", f"a Worker pass held the campaign lock for {report['locked_seconds']} s", ok=False)
        return report

    def run(self):
        while not self.stop.is_set():
            seen = pass_wanted.seen()
            try:
                report = self.run_pass()
                working = report is not None and bool(store.identities_excluding(lifecycle.CAMPAIGN_TERMINAL))
                scratch_lease.maintain(working=working)
                if report is not None and report["continue_immediately"]:
                    continue
            except Exception as exc:
                events.record("campaign-error", str(exc), ok=False)
            pass_wanted.wait(seen, settings()["poll_seconds"])


def start():
    with _lanes_lock:
        if _lanes:
            return
        try:
            store.prepare()
        except Exception:
            pass
        for cluster in (None, *clusters.others()):
            _start_lane(cluster)


def _start_lane(cluster):
    """The threads of one cluster. Each one serves only this cluster (clusters.lane)."""
    from controller import asset_store, result_archive, staging
    worker = Worker()

    def thread(name, target, *args):
        def serve():
            with clusters.lane(cluster):
                target(*args)
        started = threading.Thread(target=serve, name=f"{name}-{cluster}" if cluster else name, daemon=True)
        started.start()
        return started

    started = []
    try:
        started.append(thread("portable-campaigns", worker.run))
        for mode in ("staging", "drive", "checkpoints"):
            started.append(thread("campaign-" + mode, result_archive.run, worker.stop, slurm_adapter, mode))
        for slot in range(MAX_STAGERS):
            started.append(thread(f"campaign-staging-{slot}", staging.run, worker.stop, slot))
        started.append(thread("campaign-assets", asset_store.run, worker.stop))
    except BaseException:
        # The threads that run already end, so that the next settings change starts the whole lane again.
        worker.stop.set()
        pass_wanted.set()
        upload_wanted.set()
        raise
    _lanes[cluster] = (worker, started[0], started[1:])


def stop():
    """Let each Worker end its pass, so no Slurm call loses its reply. Uploads and transfers can take
    hours, and the next start repeats them, so they get a short wait."""
    with _lanes_lock:
        _stop_lanes()


def _stop_lanes():
    for worker, _, _ in _lanes.values():
        worker.stop.set()
    pass_wanted.set()
    upload_wanted.set()
    deadline = time.monotonic() + PASS_END_SECONDS
    for _, thread, _ in _lanes.values():
        thread.join(timeout=max(0, deadline - time.monotonic()))
    deadline = time.monotonic() + 3
    for _, _, transfers in _lanes.values():
        for thread in transfers:
            thread.join(timeout=max(0, deadline - time.monotonic()))
    _lanes.clear()
