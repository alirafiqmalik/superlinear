"""Rank feasible partitions using measured history, without changing hardware.

Slurm remains the scheduler. Cached observations provide conservative fit and
queue estimates; they never justify waiting for a predicted quiet hour.
"""

from __future__ import annotations

import math
import sqlite3
import time

from lib import telemetry_archive
from lib.gpu_types import canonical_gpu_type
from controller import allocation, catalog
from controller.campaign_contract import CampaignError, expand_nodes, inventory, validate


def _percentile(values, fraction):
    return sorted(values)[max(0, math.ceil(len(values) * fraction) - 1)] if values else None


def tres_limits(expression):
    """Return only numeric CPU/node/GPU ceilings; unknown policy stays unknown."""
    values = {}
    for token in str(expression or "").split(","):
        name, _, value = token.partition("=")
        if name in ("cpu", "node", "gres/gpu") and value.isdigit():
            values[name] = int(value)
    return values


def _history_hardware(gpu_type):
    """The archive's hardware key for a request: the canonical GPU name, or `cpu`."""
    if isinstance(gpu_type, str) and gpu_type:
        return canonical_gpu_type(gpu_type)
    return gpu_type or "cpu"


def historical_profile(partition, gpu_type, profiles=None):
    """Measured waits, runtimes, and memory of completed runs. With a plan request's `profiles`, read once
    per partition and history hardware key; a CPU task's gpu_type is not validated, so a key that is not
    text is read each time."""
    hardware = _history_hardware(gpu_type)
    if profiles is not None and isinstance(hardware, str):
        if (partition, hardware) not in profiles:
            profiles[partition, hardware] = historical_profile(partition, gpu_type)
        return dict(profiles[partition, hardware])
    value = {"source": "local task_run accounting", "partition": partition, "hardware": hardware, "sample_count": 0,
             "wait_p50_seconds": None, "wait_p95_seconds": None, "runtime_p95_seconds": None, "max_rss_p95_mb": None, "confidence": "unknown"}
    try:
        rows = telemetry_archive.completed_runs(partition, hardware)
        if rows is None:
            return value
        value["sample_count"] = len(rows)
        for index, key, frac in ((0, "wait_p50_seconds", .5), (0, "wait_p95_seconds", .95), (1, "runtime_p95_seconds", .95), (2, "max_rss_p95_mb", .95)):
            value[key] = _percentile([float(row[index]) for row in rows if row[index] is not None and float(row[index]) >= 0], frac)
        value["confidence"] = "measured aggregate; workload mismatch possible" if len(rows) >= 20 else "low sample count"
    except (sqlite3.Error, ValueError, TypeError):
        pass
    return value


def gpu_types(resources):
    """The Slurm GPU types that a task accepts: its gpu_options, else its one gpu_type."""
    return list(dict.fromkeys(option["gpu_type"] for option in resources.get("gpu_options", []))) or [resources.get("gpu_type")]


def _shortest_wait(name, types, profiles):
    """The history of the accepted GPU type with the shortest median wait in one partition."""
    found = [historical_profile(name, gpu_type, profiles) for gpu_type in types]
    return min(found, key=lambda p: (p["wait_p50_seconds"] is None, p["wait_p50_seconds"] or 0))


UNREAD = object()


def qos_for(resources, settings):
    """The QOS a task runs under: its resources.qos, else the settings' (a campaign's frozen backend) qos."""
    return resources.get("qos") or settings.get("qos", "normal")


def nodes_by_partition(observed):
    """Each partition's Catalog nodes in Catalog order; a node is listed once per partition."""
    groups = {}
    for node in observed.get("nodes", []):
        for name in dict.fromkeys(node.get("partitions", [])):
            groups.setdefault(name, []).append(node)
    return groups


def select(resources, settings, observed=UNREAD, *, now=None, partition_nodes=None, profiles=None):
    """Rank the candidate partitions for one task. `partition_nodes` is nodes_by_partition(observed);
    a plan request groups its Catalog once and passes it for every task, with one `profiles` dict
    that keeps the history read for each partition and hardware key during that request."""
    observed = catalog.load() if observed is UNREAD else observed
    now = time.time() if now is None else now
    partitions = observed.get("partitions", {})
    default_partitions = settings.get("allowed_partitions") or ["gpu", "gpu-preempt"] if resources.get("gpu_count") else settings.get("cpu_partitions") or ["cpu"]
    candidates = resources.get("partitions") or default_partitions
    allowed = settings.get("allowed_partitions", []) if resources.get("gpu_count") else settings.get("cpu_partitions", [])
    qos_name = qos_for(resources, settings)
    qos = observed.get("qos", {}).get(qos_name, {})
    account = settings.get("account", "")
    required = set(filter(None, resources.get("constraint", "").split("&")))
    types, options = gpu_types(resources), resources.get("gpu_options")
    proposed = []
    age = catalog.age(observed, now)
    warnings = []
    if not catalog.is_fresh(observed, settings.get("catalog_max_age_seconds", 3600), now):
        warnings.append("hardware and policy catalog is absent or stale; refresh the backend probe before dispatch")
    association = dict(observed.get("account", {}))
    if association.get("name") not in (None, account):
        association = {}
    if observed.get("associations"):
        association.update({key: value for key, value in observed["associations"].get(account, {}).items() if value not in (None, "", [])})
    allowed_qos = association.get("qos", [])
    requested_nodes = expand_nodes(resources.get("nodelist", ""))
    gpu_only = not resources.get("gpu_count") and settings.get("cpu_partitions") == []
    partition_nodes = nodes_by_partition(observed) if partition_nodes is None else partition_nodes
    for name in dict.fromkeys(candidates):
        reasons = []
        entry = partitions.get(name)
        if gpu_only:
            reasons.append("this cluster has no partition for a task without a GPU")
        elif allowed and name not in allowed:
            reasons.append("partition outside controller allowlist")
        if not entry:
            reasons.append("partition policy has not been verified")
            entry = {}
        if entry.get("state", "UP").upper() != "UP":
            reasons.append("partition is down")
        for field, who in (("allow_accounts", account), ("allow_qos", qos_name)):
            members = entry.get(field, [])
            if members and "ALL" not in members and who not in members:
                reasons.append(f"{field} excludes request")
        if account in entry.get("deny_accounts", []):
            reasons.append("account is denied")
        if qos_name in entry.get("deny_qos", []):
            reasons.append("QOS is denied")
        groups = entry.get("allow_groups", [])
        if groups and "ALL" not in groups and not set(groups).intersection(observed.get("groups", [])):
            reasons.append("partition group restriction excludes current SSH user")
        if allowed_qos and qos_name not in allowed_qos:
            reasons.append("QOS is not allowed for this account")
        for expression in (association.get("grp_tres"), qos.get("max_tres_per_user")):
            limits = tres_limits(expression)
            for metric, requested in (("cpu", resources["cpus"]), ("node", 1), ("gres/gpu", resources.get("gpu_count", 0))):
                if metric in limits and requested > limits[metric]:
                    reasons.append(f"request exceeds known {metric} account/QOS limit")
        for bound in (entry.get("max_walltime_seconds"), qos.get("max_walltime_seconds"), association.get("max_walltime_seconds")):
            if bound is not None and resources["walltime_seconds"] > bound:
                reasons.append("requested walltime exceeds partition/account/QOS ceiling")
        fits, mixed = [], False
        for node in partition_nodes.get(name, []):
            if not required <= set(node.get("features", [])):
                continue
            if requested_nodes and node["name"] not in requested_nodes:
                continue
            if node.get("cpus", 0) < resources["cpus"] or node.get("memory_mb", 0) < resources["memory_mb"]:
                continue
            gpus = node.get("gpus", {})
            if options:
                # The job names the models as node features, because one Slurm GPU request holds only one type.
                # Without node features Slurm can use each GPU node of the partition, so all of them count for mixed.
                offered = {option["gpu_type"] for option in options if option["feature"] in (None, *node.get("features", []))}
                fitting = any(gpus.get(gpu_type, 0) >= resources["gpu_count"] for gpu_type in offered)
                mixed = mixed or (fitting or options[0]["feature"] is None) and bool(gpus.keys() - offered)
                if not fitting:
                    continue
            elif resources.get("gpu_count") and gpus.get(resources.get("gpu_type"), 0) < resources["gpu_count"]:
                continue
            fits.append(node["name"])
        if mixed:
            reasons.append("a node has accepted and other GPU models together, so Slurm could give the wrong one")
        if not fits:
            reasons.append("no verified node fits the exact features, GPU type/count, CPU, and memory request")
        if entry.get("preempt_mode", "OFF") != "OFF" and not settings.get("allow_preemptible", True):
            reasons.append("preemptible partitions disabled by controller policy")
        profile = _shortest_wait(name, types, profiles)
        proposed.append({"partition": name, "eligible": not reasons, "reasons": list(dict.fromkeys(reasons)), "matching_nodes": fits,
                         "history": profile, "preempt_mode": entry.get("preempt_mode"), "priority_tier": entry.get("priority_tier"),
                         "freshness_seconds": age, "estimated_queue_seconds": profile["wait_p50_seconds"]})
    proposed.sort(key=lambda p: (not p["eligible"], p["estimated_queue_seconds"] is None, p["estimated_queue_seconds"] or 0, -(p.get("priority_tier") or 0)))
    return {"partitions": proposed, "selected_partitions": [p["partition"] for p in proposed if p["eligible"]], "warnings": warnings,
            "account_limits": association, "qos_limits": qos, "qos": qos_name, "observed_at": observed.get("observed_at"),
            "gpu_utilization": None, "estimate_note": "Accounting wait percentiles describe prior workloads, not a guarantee. Submit now; Slurm backfill decides start time."}


# The x86 GPU models of Unity, with the name and memory that finished jobs attested. Without: MIG slices and gh200 (ARM).
UNITY_GPU_MODELS = [
    {"gpu_type": gpu_type, "feature": feature, "expected_gpu_name": name, "expected_gpu_memory_mb": memory_mb}
    for gpu_type, feature, name, memory_mb in (
        ("2080_ti", "2080_ti", "NVIDIA GeForce RTX 2080 Ti", 11264),
        ("5000_ada_generation", "5000_ada_generation", "NVIDIA RTX 5000 Ada Generation", 32760),
        ("a100", "a100-80g", "NVIDIA A100-SXM4-80GB", 81920),
        ("a16", "a16", "NVIDIA A16", 15356),
        ("a40", "a40", "NVIDIA A40", 46068),
        ("h100", "h100", "NVIDIA H100 80GB HBM3", 81559),
        ("h200_nvl", "h200_nvl", "NVIDIA H200 NVL", 143771),
        ("l4", "l4", "NVIDIA L4", 23034),
        ("l40s", "l40s", "NVIDIA L40S", 46068),
        ("rtx_pro_6000_blackwell_server_edition", "rtx_pro_6000_blackwell_server_edition", "NVIDIA RTX PRO 6000 Blackwell Server Edition", 97887),
    )]


def fit_to_cluster(specification, settings):
    """Fit a validated declaration to the configured cluster, in place. The plan and the acceptance of a new
    campaign both do this, after the request identity is known, so the identity depends only on the declaration.
    A task that declares min_gpu_memory_mb gets the GPU models of the cluster that have this memory. It keeps
    min_gpu_memory_mb, so the journal has the request and its result."""
    cluster = settings["ssh_host"]
    models = settings.get("gpu_models") or UNITY_GPU_MODELS
    largest = max(model["expected_gpu_memory_mb"] for model in models)
    for task in specification["tasks"]:
        needed = task["resources"].get("min_gpu_memory_mb")
        if needed is None:
            continue
        if needed > largest:
            raise CampaignError(f"no GPU of cluster {cluster!r} has {needed} MiB; the largest has {largest} MiB")
        task["resources"]["gpu_options"] = [model for model in models if model["expected_gpu_memory_mb"] >= needed]


def _cost(tasks, settings, observed):
    """What the campaign can use of the allocation: one attempt of each task, in its most expensive partition, for the
    whole time limit. A cluster without a limit gets no cost fields."""
    remaining = [row["remaining_hours"] for row in allocation.report(observed, settings) if row.get("resource") == "billing"]
    if not remaining:
        return {}
    highest = 0
    for task in tasks:
        for partition in task["placement"]["partitions"]:
            partition["maximum_charge_hours"] = allocation.charge_hours(task["resources"], partition["partition"], observed, settings)
        highest += max((p["maximum_charge_hours"] for p in task["placement"]["partitions"] if p["eligible"]), default=0)
    return {"allocation": {"maximum_charge_hours": round(highest, 4), "remaining_hours": min(remaining)}}


def plan(raw, settings):
    specification = validate(raw)
    fit_to_cluster(specification, settings)
    bundle = inventory(specification["bundle"])
    observed = catalog.load()
    partition_nodes, profiles = nodes_by_partition(observed), {}
    tasks = [{"task_id": task["task_id"], "model_class": task.get("model_class"), "resources": task["resources"],
              "placement": select(task["resources"], settings, observed, partition_nodes=partition_nodes, profiles=profiles)}
             for task in specification["tasks"]]
    return {"schema_version": 1, **_cost(tasks, settings, observed), "campaign_id": specification["campaign_id"], "cluster": settings["ssh_host"], "bundle": bundle, "tasks": tasks,
            "ready": all(t["placement"]["selected_partitions"] and not t["placement"]["warnings"] for t in tasks),
            "max_concurrent": specification["max_concurrent"], "max_attempts": specification["max_attempts"]}
