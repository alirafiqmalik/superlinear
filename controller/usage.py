"""Read-only, project-attributed resource feedback from the journal and Slurm."""

from __future__ import annotations

import csv
import json
import re
import subprocess
import time
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path

from controller import campaign_lifecycle, campaign_planner, campaign_store, hardware_class
from controller.campaign_slurm import SlurmAdapter

_FIELDS = ("JobIDRaw", "JobName%100", "Account", "State", "Partition", "QOS",
           "Submit", "Start", "End", "ElapsedRaw", "TimelimitRaw", "ReqTRES%512",
           "AllocTRES%512", "MaxRSS", "TRESUsageInMax%1024")


def _timestamp(value):
    try:
        stamp = datetime.fromisoformat(value)
    except (TypeError, ValueError):
        return None
    return stamp.replace(tzinfo=stamp.tzinfo or timezone.utc)


def _number(value):
    return int(value) if value and re.fullmatch(r"[0-9]{1,12}", value) else None


def _mib(value, *, default_unit):
    match = re.fullmatch(r"([0-9]{1,12}(?:\.[0-9]{1,6})?)([KMGTPE]?)", value or "")
    if match is None:
        return None
    amount, unit = match.groups()
    return float(amount) * 1024 ** ("KMGTPE".index(unit or default_unit) - 1)


def _tres(value):
    return dict(token.split("=", 1) for token in (value or "").split(",") if "=" in token)


def _peak(values):
    return max((value for value in values if value is not None), default=None)


def _accounting(adapter, attempts, timeout):
    ids = sorted({row["job_id"] for row in attempts if _number(row["job_id"]) is not None})
    if not ids:
        return {}, {}
    # Slurm recycles numeric IDs. The journal predates submission, so a
    # one-day margin covers clock skew without pulling previous ID cycles.
    earliest = min(datetime.fromisoformat(row["created_at"]) for row in attempts)
    start = (earliest - timedelta(days=1)).astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
    result = adapter.command(
        f"SLURM_BITSTR_LEN=256 sacct --local --duplicates -n -P --jobs={','.join(ids)} "
        f"--starttime={start} --format={','.join(_FIELDS)}", timeout=timeout,
    )
    if result.returncode:
        raise RuntimeError("Slurm accounting query failed")
    jobs, steps = defaultdict(list), defaultdict(list)
    for line in result.stdout.splitlines():
        parts = line.split("|")
        if len(parts) != len(_FIELDS):
            continue
        row = dict(zip(_FIELDS, map(str.strip, parts)))
        job_id, dot, step = row["JobIDRaw"].partition(".")
        if job_id in ids and step != "extern":
            (steps if dot else jobs)[job_id].append(row)
    return jobs, steps


def _ratio(used, requested):
    return {"requested": requested, "used": used,
            "used_pct": round(100 * used / requested, 2) if used is not None and requested else None}


def _gpu_samples(row, gpu_count):
    """Summarize existing evidence by attested device in one streaming pass."""
    if not gpu_count:
        return []
    root = campaign_store.root(row["campaign_id"]).resolve()
    local = root / "results" / row["task_id"]
    evidence = local / hardware_class.hardware_evidence(row["attempt"])
    samples = local / hardware_class.gpu_samples(row["attempt"])
    try:
        if any(path.resolve() != path or not path.is_file() for path in (evidence, samples)):
            return []
        if evidence.stat().st_size > 64 * 1024 or samples.stat().st_size > 8 * 1024**2:
            return []
        hardware = json.loads(evidence.read_text())
        if not hardware["verified"] or str(hardware["job_id"]) != row["job_id"]:
            return []
        devices = {d["uuid"]: {"uuid": d["uuid"], "capacity_mib": d["memory_mb"],
                                "vram_peak_mib": None, "vram_samples": 0,
                                "compute_total": 0, "compute_samples": 0}
                   for d in hardware["gpus"]}
        if len(devices) != gpu_count:
            return []
        with samples.open(newline="") as stream:
            for sample in csv.DictReader(stream, skipinitialspace=True):
                device = devices.get(sample.get("uuid"))
                if device is None:
                    continue
                compute = re.fullmatch(r"(\d{1,3})\s*%", sample.get("utilization.gpu [%]") or "")
                if compute and int(compute[1]) <= 100:
                    device["compute_total"] += int(compute[1])
                    device["compute_samples"] += 1
                memory = re.fullmatch(r"(\d{1,9})\s*MiB", sample.get("memory.used [MiB]") or "")
                if memory:
                    device["vram_peak_mib"] = _peak((device["vram_peak_mib"], int(memory[1])))
                    device["vram_samples"] += 1
        for device in devices.values():
            total, count = device.pop("compute_total"), device["compute_samples"]
            device["compute_sample_mean_pct"] = round(total / count, 2) if count else None
            device["vram_peak_pct"] = _ratio(device["vram_peak_mib"], device["capacity_mib"])["used_pct"]
        return list(devices.values())
    except (OSError, ValueError, TypeError, KeyError, csv.Error):
        return []


def _job(row, backend, jobs, steps, availability):
    job_id = row["job_id"]
    task, saved = row["spec"], row["observation"] or {}
    resources = task["resources"]
    candidates = jobs.get(job_id, [])
    # Step IDs do not disambiguate multiple Slurm records under a reused ID.
    observed = saved if saved.get("job_id") == job_id else {}
    submitted = _timestamp(observed.get("submit"))
    record = candidates[0] if len(candidates) == 1 else None
    if record is not None and (
        record["JobName%100"] != row["job_name"] or record["Account"] != backend.get("account")
        or (submitted is not None and submitted != _timestamp(record["Submit"]))
    ):
        record = None
    step_rows = steps.get(job_id, []) if record else []
    state = record["State"] if record else observed.get("state") or row["state"]
    slurm_state = state.partition(" ")[0].rstrip("+")
    start = _timestamp(record["Start"] if record else observed.get("start"))
    end = _timestamp(record["End"] if record else observed.get("end"))
    finished = (slurm_state in campaign_lifecycle.SLURM_TERMINAL and start is not None and end is not None
                and start <= end <= datetime.now(timezone.utc))
    requested_tres = _tres(record["ReqTRES%512"]) if record else {}
    allocated_tres = _tres(record["AllocTRES%512"] if record else observed.get("alloc_tres"))
    elapsed = (_number(record["ElapsedRaw"]) if record else observed.get("elapsed_seconds")) if finished else None
    limit = _number(record["TimelimitRaw"]) if record else None
    ram_peak = _peak(_mib(step["MaxRSS"], default_unit="K") for step in step_rows)
    step_tres = [_tres(step["TRESUsageInMax%1024"]) for step in step_rows]
    vram_peak = _peak(_mib(tres.get("gres/gpumem"), default_unit="M") for tres in step_tres)
    gpu_peak = _peak(_number(tres.get("gres/gpuutil")) for tres in step_tres)
    gpu_count = resources["gpu_count"]
    devices = _gpu_samples(row, gpu_count)
    vram_capacity = resources.get("expected_gpu_memory_mb") or (devices[0]["capacity_mib"] if devices else None)
    # A multi-GPU step high-water mark cannot establish the peak for each GPU.
    metrics = {
        "runtime_seconds": _ratio(elapsed, limit * 60 if limit else resources["walltime_seconds"]),
        "ram_step_peak_mib": _ratio(ram_peak, _mib(requested_tres.get("mem"), default_unit="M") or resources["memory_mb"]),
        "single_gpu_vram_step_peak_mib": _ratio(vram_peak, vram_capacity) if gpu_count == 1 else None,
    }
    feedback = []
    if slurm_state == "COMPLETED" and finished:
        for metric, label in (("runtime_seconds", "walltime"), ("ram_step_peak_mib", "RAM")):
            pct = metrics[metric]["used_pct"]
            if pct is not None and 0 < pct < 50:
                feedback.append(f"Review the {label} request across comparable successful jobs and retain headroom.")
        if len(devices) > 1 and all(device["compute_samples"] >= 10 for device in devices):
            if any(device["compute_sample_mean_pct"] < 10 for device in devices):
                feedback.append("Check low GPU compute samples for unused devices or an uneven workload before changing GPU count.")
    elif slurm_state in {"OUT_OF_MEMORY", "TIMEOUT"}:
        feedback.append("Review the resource limit that ended this job before reducing requests.")
    return {
        "campaign_id": row["campaign_id"], "task_id": row["task_id"], "attempt": row["attempt"],
        "job_id": job_id, "state": state, "finished": finished, "source_sha256": row["source_sha256"],
        "model_class": task.get("model_class"), "argv": task["argv"], "resources": resources,
        "account": backend.get("account"), "partition": record["Partition"] if record else None,
        "qos": record["QOS"] if record else campaign_planner.qos_for(resources, backend),
        "started_at": start.isoformat() if start else None, "ended_at": end.isoformat() if finished else None,
        "slurm_requested_tres": requested_tres, "slurm_allocated_tres": allocated_tres,
        "accounting": ("live" if record else "identity_mismatch" if candidates else availability),
        "step_gpu_memory_high_water_mib": vram_peak, "step_gpu_compute_high_water": gpu_peak,
        "gpu_device_samples": devices,
        "metrics": metrics, "feedback": feedback,
    }


def _summary(jobs):
    gpu_jobs = [job for job in jobs if job["finished"] and job["resources"]["gpu_count"]]
    summary = {}
    for metric in ("runtime_seconds", "ram_step_peak_mib", "single_gpu_vram_step_peak_mib"):
        pairs = [job["metrics"][metric] for job in gpu_jobs]
        pairs = [pair for pair in pairs if pair and pair["used"] is not None and pair["requested"]]
        count = len(pairs)
        summary[metric] = {"measured_jobs": count, **_ratio(
            sum(pair["used"] for pair in pairs) / count if count else None,
            sum(pair["requested"] for pair in pairs) / count if count else None,
        )}
    return {"finished_gpu_jobs": len(gpu_jobs), "metrics": summary}


def report(project_path, days=14, limit=50, offset=0, *, adapter_factory=SlurmAdapter):
    if not project_path or not Path(project_path).is_absolute():
        raise ValueError("project_path must be the absolute bundle.path from a campaign")
    if not 1 <= days <= 90 or not 1 <= limit <= 50 or not 0 <= offset < 2**63:
        raise ValueError("days must be 1 to 90, limit 1 to 50, and offset a nonnegative 64-bit integer")
    until = datetime.now(timezone.utc)
    since = until - timedelta(days=days)
    rows = campaign_store.usage_attempts(project_path, int(since.timestamp()), limit + 1, offset)
    groups = defaultdict(list)
    for row in rows[:limit]:
        row["backend"] = backend = json.loads(row["backend"] or "{}")
        groups[backend.get("ssh_host"), backend.get("ssh_identity", "")].append(row)
    fetched = {}
    deadline = time.monotonic() + 40
    for (host, identity), attempts in groups.items():
        jobs, steps, availability = {}, {}, "unavailable"
        remaining = deadline - time.monotonic()
        if host and remaining > 0:
            try:
                jobs, steps = _accounting(adapter_factory({"ssh_host": host, "ssh_identity": identity}),
                                          attempts, timeout=min(remaining, 20))
                availability = "not_found"
            except (OSError, subprocess.TimeoutExpired, RuntimeError):
                pass
        for row in attempts:
            fetched[row["campaign_id"], row["task_id"], row["attempt"]] = _job(
                row, row["backend"], jobs, steps, availability)
    jobs = [fetched[row["campaign_id"], row["task_id"], row["attempt"]] for row in rows[:limit]]
    return {"project_path": project_path, "since": since.isoformat(), "through": until.isoformat(),
            "jobs": jobs, "page_summary": _summary(jobs),
            "next_offset": offset + limit if len(rows) > limit else None}
