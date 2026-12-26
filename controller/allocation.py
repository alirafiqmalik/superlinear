"""The hours that Slurm still lets an account use, and the hours that a task can cost.

Slurm keeps the limit and the use in GrpTRESMins of the QOS or the account, and the reservation of the running
jobs in GrpTRESRunMins. The Catalog survey reads both, with the price of each partition. Nothing here asks Slurm.
"""

from __future__ import annotations

import re

NO_LIMIT = -1
_VALUE = re.compile(r"([A-Za-z][\w/:.-]*)=(N|[\d.]+)\(([\d.]+)\)")
_MEMORY_GB = {"K": 1 / 1024**2, "M": 1 / 1024, "": 1 / 1024, "G": 1, "T": 1024}


def query(account, qos):
    """The survey command. A cluster that refuses it leaves the section empty, which means unknown."""
    return (f"(timeout 15 scontrol show assoc_mgr accounts={account} flags=assoc; timeout 15 scontrol show assoc_mgr qos={qos} flags=qos;"
            " timeout 15 scontrol show config | grep '^PriorityFlags') 2>/dev/null || true")


def parse(lines, account, qos):
    """The section of the survey: {"limits": [...], "largest_only": ...}, or None when Slurm did not answer.
    Each limit has minutes of one resource: limit, used, and reserved by running jobs."""
    limits, owner, seen, largest_only = [], None, False, False
    for line in map(str.strip, lines):
        if line.startswith("ClusterName="):
            fields = dict(re.findall(r"(\w+)=(\S*)", line))
            owner = "account" if fields.get("Account") == account and not fields.get("UserName") else None
        elif line.startswith("QOS="):
            owner = "qos" if line[4:].partition("(")[0] == qos else None
        elif line.startswith("PriorityFlags"):
            largest_only = "MAX_TRES" in line
        elif owner and line.startswith(("GrpTRESMins=", "GrpTRESRunMins=")):
            name, _, text = line.partition("=")
            values = {resource: (limit, float(count)) for resource, limit, count in _VALUE.findall(text)}
            if name == "GrpTRESMins":
                seen = True
                limits += [{"owner": owner, "resource": resource, "limit": float(limit), "used": used, "reserved": 0.0}
                           for resource, (limit, used) in values.items() if limit != "N"]
            else:
                for limit in limits:
                    if limit["owner"] == owner:
                        limit["reserved"] = values.get(limit["resource"], ("N", 0.0))[1]
    return {"limits": limits, "largest_only": largest_only} if seen else None


def weights(text):
    """TRESBillingWeights of a partition as price for each CPU, GB of memory, and GPU."""
    found = {}
    for name, value, unit in re.findall(r"([A-Za-z][\w/:.-]*)=([\d.]+)([KMGT]?)", text or ""):
        name = name.lower()
        found[name] = float(value) / _MEMORY_GB[unit] if name == "mem" else float(value)
    return found


def billing(resources, price, largest_only):
    """The billing units that Slurm counts for one minute of a job: the largest part, or the sum of all parts."""
    parts = (resources["cpus"] * price.get("cpu", 0), resources["memory_mb"] / 1024 * price.get("mem", 0),
             resources.get("gpu_count", 0) * price.get("gres/gpu", 0))
    return max(parts) if largest_only else sum(parts)


def charge_hours(resources, partition, observed, settings):
    """The hours that one attempt costs in this partition if it uses its whole time limit, or None when the
    cluster has no limit on billing."""
    found = observed.get("allocation") or {"limits": []}
    if not any(limit["resource"] == "billing" for limit in found["limits"]):
        return None
    units = billing(resources, weights(observed["partitions"].get(partition, {}).get("billing_weights")), found["largest_only"])
    return round(units * resources["walltime_seconds"] / 3600 / settings.get("billing_units_per_hour", 1), 4)


def report(observed, settings):
    """One row for each limit of this thread's cluster. remaining_hours is NO_LIMIT for a cluster without a limit,
    and None when the Catalog does not know."""
    row = {"cluster": settings["ssh_host"], "observed_at": observed.get("observed_at")}
    found = observed.get("allocation")
    if found is None:
        return [{**row, "remaining_hours": None, "note": "Slurm did not report the limits. Read again with refresh."}]
    if not found["limits"]:
        return [{**row, "remaining_hours": NO_LIMIT}]
    rows, per_hour = [], settings["billing_units_per_hour"]
    for limit in found["limits"]:
        minutes = 60 * (per_hour if limit["resource"] == "billing" else 1)
        total, used, reserved = (limit[key] / minutes for key in ("limit", "used", "reserved"))
        rows.append({**row, "limit_of": limit["owner"], "resource": limit["resource"], "total_hours": round(total, 2), "used_hours": round(used, 2),
                     "reserved_hours": round(reserved, 2), "remaining_hours": round(max(0, total - used - reserved), 2)})
        if limit["resource"] == "billing":
            rows[-1]["hours_for_each_gpu_hour"] = {
                name: weights(observed["partitions"].get(name, {}).get("billing_weights")).get("gres/gpu", 0) / per_hour
                for name in settings["allowed_partitions"]}
    return rows
