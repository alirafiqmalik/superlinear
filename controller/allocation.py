"""The hours that Slurm still lets an account use, the hours that a task can cost, and how a task fits into the rest.

Slurm keeps the limit and the use in GrpTRESMins of the QOS or the account, and the reservation of the running
jobs in GrpTRESRunMins. The Catalog survey reads both, with the price of each partition. Nothing here asks Slurm.
"""

from __future__ import annotations

import re
from datetime import datetime

from controller import campaign_lifecycle as lifecycle

NO_LIMIT = -1
SHORTEST_LIMIT_SECONDS = 900
EARLIER_RUNS = 5
# Far below one billing unit-minute, and about 1,000 times the binary error that many float subtractions add up.
TOLERANCE_UNIT_MINUTES = 0.01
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


def minutes(seconds):
    """Slurm rounds a time limit up to whole minutes."""
    return -(-seconds // 60) * 60


def _hours(resources, partition, observed, settings, seconds):
    """The hours that a job of these seconds costs in this partition, not rounded. Only the display rounds."""
    price = weights(observed["partitions"].get(partition, {}).get("billing_weights"))
    units = billing(resources, price, observed["allocation"]["largest_only"])
    return units * seconds / 3600 / settings["billing_units_per_hour"]


def _fits(cost, free, settings):
    """The one comparison of a cost with the free hours."""
    return cost <= free + TOLERANCE_UNIT_MINUTES / 60 / settings["billing_units_per_hour"]


def _limit_hours(resources, partition, observed, settings, seconds):
    """The hours of a time limit, which Slurm makes whole minutes."""
    return _hours(resources, partition, observed, settings, minutes(seconds))


def charge_hours(resources, partition, observed, settings):
    """The hours that one attempt costs in this partition if it uses its whole time limit, rounded for display."""
    return round(float(_limit_hours(resources, partition, observed, settings, resources["walltime_seconds"])), 4)


def _in_survey(attempt, survey):
    """The survey includes a job if it started after the controller first saw the job run or end. seen_at is that
    time in controller UTC. squeue gives no start time, and sacct gives the time of the cluster without a zone."""
    try:
        return datetime.fromisoformat(attempt["observation"]["seen_at"]) < datetime.fromisoformat(survey)
    except (KeyError, TypeError, ValueError):
        return False


def _cost(attempt, observed, settings):
    """An ended job costs its elapsed seconds, a job in Slurm the whole minutes of its time limit, in the most
    expensive of its partitions. An attempt from before version 0.38.1 has no record, so it costs its declared limit in the most
    expensive allowed partition."""
    resources, seen = attempt["resources"], attempt["observation"] or {}
    granted = attempt.get("granted") or {"walltime_seconds": resources["walltime_seconds"], "partitions": settings["allowed_partitions"]}
    seconds = seen.get("elapsed_seconds", 0) if seen.get("state") in lifecycle.SLURM_TERMINAL else minutes(granted["walltime_seconds"])
    return max(_hours(resources, name, observed, settings, seconds) for name in granted["partitions"])


def free_hours(observed, settings, attempts):
    """The hours that a new job can still reserve, or None for a cluster without a limit on billing. Slurm reports the
    reservation of running jobs only, and a survey can come before a job, so this subtracts each attempt that is in
    Slurm or that the controller saw after the survey started, until the survey includes it."""
    # Not the rounded remaining_hours of the report: a value rounded up can let a job in that Slurm holds.
    remaining = [(limit["limit"] - limit["used"] - limit["reserved"]) / 60 / settings["billing_units_per_hour"]
                 for limit in (observed.get("allocation") or {}).get("limits", []) if limit["resource"] == "billing"]
    if not remaining:
        return None
    survey = observed.get("survey_started_at") or observed["observed_at"]
    return min(remaining) - sum(_cost(attempt, observed, settings) for attempt in attempts(survey) if not _in_survey(attempt, survey))


def shorter_limit(resources, earlier_runs):
    """A time limit from the seconds of earlier runs of the same model class, or None. It is at least five minutes
    below the declared limit, so a TIMEOUT before the declared limit always comes from it. It is whole minutes,
    rounded down, so Slurm does not make it longer."""
    if len(earlier_runs) < EARLIER_RUNS:
        return None
    seconds = max(SHORTEST_LIMIT_SECONDS, int(1.5 * max(earlier_runs)) // 60 * 60)
    return seconds if seconds <= resources["walltime_seconds"] - 300 else None


def fit(resources, partitions, observed, settings, free, earlier_runs):
    """(partitions, time limit, hours) with which the task fits into the free hours, or None. The declared limit comes
    first. earlier_runs() is called only when that does not fit."""
    def affordable(seconds):
        cost = {name: _limit_hours(resources, name, observed, settings, seconds) for name in partitions}
        fitting = [name for name in partitions if _fits(cost[name], free, settings)]
        return fitting and (fitting, seconds, max(cost[name] for name in fitting))
    declared = affordable(resources["walltime_seconds"])
    if declared:
        return declared
    seconds = shorter_limit(resources, earlier_runs())
    return seconds and affordable(seconds) or None


def held(resources, partitions, observed, settings, free):
    """Why the task waits, and what would fit now."""
    hour = {name: charge_hours({**resources, "walltime_seconds": 3600}, name, observed, settings) for name in partitions}
    cheapest = min(hour, key=hour.get)
    needed = hour[cheapest] * resources["walltime_seconds"] / 3600
    options = ", ".join(f"{int(max(0, free) / price * 60)} minutes in {name}" for name, price in sorted(hour.items(), key=lambda item: item[1]) if price)
    return (f"{lifecycle.WAITS_FOR_HOURS}: it needs {needed:.2f} h in {cheapest}, and {max(0, free):.2f} h are free on {settings['ssh_host']}, "
            f"so {needed - max(0, free):.2f} h are missing. It starts when enough hours are free. A time limit that fits now: {options}")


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
