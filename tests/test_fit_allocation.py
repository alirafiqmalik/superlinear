"""A job starts as early as the remaining hours permit: as declared, with a shorter limit, or later by itself."""
import copy
import json

import pytest

import worker_pass
from controller import allocation, campaign_store as store, campaigns, catalog, hardware_class
from test_allocation import FLAGS, QOS, limited, read  # noqa: F401
from test_campaigns import FakeSlurm, setup  # noqa: F401
from test_clusters import delta, on  # noqa: F401

SETTINGS = {"ssh_host": "delta", "billing_units_per_hour": 1000, "allowed_partitions": ["gpuA100x4", "gpuA40x4"]}
HOUR = {"cpus": 2, "memory_mb": 4096, "gpu_count": 1, "walltime_seconds": 3600}
OBSERVED = {"observed_at": "2026-01-01T12:00:00+00:00", "allocation": read(QOS + FLAGS), "partitions": {
    "gpuA100x4": {"billing_weights": "GRES/gpu=1000"}, "gpuA40x4": {"billing_weights": "GRES/gpu=500"}}}


@pytest.mark.parametrize("free, earlier, expected", [
    (1, [], (["gpuA100x4", "gpuA40x4"], 3600, 1)),
    (0.6, [100] * 5, (["gpuA40x4"], 3600, 0.5)),
    (0.3, [100] * 5, (["gpuA100x4", "gpuA40x4"], 900, 0.25)),
    (0.3, [1000, *[100] * 4], (["gpuA40x4"], 1500, 0.2083)),
    (0.3, [100] * 4, None),
    (0.3, [2300] * 5, None),
    (0.1, [100] * 5, None),
    (-1, [100] * 5, None),
], ids=["fits", "cheaper-partition", "shorter", "one-and-a-half-times-the-longest", "too-few-runs", "not-shorter", "too-few-hours", "overdrawn"])
def test_the_declared_limit_comes_first_then_a_shorter_one(free, earlier, expected):
    assert allocation.fit(HOUR, ["gpuA100x4", "gpuA40x4"], OBSERVED, SETTINGS, free, lambda: earlier) == expected


def test_free_hours_leave_out_what_slurm_does_not_report_yet():
    def task(state, start=None):
        return {"state": state, "observation": start and {"start": start}, "spec": {"resources": HOUR}}
    tasks = [task("submitting"), task("accepted"), task("running", "2026-01-01T12:00:01"), task("running", "2026-01-01T11:00:00")]
    assert allocation.free_hours(OBSERVED, SETTINGS, lambda: tasks) == 238 - 3
    assert allocation.free_hours({**OBSERVED, "allocation": None}, SETTINGS, None) is None


class Slurm(FakeSlurm):
    """Accepts each job with its own number, and keeps the time limit and the partitions."""
    def __init__(self):
        super().__init__()
        self.jobs = []

    def submit(self, campaign, task, placement):
        self.jobs.append((task["task_id"], task["spec"]["resources"]["walltime_seconds"], placement["selected_partitions"]))
        self.submissions.append((task["job_name"], placement))
        return {"outcome": "accepted", "job_id": str(len(self.jobs))}

    def end(self, state, elapsed):
        self.observations[self.submissions[-1][0]] = {"job_id": str(len(self.jobs)), "state": state, "exit_code": "0:0", "elapsed_seconds": elapsed}


def leave(hours):
    """Set the hours that Slurm reports as free on delta."""
    path = on("delta", catalog.path)
    value = json.loads(path.read_text())
    value["allocation"]["limits"][0].update(limit=hours * 60000, used=0, reserved=0)
    campaigns.paths.write_json(path, value)


def campaign(spec, identity, *seconds, model_class="neutral-v1", **fields):
    spec = {**copy.deepcopy(spec), "campaign_id": identity, "max_attempts": 1, **fields}
    base = spec["tasks"][0]
    spec["tasks"] = [{**copy.deepcopy(base), "task_id": f"t{index}", "model_class": model_class} for index in range(len(seconds))]
    for task, walltime in zip(spec["tasks"], seconds):
        task["resources"]["walltime_seconds"] = walltime
    campaigns.create(spec)


def tick(slurm):
    on("delta", worker_pass.tick, None, slurm)


def task(identity, index=0):
    return store.read(identity)["tasks"][index]


def earlier_runs(monkeypatch, *seconds):
    monkeypatch.setattr(store, "run_seconds", lambda model_class: list(seconds))


def test_a_job_that_does_not_fit_waits_and_delays_no_other(limited):
    slurm = Slurm()
    leave(1)
    campaign(limited, "large", 36000, 3600)
    campaign(limited, "small", 1800)
    tick(slurm)
    assert [(name, seconds) for name, seconds, _ in slurm.jobs] == [("t1", 3600)]
    waiting = task("large")
    assert waiting["state"] == "waiting" and waiting["attempt"] == 0
    assert waiting["error"] == ("waits for hours of the allocation: it needs 5.00 h in gpuA40x4, and 1.00 h are free on delta, so 4.00 h are missing. "
                                "It starts when enough hours are free. A time limit that fits now: 120 minutes in gpuA40x4, 60 minutes in gpuA100x4")
    assert "allocation" in task("small")["error"]
    leave(20)
    tick(slurm)
    assert [(name, seconds) for name, seconds, _ in slurm.jobs[1:]] == [("t0", 36000), ("t0", 1800)]
    assert task("large")["error"] is None


def test_only_the_partitions_that_fit_are_requested(limited):
    slurm = Slurm()
    leave(0.6)
    campaign(limited, "one", 3600)
    tick(slurm)
    assert slurm.jobs == [("t0", 3600, ["gpuA40x4"])]


def test_the_limit_decreases_only_when_the_hours_are_not_sufficient(limited, monkeypatch):
    earlier_runs(monkeypatch, *[600] * 5)
    slurm = Slurm()
    leave(1)
    campaign(limited, "enough", 3600)
    tick(slurm)
    slurm.end("COMPLETED", 600)
    tick(slurm)
    leave(0.3)
    campaign(limited, "short", 3600)
    tick(slurm)
    assert [seconds for _, seconds, _ in slurm.jobs] == [3600, 900]
    assert task("short")["spec"]["resources"]["walltime_seconds"] == 3600


def test_a_job_that_reaches_the_shorter_limit_runs_again_with_the_declared_limit(limited, monkeypatch):
    earlier_runs(monkeypatch, *[600] * 5)
    slurm = Slurm()
    leave(0.3)
    campaign(limited, "one", 3600)
    tick(slurm)
    slurm.end("TIMEOUT", 930)
    tick(slurm)
    assert task("one")["state"] == "waiting" and len(slurm.jobs) == 1 and "allocation" in task("one")["error"]
    leave(2)
    tick(slurm)
    assert [seconds for _, seconds, _ in slurm.jobs] == [900, 3600] and task("one")["attempt"] == 2
    slurm.end("TIMEOUT", 3630)
    tick(slurm)
    assert task("one")["state"] == "failed" and len(slurm.jobs) == 2


def test_earlier_runs_are_those_of_the_same_model_class_and_cluster(limited, monkeypatch):
    monkeypatch.setattr(hardware_class, "attestation_problem", lambda *_: None)
    slurm = Slurm()
    leave(100)
    campaign(limited, "one", 3600)
    tick(slurm)
    slurm.end("COMPLETED", 432)
    tick(slurm)
    assert task("one")["state"] == "completed"
    assert on("delta", store.run_seconds, "neutral-v1") == [432]
    assert on("delta", store.run_seconds, "other") == [] and store.run_seconds("neutral-v1") == []


def test_a_cluster_without_a_limit_does_not_use_the_rule(limited, setup, monkeypatch):
    monkeypatch.setattr(allocation, "fit", None)
    campaigns.create(setup[0])
    slurm = Slurm()
    worker_pass.tick(None, slurm)
    assert len(slurm.jobs) == 1 and slurm.jobs[0][1] == setup[0]["tasks"][0]["resources"]["walltime_seconds"]
