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
    def task(state, observed_at=None, elapsed=None):
        observation = observed_at and {"observed_at": observed_at, **({} if elapsed is None else {"elapsed_seconds": elapsed})}
        return {"state": state, "observation": observation, "spec": {"resources": HOUR}}
    tasks = [task("submitting"), task("accepted"), task("running", "2026-01-01T12:00:01+00:00"), task("running", "2026-01-01T12:10:00+00:00", 3600)]
    assert allocation.free_hours(OBSERVED, SETTINGS, lambda: tasks) == 238 - 3
    assert allocation.free_hours({**OBSERVED, "allocation": None}, SETTINGS, None) is None


@pytest.mark.parametrize("observation, counted", [
    ({"state": "RUNNING", "observed_at": "2026-01-01T12:05:00+00:00"}, True),
    ({"state": "RUNNING", "observed_at": "2026-01-01T12:05:00+00:00", "elapsed_seconds": 60}, True),
    ({"state": "RUNNING", "observed_at": "2026-01-01T12:05:00+00:00", "elapsed_seconds": 600}, False),
    ({"state": "RUNNING", "observed_at": "2026-01-01T11:59:00+00:00"}, False),
    ({"state": "RUNNING", "observed_at": "2026-01-01T12:05:00+00:00", "elapsed_seconds": 60, "start": "2026-01-01T06:04:00"}, True),
    ({"state": "RUNNING"}, True),
], ids=["squeue-only", "started-after", "started-before", "seen-before-the-survey", "start-in-cluster-time", "no-time"])
def test_a_running_job_counts_until_the_survey_can_include_it(observation, counted):
    """squeue gives no start, and sacct gives the time of the cluster without a zone."""
    running = {"state": "running", "observation": observation, "spec": {"resources": HOUR}}
    assert allocation.free_hours(OBSERVED, SETTINGS, lambda: [running]) == 238 - counted


@pytest.mark.parametrize("granted, charged", [
    ({"walltime_seconds": 900, "partitions": ["gpuA40x4"]}, 0.125),
    ({"walltime_seconds": 900, "partitions": ["gpuA100x4", "gpuA40x4"]}, 0.25),
    ({"walltime_seconds": 3600, "partitions": ["gpuA40x4"]}, 0.5),
    (None, 1),
], ids=["shorter-cheap", "shorter-both", "declared-cheap", "older-attempt"])
def test_a_job_in_slurm_costs_its_granted_limit_in_its_partitions(granted, charged):
    pending = {"state": "accepted", "observation": None, "granted": granted, "spec": {"resources": HOUR}}
    assert allocation.free_hours(OBSERVED, SETTINGS, lambda: [pending]) == 238 - charged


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


def test_a_job_with_a_shorter_limit_leaves_its_rest_to_the_next_job(limited, monkeypatch):
    earlier_runs(monkeypatch, *[600] * 5)
    slurm = Slurm()
    leave(0.45)
    campaign(limited, "short", 3600)
    tick(slurm)
    assert slurm.jobs == [("t0", 900, ["gpuA100x4", "gpuA40x4"])]
    campaign(limited, "next", 1200)
    tick(slurm)
    assert slurm.jobs[1] == ("t0", 1200, ["gpuA40x4"]) and task("next")["state"] == "accepted"
    granted = {"walltime_seconds": 900, "partitions": ["gpuA100x4", "gpuA40x4"]}
    assert task("short")["granted"] == granted and store.read("short")["attempts"][0]["receipt"]["job_id"] == "1"


def test_an_uncertain_submission_keeps_its_granted_limit(limited, monkeypatch):
    earlier_runs(monkeypatch, *[600] * 5)
    slurm = Slurm()
    monkeypatch.setattr(slurm, "submit", lambda *_: (_ for _ in ()).throw(RuntimeError("connection lost")))
    leave(0.45)
    campaign(limited, "short", 3600)
    tick(slurm)
    [row] = on("delta", store.tasks_in_states, ["uncertain"])
    assert row["granted"] == {"walltime_seconds": 900, "partitions": ["gpuA100x4", "gpuA40x4"]}


def test_a_lower_limit_of_slurm_uses_up_the_attempts(setup):
    """Only a limit that this controller made shorter gives an attempt that max_attempts does not count."""
    spec, _ = setup
    campaigns.create({**spec, "max_attempts": 1})
    slurm = FakeSlurm()
    worker_pass.tick(None, slurm)
    declared = spec["tasks"][0]["resources"]["walltime_seconds"]
    name = slurm.submissions[-1][0]
    slurm.observations[name] = {"job_id": "123", "state": "TIMEOUT", "exit_code": "0:0", "elapsed_seconds": declared // 2}
    worker_pass.tick(None, slurm)
    assert store.read("study")["tasks"][0]["state"] == "failed" and len(slurm.submissions) == 1
    assert store.read("study")["tasks"][0]["granted"]["walltime_seconds"] == declared


def test_an_attempt_without_a_record_keeps_the_older_rule():
    from controller import campaign_lifecycle as lifecycle
    older = {"spec": {"resources": HOUR}}
    timeout = {"state": "TIMEOUT", "elapsed_seconds": 930}
    assert lifecycle.ran_out_of_shorter_limit(older, timeout)
    assert not lifecycle.ran_out_of_shorter_limit({**older, "granted": {"walltime_seconds": 3600, "partitions": ["gpu"]}}, timeout)
    assert lifecycle.ran_out_of_shorter_limit({**older, "granted": {"walltime_seconds": 900, "partitions": ["gpu"]}}, timeout)


def test_a_cancelled_task_does_not_say_that_it_starts(limited):
    slurm = Slurm()
    leave(0.1)
    campaign(limited, "large", 36000)
    tick(slurm)
    assert "It starts when enough hours are free" in task("large")["error"]
    on("delta", campaigns.cancel, "large", slurm)
    ended = task("large")
    assert ended["state"] == "cancelled" and ended["error"] == "cancelled while it waited for hours of the allocation"
