"""A job starts as early as the remaining hours permit: as declared, with a shorter limit, or later by itself."""
import copy
import json
from datetime import datetime, timezone

import pytest

import worker_pass
from controller import allocation, campaign_lifecycle as lifecycle, campaign_store as store, campaigns, catalog, cluster_access, hardware_class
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
    (0.3, [1000, *[100] * 4], (["gpuA40x4"], 1500, pytest.approx(5 / 24))),
    (0.3, [100] * 4, None),
    (0.3, [2300] * 5, None),
    (0.1, [100] * 5, None),
    (-1, [100] * 5, None),
], ids=["fits", "cheaper-partition", "shorter", "one-and-a-half-times-the-longest", "too-few-runs", "not-shorter", "too-few-hours", "overdrawn"])
def test_the_declared_limit_comes_first_then_a_shorter_one(free, earlier, expected):
    assert allocation.fit(HOUR, ["gpuA100x4", "gpuA40x4"], OBSERVED, SETTINGS, free, lambda: earlier) == expected


def attempt(observation=None, granted=None):
    return {"resources": HOUR, "granted": granted, "observation": observation}


def test_free_hours_leave_out_what_the_survey_includes():
    attempts = [attempt(), attempt({"state": "PENDING"}), attempt({"state": "RUNNING", "seen_at": "2026-01-01T12:00:01+00:00"}),
                attempt({"state": "RUNNING", "seen_at": "2026-01-01T11:59:00+00:00"})]
    assert allocation.free_hours(OBSERVED, SETTINGS, lambda survey: attempts) == 238 - 3
    assert allocation.free_hours({**OBSERVED, "allocation": None}, SETTINGS, None) is None


@pytest.mark.parametrize("observation, charged", [
    ({"state": "RUNNING", "observed_at": "2026-01-01T13:00:00+00:00", "seen_at": "2026-01-01T12:05:00+00:00"}, 1),
    ({"state": "RUNNING", "observed_at": "2026-01-01T13:00:00+00:00", "seen_at": "2026-01-01T11:59:00+00:00"}, 0),
    ({"state": "CANCELLED", "elapsed_seconds": 1800, "seen_at": "2026-01-01T12:05:00+00:00"}, 0.5),
    ({"state": "RUNNING", "seen_at": "2026-01-01T12:05:00+00:00", "start": "2026-01-01T06:04:00"}, 1),
    ({"state": "RUNNING"}, 1),
], ids=["seen-after", "seen-before", "ended-after", "start-in-cluster-time", "no-time"])
def test_a_job_counts_until_a_survey_that_started_after_the_controller_saw_it(observation, charged):
    assert allocation.free_hours(OBSERVED, SETTINGS, lambda survey: [attempt(observation)]) == 238 - charged


@pytest.mark.parametrize("granted, charged", [
    ({"walltime_seconds": 900, "partitions": ["gpuA40x4"]}, 0.125),
    ({"walltime_seconds": 900, "partitions": ["gpuA100x4", "gpuA40x4"]}, 0.25),
    ({"walltime_seconds": 3600, "partitions": ["gpuA40x4"]}, 0.5),
    (None, 1),
], ids=["shorter-cheap", "shorter-both", "declared-cheap", "older-attempt"])
def test_a_job_in_slurm_costs_its_granted_limit_in_its_partitions(granted, charged):
    assert allocation.free_hours(OBSERVED, SETTINGS, lambda survey: [attempt(granted=granted)]) == 238 - charged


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


def leave(hours, observed_at=None):
    """Set the hours that Slurm reports as free on delta, and the time when the survey started."""
    path = on("delta", catalog.path)
    value = json.loads(path.read_text())
    value["allocation"]["limits"][0].update(limit=hours * 60000, used=0, reserved=0)
    value["observed_at"] = observed_at or value["observed_at"]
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


@pytest.mark.parametrize("error", [RuntimeError("connection lost"), cluster_access.LoginClosed("delta")],
                         ids=["lost-reply", "closed-login"])
def test_an_uncertain_submission_keeps_its_granted_limit(limited, monkeypatch, error):
    earlier_runs(monkeypatch, *[600] * 5)
    slurm = Slurm()
    monkeypatch.setattr(slurm, "submit", lambda *_: (_ for _ in ()).throw(error))
    leave(0.45)
    campaign(limited, "short", 3600)
    tick(slurm)
    [row] = on("delta", store.attempts_for_hours, now())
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
    lower = {**timeout, "elapsed_seconds": 600}
    assert not lifecycle.ran_out_of_shorter_limit({**older, "granted": {"walltime_seconds": 900, "partitions": ["gpu"]}}, lower)


def test_a_cancelled_task_does_not_say_that_it_starts(limited):
    slurm = Slurm()
    leave(0.1)
    campaign(limited, "large", 36000)
    tick(slurm)
    assert "It starts when enough hours are free" in task("large")["error"]
    on("delta", campaigns.cancel, "large", slurm)
    ended = task("large")
    assert ended["state"] == "cancelled" and ended["error"] == "cancelled while it waited for hours of the allocation"


def now():
    return datetime.now(timezone.utc).isoformat()


def test_a_running_job_counts_once_after_a_survey_includes_it(limited):
    """A queue-only observation gets a new time in each pass; the first time that the job ran does not change."""
    slurm = Slurm()
    leave(1, now())
    campaign(limited, "one", 3600)
    tick(slurm)
    running = {"job_id": "1", "state": "RUNNING", "observed_at": now()}
    slurm.observations[slurm.submissions[-1][0]] = running
    tick(slurm)
    leave(1, now())
    campaign(limited, "two", 1800)
    slurm.observations[slurm.submissions[-1][0]] = {**running, "observed_at": now()}
    tick(slurm)
    assert [name for name, _, _ in slurm.jobs] == ["t0", "t0"] and task("two")["state"] == "accepted"


@pytest.mark.parametrize("cancelling", [False, True])
def test_the_first_time_that_slurm_shows_the_job_stays(cancelling):
    first = {"job_id": "1", "state": "RUNNING", "observed_at": "2026-01-01T12:00:00+00:00", "seen_at": "2026-01-01T12:00:00+00:00"}
    before = {"state": "running", "attempt": 1, "observation": first, "spec": {"resources": HOUR}}
    later = {"job_id": "1", "state": "RUNNING", "observed_at": "2026-01-01T13:00:00+00:00"}
    step = lifecycle.observed(before, later, cancelling=cancelling, max_attempts=1, now=0).step
    assert step.fields["observation"]["seen_at"] == "2026-01-01T12:00:00+00:00"
    assert lifecycle.observed({**before, "observation": None}, later, cancelling=cancelling, max_attempts=1, now=0
                              ).step.fields["observation"]["seen_at"] == "2026-01-01T13:00:00+00:00"


def test_a_job_that_ended_after_the_survey_counts_its_use(limited):
    slurm = Slurm()
    leave(1, now())
    campaign(limited, "one", 3600)
    tick(slurm)
    slurm.observations[slurm.submissions[-1][0]] = {"job_id": "1", "state": "FAILED", "exit_code": "1:0", "elapsed_seconds": 2700, "observed_at": now()}
    tick(slurm)
    assert task("one")["state"] == "failed"
    campaign(limited, "two", 3600)
    tick(slurm)
    assert len(slurm.jobs) == 1 and "allocation" in task("two")["error"]
    leave(1, now())
    tick(slurm)
    assert len(slurm.jobs) == 2


def test_the_survey_time_is_the_time_before_the_remote_read(tmp_data_dir):
    class Adapter:
        def probe(self):
            self.inside = now()
            return {"observed_at": now(), "partitions": {}}
    adapter = Adapter()
    value = catalog.refresh(adapter)
    assert value["survey_started_at"] <= adapter.inside < value["observed_at"]


def test_a_refused_submission_leaves_its_hours_to_the_next_job(limited):
    class Refusing(Slurm):
        def submit(self, campaign, task, placement):
            super().submit(campaign, task, placement)
            return {"outcome": "rejected", "error": "sbatch: error: invalid account"} if campaign["id"] == "big" else {"outcome": "accepted", "job_id": "9"}
    slurm = Refusing()
    leave(1)
    campaign(limited, "big", 3600)
    campaign(limited, "small", 1800)
    tick(slurm)
    assert task("big")["state"] == "rejected" and task("small")["state"] == "accepted"


def shortened_then_withdrawn(limited, monkeypatch, max_attempts):
    earlier_runs(monkeypatch, *[600] * 5)
    slurm = Slurm()
    leave(0.3)
    campaign(limited, "one", 3600, max_attempts=max_attempts)
    tick(slurm)
    slurm.end("TIMEOUT", 930)
    tick(slurm)
    assert task("one")["state"] == "waiting" and slurm.jobs == [("t0", 900, ["gpuA100x4", "gpuA40x4"])]
    return slurm


def test_a_task_gets_a_shorter_limit_only_once(limited, monkeypatch):
    """The full-limit intent after a short TIMEOUT is withdrawn after a crash. The TIMEOUT is then no longer
    the current observation, and the task must not get a shorter limit and a free attempt again."""
    slurm = shortened_then_withdrawn(limited, monkeypatch, 1)
    leave(2)
    submit = slurm.submit
    slurm.submit = lambda *_: (_ for _ in ()).throw(RuntimeError("connection lost"))
    tick(slurm)
    assert task("one")["state"] == "uncertain" and task("one")["granted"]["walltime_seconds"] == 3600
    step = lifecycle.withdrawn({"outcome": "withdrawn"}, cancelling=False, now=0)
    on("delta", store.record_transition, "one", "t0", step.state, **step.fields)
    slurm.submit = submit
    leave(0.3)
    tick(slurm)
    assert len(slurm.jobs) == 1 and task("one")["state"] == "waiting" and "allocation" in task("one")["error"]


def test_the_short_attempt_does_not_use_up_an_attempt(limited, monkeypatch):
    slurm = shortened_then_withdrawn(limited, monkeypatch, 2)
    leave(2)
    tick(slurm)
    slurm.end("NODE_FAIL", 60)
    tick(slurm)
    assert task("one")["state"] == "waiting" and task("one")["attempt"] == 2


def test_hours_stay_used_when_the_journal_fails_after_slurm_accepted(limited, monkeypatch):
    slurm = Slurm()
    leave(1)
    campaign(limited, "big", 3600)
    campaign(limited, "small", 1800)
    record = store.record_submission
    def fails_for_big(identity, *args):
        if identity == "big":
            raise OSError("disk full")
        return record(identity, *args)
    monkeypatch.setattr(store, "record_submission", fails_for_big)
    tick(slurm)
    assert [name for name, _, _ in slurm.jobs] == ["t0"] and "allocation" in task("small")["error"]


def test_a_withdrawn_short_intent_does_not_end_the_shorter_limit(limited, monkeypatch):
    earlier_runs(monkeypatch, *[600] * 5)
    slurm = Slurm()
    leave(0.3)
    campaign(limited, "one", 3600)
    submit = slurm.submit
    slurm.submit = lambda *_: (_ for _ in ()).throw(RuntimeError("connection lost"))
    tick(slurm)
    step = lifecycle.withdrawn({"outcome": "withdrawn"}, cancelling=False, now=0)
    on("delta", store.record_transition, "one", "t0", step.state, **step.fields)
    slurm.submit = submit
    tick(slurm)
    assert slurm.jobs == [("t0", 900, ["gpuA100x4", "gpuA40x4"])] and task("one")["shortened"] is None


def test_a_job_that_is_pending_again_has_no_first_run():
    first = {"job_id": "1", "state": "RUNNING", "observed_at": "2026-01-01T12:00:00+00:00", "seen_at": "2026-01-01T12:00:00+00:00"}
    before = {"state": "running", "attempt": 1, "observation": first, "spec": {"resources": HOUR}}
    requeued = {"job_id": "1", "state": "PENDING", "observed_at": "2026-01-01T13:00:00+00:00"}
    step = lifecycle.observed(before, requeued, cancelling=False, max_attempts=1, now=0).step
    assert step.state == "accepted" and "seen_at" not in step.fields["observation"]


def test_an_older_catalog_uses_the_time_of_its_observation():
    started = {**OBSERVED, "survey_started_at": "2026-01-01T11:00:00+00:00"}
    seen = [attempt({"state": "RUNNING", "seen_at": "2026-01-01T11:30:00+00:00"})]
    assert allocation.free_hours(OBSERVED, SETTINGS, lambda survey: seen) == 238
    assert allocation.free_hours(started, SETTINGS, lambda survey: seen) == 237


def test_a_shorter_limit_is_whole_minutes():
    assert allocation.fit(HOUR, ["gpuA40x4"], OBSERVED, SETTINGS, 0.3, lambda: [610] * 5) == (["gpuA40x4"], 900, 0.125)


@pytest.mark.parametrize("free, expected", [(0.13, None), (2 / 15, (["gpuA40x4"], 915, pytest.approx(2 / 15)))], ids=["below", "border"])
def test_a_declared_limit_costs_the_whole_minutes_that_slurm_gives(free, expected):
    """Slurm makes 915 seconds 16 minutes."""
    resources = {**HOUR, "walltime_seconds": 915}
    assert allocation.fit(resources, ["gpuA40x4"], OBSERVED, SETTINGS, free, lambda: []) == expected


def test_the_free_hours_are_not_rounded_up(limited):
    """0.2651 h are free: 16 minutes in gpuA100x4 cost 0.2667 h and do not fit."""
    slurm = Slurm()
    leave(0.2651)
    campaign(limited, "one", 960)
    tick(slurm)
    assert slurm.jobs == [("t0", 960, ["gpuA40x4"])]


def test_granted_has_the_minutes_that_slurm_gives(limited):
    slurm = Slurm()
    leave(1)
    campaign(limited, "one", 915)
    tick(slurm)
    assert task("one")["granted"]["walltime_seconds"] == 960


def test_a_limit_that_an_administrator_lowered_uses_an_attempt():
    granted = {"spec": {"resources": HOUR}, "granted": {"walltime_seconds": 900, "partitions": ["gpu"]}}
    assert not lifecycle.ran_out_of_shorter_limit(granted, {"state": "TIMEOUT", "elapsed_seconds": 870})
    assert lifecycle.ran_out_of_shorter_limit(granted, {"state": "TIMEOUT", "elapsed_seconds": 900})


def balance(unit_minutes):
    limits = [{"owner": "qos", "resource": "billing", "limit": unit_minutes, "used": 0.0, "reserved": 0.0}]
    return {**OBSERVED, "allocation": {"limits": limits, "largest_only": True}}


def test_a_job_that_costs_exactly_the_balance_fits():
    """20 minutes at 500 units cost 10,000 unit-minutes, and 10,000 are free."""
    exact = balance(10000.0)
    free = allocation.free_hours(exact, SETTINGS, lambda survey: [])
    fitted = allocation.fit({**HOUR, "walltime_seconds": 1200}, ["gpuA40x4"], exact, SETTINGS, free, lambda: [])
    assert fitted and fitted[:2] == (["gpuA40x4"], 1200)


def test_an_ended_job_costs_its_exact_seconds():
    ended = attempt({"state": "COMPLETED", "elapsed_seconds": 1, "seen_at": "2026-01-01T12:05:00+00:00"},
                    {"walltime_seconds": 3600, "partitions": ["gpuA40x4"]})
    exact = balance(10000.0)
    assert allocation.free_hours(exact, SETTINGS, lambda survey: [ended]) == pytest.approx(10000 / 60000 - 500 / 3600 / 1000, abs=1e-12)


DECIMAL = {"observed_at": OBSERVED["observed_at"], "partitions": {"whole": {"billing_weights": "CPU=1"}, "tenth": {"billing_weights": "CPU=0.1"}}}
TEN_CPUS = {"cpus": 10, "memory_mb": 1024, "gpu_count": 0}


def decimal(limit, used=0.0, reserved=0.0):
    limits = [{"owner": "qos", "resource": "billing", "limit": limit, "used": used, "reserved": reserved}]
    return {**DECIMAL, "allocation": {"limits": limits, "largest_only": False}}


def test_decimal_prices_fit_the_balance_exactly():
    """120 unit-minutes: 10 minutes at CPU=1 cost 100, and 20 minutes at CPU=0.1 cost 20."""
    observed = decimal(120.0)
    free = allocation.free_hours(observed, SETTINGS, lambda survey: [])
    first = allocation.fit({**TEN_CPUS, "walltime_seconds": 600}, ["whole"], observed, SETTINGS, free, lambda: [])
    second = allocation.fit({**TEN_CPUS, "walltime_seconds": 1200}, ["tenth"], observed, SETTINGS, free - first[2], lambda: [])
    assert first[:2] == (["whole"], 600) and second[:2] == (["tenth"], 1200)


def test_a_decimal_balance_fits_a_job_that_costs_exactly_the_rest():
    observed = decimal(100.0, 80.2, 0.8)
    free = allocation.free_hours(observed, SETTINGS, lambda survey: [])
    assert allocation.fit({"cpus": 1, "memory_mb": 1024, "gpu_count": 0, "walltime_seconds": 1140}, ["whole"], observed, SETTINGS, free, lambda: [])


def test_a_shorter_limit_fits_at_the_exact_border():
    """15 minutes at CPU=0.1 cost 15 unit-minutes, and 100 - 80.2 - 4.8 are free."""
    observed = decimal(100.0, 80.2, 4.8)
    free = allocation.free_hours(observed, SETTINGS, lambda survey: [])
    fitted = allocation.fit({**TEN_CPUS, "walltime_seconds": 3600}, ["tenth"], observed, SETTINGS, free, lambda: [600] * 5)
    assert fitted and fitted[:2] == (["tenth"], 900)


def test_a_large_balance_fits_jobs_that_cost_exactly_all_of_it():
    """100 jobs of 2,161 minutes at 2,000 units cost exactly 432,200,000 unit-minutes."""
    observed = {**decimal(432_200_000.0), "partitions": {"large": {"billing_weights": "CPU=2000"}}}
    free = allocation.free_hours(observed, SETTINGS, lambda survey: [])
    started = 0
    for _ in range(100):
        fitted = allocation.fit({"cpus": 1, "memory_mb": 1024, "gpu_count": 0, "walltime_seconds": 2161 * 60}, ["large"], observed, SETTINGS, free, lambda: [])
        if fitted:
            started, free = started + 1, free - fitted[2]
    assert started == 100
