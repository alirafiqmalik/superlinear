"""Uploads run apart from the Worker pass: nothing waits for them, and nothing they can still write is given away."""
import copy
import json
import os
import signal
import subprocess
import threading
import time
from datetime import datetime, timezone
from pathlib import Path

import pytest

import worker_pass
from controller import campaign_lifecycle as lifecycle, campaign_store as store, campaigns, cluster_access, events, managed_storage, staging
from controller.campaign_contract import CampaignError
from controller.campaign_slurm import SlurmAdapter
from controller.http import Request, handle
from test_campaigns import FakeClock, FakeSlurm, setup  # noqa: F401


class Upload(FakeSlurm):
    """An adapter whose uploads wait for release, or fail, and whose remote writers can outlive them."""

    def __init__(self, failing=(), blocked=()):
        super().__init__()
        self.failing, self.blocked = set(failing), set(blocked)
        self.order, self.writing, self.checks = [], False, []
        self.started, self.release = threading.Semaphore(0), threading.Event()

    def stage(self, campaign):
        self.order.append(campaign["id"])
        self.started.release()
        if campaign["id"] in self.blocked:
            assert self.release.wait(30)
        if campaign["id"] in self.failing:
            cluster_access.LocalShell().run("true", timeout=10)
            raise RuntimeError("remote bundle verification failed: tar: private-data.tar: Cannot open")
        return super().stage(campaign)

    def writers_stopped(self, fences):
        self.checks.append(fences)
        return not self.writing


def accept(spec, *identities, distinct=False):
    for identity in identities:
        value = copy.deepcopy(spec)
        value["campaign_id"] = identity
        if distinct:
            (Path(value["bundle"]["path"]) / "run.py").write_text(f"print('{identity}')\n")
        campaigns.create(value)


def reserve(identity, size=1000):
    """Give an accepted campaign a quota pool and a storage budget, as placement would."""
    with store._write() as con:
        con.execute("UPDATE campaigns SET spec=json_set(spec,'$.backend.quota_pool','pool','$.storage_bytes',?) WHERE id=?", (size, identity))


@pytest.fixture
def uploading(setup):
    """The study campaign, with its upload in progress in a Stager thread."""
    spec, _ = setup
    accept(spec, "study")
    reserve("study")
    fake = Upload(blocked=["study"])
    thread = threading.Thread(target=staging.stage_next, args=(0, fake), daemon=True)
    thread.start()
    assert fake.started.acquire(timeout=10)
    yield spec, fake, thread
    fake.release.set()
    thread.join(10)
    assert not thread.is_alive()


def finish(fake, thread):
    fake.release.set()
    thread.join(10)


def promptly(function):
    """Run a request that must not wait for the upload."""
    result = {}
    thread = threading.Thread(target=lambda: result.update(value=function()), daemon=True)
    thread.start()
    thread.join(5)
    assert not thread.is_alive(), "the request waited for the upload"
    return result["value"]


def test_nothing_waits_for_an_upload(uploading):
    spec, fake, thread = uploading
    other = {**copy.deepcopy(spec), "campaign_id": "other"}
    assert promptly(lambda: handle(Request("POST", "/api/v1/campaigns", body=json.dumps(other).encode())).status) == 202
    store.record_staged("other", {})
    promptly(lambda: campaigns.tick(adapter=fake))
    fake.terminal()
    promptly(lambda: campaigns.tick(adapter=fake))
    assert store.read("other")["state"] == "completed"
    assert store.read("study")["tasks"][0]["state"] == "waiting"
    finish(fake, thread)
    campaigns.tick(adapter=fake)
    assert store.read("study")["tasks"][0]["state"] == "accepted" and store.staging_claims() == {}


def test_a_cancel_wins_over_an_upload_and_keeps_its_storage_until_it_ends(uploading):
    _, fake, thread = uploading
    digest = store.read("study")["spec"]["bundle_manifest"]["sha256"]
    assert promptly(lambda: campaigns.cancel("study", adapter=fake))["state"] == "cancelled"
    assert store.storage_reservations()["pool"] == 1000 and digest in store.storage_references()[1]
    finish(fake, thread)
    campaigns.tick(adapter=fake)
    study = store.read("study")
    assert study["staged"] == 0 and not fake.submissions and study["error"] is None
    assert not store.storage_reservations().get("pool") and store.staging_claims() == {}
    assert "source_staged" not in {event["kind"] for event in store.results("study")["events"]}


def test_uploads_run_at_once_up_to_the_setting(setup):
    spec, _ = setup
    campaigns.configure({"max_concurrent_stagings": 2})
    accept(spec, "a", "b", "c", distinct=True)
    fake = Upload(blocked=["a", "b", "c"])
    threads = [threading.Thread(target=staging.stage_next, args=(slot, fake), daemon=True) for slot in range(3)]
    for thread in threads:
        thread.start()
    assert fake.started.acquire(timeout=10) and fake.started.acquire(timeout=10)
    threads[2].join(10)
    assert sorted(fake.order) == ["a", "b"] and set(store.staging_claims()) == {"a", "b"}
    assert staging.stage_next(0, fake) is None, "a second owner of the slot, as another controller process would be"
    finish(fake, threads[0])
    threads[1].join(10)
    assert staging.stage_next(1, fake) == "c"


def test_campaigns_with_the_same_source_do_not_upload_it_at_once(uploading):
    spec, fake, thread = uploading
    accept(spec, "same-source")
    assert staging.stage_next(1, fake) is None
    finish(fake, thread)
    assert staging.stage_next(1, fake) == "same-source"


def test_the_queue_is_first_ready_first_served(setup):
    """A failed upload rejoins the queue when its backoff ends: it delays no campaign that was ready
    before, and later campaigns do not pass it."""
    spec, _ = setup
    campaigns.configure({"retry_backoff_seconds": 60})
    clock = FakeClock(wall=time.time() + 5)
    accept(spec, "failing", "healthy")
    fake = Upload(failing=["failing"])
    assert [staging.stage_next(adapter=fake, clock=clock) for _ in range(3)] == ["failing", "healthy", None]
    accept(spec, "late")
    with store._write() as con:
        con.execute("UPDATE campaigns SET created_at=? WHERE id='late'",
                    (datetime.fromtimestamp(clock.now + 90, timezone.utc).isoformat(),))
    clock.now += 100
    assert [staging.stage_next(adapter=fake, clock=clock) for _ in range(3)] == ["failing", "late", None]


def test_backoff_doubles_to_its_cap_survives_a_restart_and_ends_with_success(setup):
    spec, _ = setup
    accept(spec, "study")
    waits = []
    for _ in range(6):
        store.record_stage_failure("study", "down", 0.0, 60, staging.BACKOFF_CAP_SECONDS)
        store._prepared.clear()
        waits.append(store.read("study")["stage_retry_at"])
    assert waits == [60, 120, 240, 480, 600, 600]
    assert store.record_staged("study", {})
    study = store.read("study")
    assert (study["stage_failures"], study["stage_retry_at"], study["error"]) == (0, 0, None)


def test_the_reply_shows_an_active_backoff_without_the_detail(setup):
    spec, _ = setup
    campaigns.configure({"retry_backoff_seconds": 600})
    accept(spec, "study")
    shown = lambda: json.loads(handle(Request("GET", "/api/v1/campaigns/study")).body)["campaign"]["stage_backoff"]
    assert shown() is None
    staging.stage_next(adapter=Upload(failing=["study"]))
    assert shown()["failures"] == 1 and shown()["reason"] == "upload failed" and "private-data" not in json.dumps(shown())
    campaigns.cancel("study", adapter=FakeSlurm())
    assert shown() is None
    study = store.read("study")
    assert (study["stage_retry_at"], study["stage_failures"]) == (0, 0)


@pytest.mark.parametrize("error,public", [
    ("stage: scratch has insufficient quota after headroom", "scratch capacity"),
    ("stage: Command '['ssh']' timed out after 900 seconds", "upload timed out"),
    ("stage: scratch lease does not cover the attempt", "lease unavailable"),
    ("stage: managed asset IMAGE publication failed", "asset verification failed"),
    ("stage: tar: /private/file", "upload failed"), ("reconcile: quota", "upload failed"), (None, "upload failed"),
])
def test_public_reasons(error, public):
    assert staging.reason(error) == public and public in staging.REASONS


def test_a_failed_upload_keeps_its_claim_while_a_remote_writer_runs(setup):
    spec, _ = setup
    accept(spec, "study")
    reserve("study")
    fake, clock = Upload(failing=["study"]), FakeClock(wall=time.time())
    fake.writing = True
    assert staging.stage_next(adapter=fake, clock=clock) == "study"
    campaigns.cancel("study", adapter=fake)
    assert staging.stage_next(adapter=fake, clock=clock) is None
    assert store.storage_reservations()["pool"] == 1000
    digest = store.read("study")["spec"]["bundle_manifest"]["sha256"]
    assert fake.checks[-1] == [f"/work/pi_test/controller/source-cache/locks/{digest}.lock"]
    fake.writing = False
    staging.stage_next(adapter=fake, clock=clock)
    assert store.staging_claims() == {} and not store.storage_reservations().get("pool")


def test_a_crash_leaves_a_claim_that_the_next_owner_of_the_slot_ends(setup):
    spec, _ = setup
    accept(spec, "study")
    writer = subprocess.Popen(["sleep", "60"], start_new_session=True)
    threading.Thread(target=writer.wait, daemon=True).start()
    assert store.claim_staging("study", 2, 1.0, ["/remote/lock"])
    store.add_staging_process("study", writer.pid, cluster_access.process_start(writer.pid))
    fake = Upload()
    assert staging.stage_next(0, fake) is None, "slot 2 owns the claim"
    assert staging.stage_next(2, fake) == "study"
    assert writer.wait(5) is not None and store.read("study")["staged"] == 1
    assert any(entry["kind"] == "staging-claim-cleared" for entry in events.recent(20))


def test_any_stager_ends_an_abandoned_claim_while_its_slot_uploads(setup):
    """Slot 0 failed "first" and went on to a long upload. The claim of "first" does not wait for that."""
    spec, _ = setup
    accept(spec, "first", "second", distinct=True)
    fake, clock = Upload(failing=["first"], blocked=["second"]), FakeClock(wall=time.time())
    fake.writing = True
    assert staging.stage_next(0, fake, clock) == "first"
    thread = threading.Thread(target=staging.stage_next, args=(0, fake, clock), daemon=True)
    thread.start()
    assert fake.started.acquire(timeout=10) and fake.started.acquire(timeout=10)
    fake.failing.clear()
    clock.now += 700
    assert staging.stage_next(1, fake, clock) is None, "a remote writer of the first upload still runs"
    fake.writing = False
    assert staging.stage_next(1, fake, clock) == "first"
    assert store.read("first")["staged"] == 1 and list(store.staging_claims()) == ["second"]
    fake.release.set()
    thread.join(10)
    assert store.staging_claims() == {}


def test_a_claim_that_cannot_be_checked_does_not_stop_other_uploads(setup):
    spec, _ = setup
    accept(spec, "first", "second", distinct=True)
    fake = Upload(failing=["first"])
    fake.writers_stopped = lambda fences: (_ for _ in ()).throw(ValueError("bad host"))
    assert staging.stage_next(0, fake) == "first" and staging.stage_next(0, fake) == "second"
    assert list(store.staging_claims()) == ["first"]


def test_only_one_stager_checks_abandoned_claims_at_a_time(setup):
    spec, _ = setup
    accept(spec, "study")
    assert store.claim_staging("study", 0, 1.0)
    store.abandon_staging("study")
    fake = Upload()
    with staging._owned("recovery") as owned:
        assert owned
        assert staging.stage_next(1, fake) is None
        assert list(store.staging_claims()) == ["study"]
        assert fake.checks == []
    assert staging.stage_next(1, fake) == "study"
    assert store.staging_claims() == {}


def test_a_renewed_lease_can_stage_without_waiting_for_backoff(setup, monkeypatch):
    spec, _ = setup
    accept(spec, "study")
    fake, clock = Upload(), FakeClock(wall=time.time())

    def refuse(*args):
        raise CampaignError("scratch lease does not cover the attempt")

    with monkeypatch.context() as patch:
        patch.setattr(managed_storage, "refresh_lease", refuse)
        assert staging.stage_next(adapter=fake, clock=clock) is None
    assert fake.order == []
    assert store.read("study")["stage_retry_at"] == 0
    assert staging.stage_next(adapter=fake, clock=clock) == "study"
    assert fake.order == ["study"]


def test_a_lowered_setting_still_recovers_the_claims_of_the_slots_above_it(setup):
    spec, _ = setup
    campaigns.configure({"max_concurrent_stagings": 1})
    accept(spec, "study")
    assert store.claim_staging("study", 5, 1.0)
    assert staging.stage_next(5, Upload()) is None and store.staging_claims() == {}


def test_a_result_that_the_journal_cannot_record_is_staged_again(setup, monkeypatch):
    spec, _ = setup
    accept(spec, "study")
    fake = Upload()
    with monkeypatch.context() as patch:
        patch.setattr(store, "record_staged", lambda *args: (_ for _ in ()).throw(RuntimeError("journal is read-only")))
        with pytest.raises(RuntimeError, match="read-only"):
            staging.stage_next(adapter=fake)
    assert store.read("study")["staged"] == 0
    assert staging.stage_next(adapter=fake) == "study" and store.read("study")["staged"] == 1


def test_an_asset_replacement_is_reserved_under_the_lock_and_uploaded_without_it(uploading, monkeypatch):
    _, fake, _ = uploading
    monkeypatch.setattr(managed_storage, "_fit", lambda *args: "")
    scratch, asset = {"path": "/scratch", "quota_pool": "pool"}, {"sha256": "d" * 64, "size_bytes": 500}
    with store._write() as con:
        con.execute("UPDATE campaigns SET spec=json_set(spec,'$.backend.remote_root','/scratch','$.backend.assets',json(?),"
                    "'$.backend.managed_storage',json(?),'$.result_bytes',0) WHERE id='study'",
                    (json.dumps([{**asset, "cache_hit": True}]), json.dumps({"results": {"quota_pool": "results"}})))
    assert store.storage_reservations()["pool"] == 1000 and store.active_assets("/scratch") == set()
    managed_storage.reserve_asset_replacement("study", scratch, asset, "/scratch/lock", None)
    with campaigns.lock():
        pass
    campaigns.cancel("study", adapter=fake)
    assert store.storage_reservations()["pool"] == 1500
    assert store.active_assets("/scratch") == {"d" * 64}
    assert "/scratch/lock" in store.staging_claims()["study"]["fences"]


def test_acceptance_and_staging_wake_the_threads_that_wait_for_them(setup, monkeypatch):
    """No step waits for a poll: with an hour between polls, an accepted campaign is submitted at once."""
    spec, _ = setup
    campaigns.configure({"poll_seconds": 3600})
    fake = FakeSlurm()
    monkeypatch.setattr(campaigns, "slurm_adapter", lambda *args, **kwargs: fake)
    stop = threading.Event()
    worker = campaigns.Worker(adapter=fake, refresh_catalog=lambda: None, stop=stop)
    threads = [threading.Thread(target=worker.run, daemon=True), threading.Thread(target=staging.run, args=(stop, 0), daemon=True)]
    for thread in threads:
        thread.start()
    time.sleep(0.5)
    accept(spec, "study")
    deadline = time.monotonic() + 10
    while not fake.submissions and time.monotonic() < deadline:
        time.sleep(0.05)
    stop.set()
    campaigns.pass_wanted.set()
    campaigns.upload_wanted.set()
    for thread in threads:
        thread.join(10)
        assert not thread.is_alive()
    assert len(fake.submissions) == 1


def test_one_slurm_query_serves_every_campaign_and_holds_no_lock(setup):
    spec, _ = setup
    fake, queries = FakeSlurm(), []

    def observe(since, tasks):
        queries.append(sorted(task["campaign_id"] for task in tasks))
        campaigns.cancel("c", adapter=fake)
        return {task["job_name"]: {"job_id": "123", "state": "RUNNING"} for task in tasks}

    accept(spec, "a", "b", "c")
    worker_pass.tick(adapter=fake)
    fake.observe = observe
    campaigns.tick(adapter=fake)
    assert queries == [["a", "b", "c"]]
    assert [store.read(name)["tasks"][0]["state"] for name in "abc"] == ["running", "running", "cancelling"]


def test_an_answer_for_an_earlier_record_of_the_task_is_not_used(setup):
    spec, _ = setup
    accept(spec, "study")
    fake = FakeSlurm()
    worker_pass.tick(adapter=fake)

    def observe(since, tasks):
        store.record_transition("study", "model-a", lifecycle.RUNNING, job_id="123", error=None)
        return {}

    fake.observe = observe
    campaigns.tick(adapter=fake)
    assert store.read("study")["tasks"][0]["state"] == "running"


def test_one_ambiguous_job_name_fails_only_its_campaign(setup):
    spec, _ = setup
    accept(spec, "a", "b")
    fake = FakeSlurm()
    worker_pass.tick(adapter=fake)
    names = {name.split("-")[0]: name for name, _ in fake.submissions}
    rows = [f"{job}|{name}|RUNNING|None|n1|N/A" for job, name in ((1, names["a"]), (2, names["a"]), (3, names["b"]))]

    class Canned:
        def run(self, command, *, timeout, input=None):
            return subprocess.CompletedProcess([], 0, "QUEUE\n" + "\n".join(rows) + "\nACCOUNTING\n", "")

    fake.observe = SlurmAdapter({}, transport=Canned()).observe
    campaigns.tick(adapter=fake)
    assert store.read("a")["error"] == "reconcile: multiple scheduler jobs match one submission intent"
    assert store.read("b")["tasks"][0]["state"] == "running" and store.read("b")["error"] is None


def test_a_query_that_one_attempt_breaks_holds_back_no_other(setup):
    spec, _ = setup
    names = [f"c{i}" for i in range(8)]
    accept(spec, *names)
    fake = FakeSlurm()
    campaigns.configure({"max_new_tasks_per_pass": 8})
    for _ in names:
        worker_pass.tick(adapter=fake)
    assert len(fake.submissions) == 8
    queries = []

    def observe(since, tasks, broken=("c2",)):
        queries.append(len(tasks))
        if any(task["campaign_id"] in broken for task in tasks):
            raise RuntimeError("scheduler observation failed: sacct timed out")
        return {task["job_name"]: {"job_id": str(task["job_id"]), "state": "RUNNING"} for task in tasks}

    fake.observe = observe
    campaigns.tick(adapter=fake)
    assert queries == [8, 4, 4, 2, 2, 1, 1]
    assert [name for name in names if store.read(name)["error"]] == ["c2"]
    assert all(store.read(name)["tasks"][0]["state"] == "running" for name in names if name != "c2")
    queries.clear()
    fake.observe = lambda since, tasks: observe(since, tasks, names)
    campaigns.tick(adapter=fake)
    assert queries == [8, 4, 4], "when Slurm answers nothing, the search ends"
    assert all(store.read(name)["error"].startswith("reconcile: ") for name in names)


def test_a_campaign_that_is_not_staged_gets_no_placement(setup, monkeypatch):
    """The lease error of a Stager and a placement error of the Worker must not replace each other at each poll."""
    spec, _ = setup
    accept(spec, "study")
    monkeypatch.setattr(campaigns.planner, "select", lambda *args, **kwargs: pytest.fail("placement ran"))
    campaigns.tick(adapter=FakeSlurm())
    assert store.read("study")["error"] is None


def test_a_cancelled_campaign_ends_all_its_jobs_with_one_call(setup):
    spec, _ = setup
    spec["tasks"].append({**copy.deepcopy(spec["tasks"][0]), "task_id": "model-b"})
    accept(spec, "study")
    fake = FakeSlurm()
    worker_pass.tick(adapter=fake)
    fake.observations = {name: {"job_id": str(number), "state": "RUNNING"} for number, (name, _) in enumerate(fake.submissions, 1)}
    campaigns.cancel("study", adapter=fake)
    fake.cancelled.clear()
    campaigns.tick(adapter=fake)
    assert fake.cancelled == [["1", "2"]]


def test_a_timed_out_upload_command_leaves_no_local_writer(tmp_path):
    late, started = tmp_path / "late", []
    with cluster_access.tracked(lambda *process: started.append(process)), pytest.raises(subprocess.TimeoutExpired):
        cluster_access.LocalShell().run(f"(sleep 1.5; echo late > {late}) & wait", timeout=0.5)
    time.sleep(2)
    assert started[0][1] is not None and not late.exists()


def test_writers_stopped_tries_each_remote_lock_without_waiting(tmp_path):
    held, free = tmp_path / "held.lock", tmp_path / "free.lock"
    free.touch()
    holder = subprocess.Popen(["flock", str(held), "sh", "-c", f"touch {tmp_path}/ready; sleep 30"], start_new_session=True)
    adapter = SlurmAdapter({}, transport=cluster_access.LocalShell())
    try:
        while not (tmp_path / "ready").exists():
            time.sleep(0.02)
        assert not adapter.writers_stopped([str(free), str(held)])
        assert adapter.writers_stopped([str(free), str(tmp_path / "missing.lock")])
    finally:
        os.killpg(holder.pid, signal.SIGKILL)
        holder.wait()
    assert adapter.writers_stopped([str(held)])


def test_a_journal_from_0_31_gains_the_staging_columns(setup):
    spec, _ = setup
    accept(spec, "study")
    with store._write() as con:
        con.execute("DROP TABLE staging_claims")
        con.execute("ALTER TABLE campaigns DROP COLUMN stage_retry_at")
        con.execute("ALTER TABLE campaigns DROP COLUMN stage_failures")
    store._prepared.clear()
    assert store.staging_queue(time.time()) == ["study"] and store.staging_claims() == {}
