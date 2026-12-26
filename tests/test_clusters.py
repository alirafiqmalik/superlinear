"""Several clusters: each has its own settings, catalog, limits, locks, and Worker. One journal holds all campaigns."""
import copy
import json
import shutil
import threading
import time

import pytest

import worker_pass
from controller import campaign_store as store, campaigns, cluster_access, clusters, events, managed_storage, scratch_lease, staging
from controller.campaign_contract import CampaignError, Conflict
from controller.campaign_slurm import script
from controller.http import Request, handle
from test_campaigns import FakeSlurm, setup  # noqa: F401

A100 = {"gpu_type": "nvidia_a100", "feature": None, "expected_gpu_name": "NVIDIA A100-SXM4-40GB", "expected_gpu_memory_mb": 40960}
A40 = {"gpu_type": "nvidia_a40", "feature": None, "expected_gpu_name": "NVIDIA A40", "expected_gpu_memory_mb": 46068}
DELTA = {"account": "example-gpu", "qos": "example-gpu", "remote_root": "/work/example/delta-controller-workspace",
         "allowed_partitions": ["gpuA100x4", "gpuA40x4"], "gpu_models": [A100, A40], "manual_login": True}


def http(method, path, body=None, **query):
    response = handle(Request(method, path, {key: [value] for key, value in query.items()}, json.dumps(body).encode() if body else b""))
    return response.status, json.loads(response.body)


def nodes(partition, gpus, features=("work",)):
    return {"name": partition + "-n1", "cpus": 64, "memory_mb": 257000, "features": list(features), "partitions": [partition], "gpus": gpus}


@pytest.fixture
def delta(setup, ssh_tools):
    """The default cluster unity, and delta with an open login. Returns a neutral declaration for delta."""
    spec, catalog = setup
    campaigns.configure(DELTA, "delta")
    entry = {"state": "UP", "allow_accounts": ["ALL"], "max_walltime_seconds": 172800, "preempt_mode": "OFF"}
    campaigns.paths.write_json(campaigns.paths.controller_dir() / "clusters/delta/backend-catalog.json", {
        "observed_at": store.now(), "partitions": {"gpuA100x4": entry, "gpuA40x4": entry, "cpu": entry},
        "nodes": [nodes("gpuA100x4", {"nvidia_a100": 4}), nodes("gpuA40x4", {"nvidia_a40": 4}), nodes("cpu", {})],
        "account": {"qos": ["example-gpu"]}, "qos": {"example-gpu": {}}})
    ssh_tools.respond("ssh -O", {"rc": 0})
    return neutral(spec, "on-delta", cluster="delta")


def neutral(spec, identity, model_class="neutral-v1", **fields):
    spec = {**copy.deepcopy(spec), "campaign_id": identity, **fields}
    spec["tasks"][0].update(model_class=model_class, resources={"gpu_count": 1, "min_gpu_memory_mb": 40000, "walltime_seconds": 3600})
    return spec


def on(cluster, function, *args, **kwargs):
    with clusters.lane(cluster):
        return function(*args, **kwargs)


def test_the_settings_of_a_new_cluster_do_not_change_the_default_cluster(setup, monkeypatch):
    before = (campaigns.paths.controller_dir() / "backend.json").read_bytes()
    monkeypatch.setenv("UNITY_ACCOUNT", "pi_environment")
    status, reply = http("PATCH", "/api/v1/backend", DELTA, cluster="delta")
    assert status == 200 and reply["settings"]["ssh_host"] == "delta" and reply["settings"]["account"] == "example-gpu"
    assert (campaigns.paths.controller_dir() / "backend.json").read_bytes() == before
    assert http("GET", "/api/v1/backend")[1]["settings"]["account"] == "pi_environment"
    reply = http("GET", "/api/v1/backend", cluster="delta")[1]
    assert reply["settings"]["allowed_partitions"] == DELTA["allowed_partitions"] and reply["clusters"] == ["unity", "delta"]
    assert reply["settings"]["cpu_partitions"] == [] and reply["catalog"] == {} and reply["settings"]["account"] == "example-gpu"
    assert http("GET", "/api/v1/backend", cluster="unity")[1]["settings"]["ssh_host"] == "unity"


@pytest.mark.parametrize("changes, message", [
    ({"account": ""}, "is not configured; its first settings need an account"),
    ({"gpu_models": []}, "gpu_models must list 1 to 32"),
    ({"allowed_partitions": []}, "allowed_partitions must contain partition names"),
    ({"remote_root": "/work/example/deltaai-controller-workspace"}, "must be in a directory with the name delta-controller-workspace"),
    ({"storage_locations": [{"path": "/work/example/data", "quota_anchor": "/work/example", "quota_pool": "work", "headroom_bytes": 0, "job_io": True}]},
     "must be in a directory with the name delta-controller-workspace"),
    ({"asset_idle_seconds": 5}, "only the default cluster supports asset_idle_seconds"),
    ({"ssh_host": "unity"}, "each cluster has one name"),
    ({"gpu_models": [A100, {**A40, "feature": "a40"}]}, "for each GPU model or for none"),
    ({"gpu_models": [A100, {**A100, "expected_gpu_memory_mb": 81920}]}, "must not repeat"),
])
def test_incomplete_settings_add_no_cluster(setup, changes, message):
    status, reply = http("PATCH", "/api/v1/backend", {**DELTA, **changes}, cluster="delta")
    assert status == 400 and message in reply["error"]
    assert clusters.names() == ["unity"]


def test_a_cluster_name_cannot_leave_its_directory(setup):
    for name in ("../unity", "a/b", "", "delta;id"):
        with pytest.raises(ValueError):
            campaigns.configure(DELTA, name)
    assert clusters.names() == ["unity"]


def test_the_default_cluster_cannot_take_the_name_of_another_cluster(delta):
    with pytest.raises(CampaignError, match="each cluster has one name"):
        campaigns.configure({"ssh_host": "delta"})


def test_a_declaration_runs_only_on_the_cluster_that_it_names(delta, setup):
    spec, _ = setup
    planned = campaigns.plan(delta)
    assert planned["cluster"] == "delta" and planned["ready"]
    assert planned["tasks"][0]["placement"]["selected_partitions"] == ["gpuA100x4", "gpuA40x4"]
    assert campaigns.plan(spec)["cluster"] == "unity"
    campaign = campaigns.create(delta)
    assert campaign["spec"]["backend"]["ssh_host"] == "delta" and campaign["spec"]["backend"]["manual_login"] is True
    unity, remote = FakeSlurm(), FakeSlurm()
    worker_pass.tick(adapter=unity)
    assert not unity.staged and not unity.submissions
    on("delta", worker_pass.tick, adapter=remote)
    assert remote.staged == 1 and len(remote.submissions) == 1
    worker_pass.tick(adapter=unity)
    assert store.read("on-delta")["tasks"][0]["state"] == "accepted" and not unity.cancelled


def test_a_model_without_a_node_feature_is_selected_by_the_partition(delta):
    campaign = campaigns.create(delta)
    task = campaigns._intent(campaign, campaign["tasks"][0])
    text = script(campaign["spec"]["backend"], campaign, task, {"selected_partitions": ["gpuA100x4", "gpuA40x4"], "qos": "example-gpu"})
    assert "#SBATCH --gres=gpu:1\n" in text and "--constraint" not in text
    assert "#SBATCH --partition=gpuA100x4,gpuA40x4\n" in text and "#SBATCH --qos=example-gpu\n" in text


def test_a_partition_with_another_gpu_is_refused_when_nodes_have_no_gpu_feature(delta):
    path = campaigns.paths.controller_dir() / "clusters/delta/backend-catalog.json"
    value = json.loads(path.read_text())
    value["nodes"].append(nodes("gpuA40x4", {"h200": 8}))
    path.write_text(json.dumps(value))
    placement = campaigns.plan(delta)["tasks"][0]["placement"]
    assert placement["selected_partitions"] == ["gpuA100x4"]
    assert "wrong one" in str(placement["partitions"][1]["reasons"])


def test_a_cluster_without_cpu_partitions_refuses_a_task_without_a_gpu(delta):
    delta["tasks"][0]["resources"] = {"gpu_count": 0, "partitions": ["cpu"]}
    planned = campaigns.plan(delta)
    assert not planned["ready"]
    assert planned["tasks"][0]["placement"]["partitions"][0]["reasons"] == ["this cluster has no partition for a task without a GPU"]


def test_a_cluster_that_does_not_answer_holds_back_only_its_own_campaigns(delta, setup):
    """Delta hangs inside its Worker pass, which holds the lock of delta, and inside an upload."""
    spec, _ = setup
    campaigns.create(delta)
    asked, answer = threading.Event(), threading.Event()

    class Hangs(FakeSlurm):
        def submit(self, campaign, task, placement):
            asked.set()
            assert answer.wait(30)
            return super().submit(campaign, task, placement)

    remote, unity, done = Hangs(), FakeSlurm(), []
    slow = threading.Thread(target=on, args=("delta", worker_pass.tick), kwargs={"adapter": remote})
    slow.start()
    try:
        assert asked.wait(30)

        def unity_work():
            campaigns.create(spec)
            worker_pass.tick(adapter=unity)
            campaigns.configure({"max_active_tasks": 5})
            campaigns.cancel("study", adapter=unity)
            done.append(True)

        quick = threading.Thread(target=unity_work)
        quick.start()
        quick.join(20)
        assert done and slow.is_alive()
        assert len(unity.submissions) == 1 and unity.cancelled == [["123"]]
    finally:
        answer.set()
        slow.join(30)
    assert store.read("on-delta")["tasks"][0]["state"] == "accepted"


def test_a_closed_login_pauses_only_its_cluster_and_uses_up_no_attempt(delta, setup, ssh_tools, monkeypatch):
    spec, _ = setup
    campaigns.create(delta)
    campaigns.create(spec)
    remote, unity = FakeSlurm(), FakeSlurm()
    ssh_tools.respond("ssh -O", {"rc": 255, "stderr": "Control socket connect: No such file or directory\n"})
    worker, other = (campaigns.Worker(adapter=adapter, refresh_catalog=lambda: None) for adapter in (remote, unity))
    for _ in range(3):
        assert on("delta", staging.stage_next, adapter=remote) is None
        assert on("delta", worker.run_pass) is None
    assert staging.stage_next(adapter=unity) == "study" and other.run_pass()["admission_progress"] == 1
    waiting = store.read("on-delta")
    assert waiting["state"] == "accepted" and waiting["error"] is None and waiting["stage_failures"] == 0
    assert waiting["tasks"][0]["attempt"] == 0 and not remote.staged
    messages = [event["message"] for event in events.recent(50) if event["kind"] == "cluster-login"]
    assert messages == ["the login to delta is closed, so its campaigns wait. Run: ssh delta"]
    assert http("GET", "/api/v1/health")[1]["clusters"] == [{"name": "unity", "login": "automatic"}, {"name": "delta", "login": "closed"}]
    with monkeypatch.context() as patch:
        patch.setattr(cluster_access, "login_closed", lambda: pytest.fail("the status starts no login check"))
        assert http("GET", "/api/v1/campaigns/on-delta")[1]["campaign"]["login"] == "The SSH login to delta is closed. Run: ssh delta"
        assert http("GET", "/api/v1/campaigns/study")[1]["campaign"]["login"] is None
    ssh_tools.respond("ssh -O", {"rc": 0})
    assert on("delta", staging.stage_next, adapter=remote) == "on-delta"
    assert on("delta", worker.run_pass)["admission_progress"] == 1
    assert store.read("on-delta")["tasks"][0]["attempt"] == 1
    assert http("GET", "/api/v1/campaigns/on-delta")[1]["campaign"]["login"] is None
    assert http("GET", "/api/v1/health")[1]["clusters"][1]["login"] == "open"


def test_the_doctor_names_the_login_to_open(delta, ssh_tools):
    from controller import mcp_tools
    ssh_tools.respond("ssh -O", {"rc": 255})
    assert "run ssh delta in a terminal" in json.loads(mcp_tools.call("unity_doctor", {})[1])["fix"]
    assert json.loads(mcp_tools.call("unity_backend", {"cluster": "delta"})[1])["settings"]["ssh_host"] == "delta"
    status, text = mcp_tools.call("unity_backend", {"cluster": "deltaai"})
    assert status == 400 and "this controller uses 'unity', 'delta'" in text


def test_each_cluster_has_its_own_limits(delta, setup):
    spec, _ = setup
    campaigns.configure({"max_active_tasks": 1, "max_active_gpus": 1})
    campaigns.configure({"max_active_tasks": 1, "max_active_gpus": 1}, "delta")
    campaigns.create(delta)
    campaigns.create({**copy.deepcopy(delta), "campaign_id": "on-delta-2"})
    campaigns.create(spec)
    remote, unity = FakeSlurm(), FakeSlurm()
    on("delta", worker_pass.tick, adapter=remote)
    worker_pass.tick(adapter=unity)
    assert len(remote.submissions) == len(unity.submissions) == 1


def test_a_model_class_belongs_to_one_cluster(delta, setup):
    spec, _ = setup
    campaigns.create(delta)
    with pytest.raises(Conflict, match="model_class neutral-v1 is locked"):
        campaigns.create(neutral(spec, "same-class"))
    first = campaigns.create(neutral(spec, "unity-class", "unity-v1"))
    assert '"cluster"' not in dict(store.prior_acceptance("x", ["unity-v1"])[1])["unity-v1"]
    assert campaigns.create(neutral(spec, "unity-later", "unity-v1"))["state"] == first["state"]
    with pytest.raises(Conflict, match="model_class unity-v1 is locked"):
        campaigns.create(neutral(spec, "moved", "unity-v1", cluster="delta"))


def test_one_campaign_name_is_accepted_once_when_two_clusters_accept_together(delta, setup, monkeypatch):
    """Both acceptances pass their first check, because each cluster has its own lock."""
    spec, _ = setup
    ready, real, results = threading.Barrier(2, timeout=20), campaigns.planner.fit_to_cluster, []

    def together(specification, live):
        ready.wait()
        return real(specification, live)

    monkeypatch.setattr(campaigns.planner, "fit_to_cluster", together)

    def accept(declaration):
        try:
            results.append(campaigns.create(declaration)["spec"]["backend"]["ssh_host"])
        except Conflict as exc:
            results.append(str(exc))

    threads = [threading.Thread(target=accept, args=(value,)) for value in (
        neutral(spec, "same", "one-v1", cluster="delta"), neutral(spec, "same", "two-v1"))]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(30)
    assert sorted(results)[0] == "campaign_id already identifies a different declaration or source"
    assert sorted(results)[1] == store.read("same")["spec"]["backend"]["ssh_host"]


def test_a_cancel_uses_the_lock_of_the_cluster_of_the_campaign(delta):
    campaigns.create(delta)
    remote, cancelled = FakeSlurm(), []
    on("delta", worker_pass.tick, adapter=remote)
    thread = threading.Thread(target=lambda: cancelled.append(campaigns.cancel("on-delta", adapter=remote)["state"]))
    with campaigns.lock():
        thread.start()
        thread.join(20)
    assert cancelled == ["cancelling"] and remote.cancelled == [["123"]]
    assert clusters.current() is None


def test_a_pool_name_stands_for_one_quota_on_all_clusters(delta, setup, monkeypatch):
    spec, _ = setup

    def place(pool, root, anchor):
        return {"storage_locations": [{"quota_pool": pool, "headroom_bytes": 0, "job_io": True, "path": root, "quota_anchor": anchor}]}
    campaigns.configure(place("work", "/work/pi_test/controller", "/work/pi_test"))
    with pytest.raises(CampaignError, match="another cluster uses the name 'work' for a different quota_pool"):
        campaigns.configure(place("work", DELTA["remote_root"], "/work/example"), "delta")
    campaigns.configure(place("ncsa", DELTA["remote_root"], "/work/example"), "delta")
    with pytest.raises(CampaignError, match="another cluster uses the name 'ncsa'"):
        campaigns.configure(place("ncsa", "/work/pi_test/controller", "/work/pi_test"))
    monkeypatch.setattr(campaigns.storage_placement, "_free_bytes", lambda command, location: 10_000)
    campaigns.create({**spec, "storage_bytes": 4000})
    campaigns.create({**delta, "storage_bytes": 7000})
    assert store.storage_reservations() == on("delta", store.storage_reservations) == {"work": 4000, "ncsa": 7000}
    assert store.claim_staging("on-delta", 0, 1.0) and not store.staging_claims()["on-delta"]["mine"]


def test_every_cluster_gets_its_threads_and_a_new_one_starts_without_a_restart(delta, monkeypatch):
    seen, stopped = {}, threading.Event()

    class Idle:
        def __init__(self):
            self.stop = threading.Event()

        def run(self):
            seen[threading.current_thread().name] = campaigns.settings()["ssh_host"]
            self.stop.wait(30)
            stopped.set()

    monkeypatch.setattr(campaigns, "Worker", Idle)
    monkeypatch.setattr(staging, "run", lambda stop, slot: seen.setdefault(threading.current_thread().name, campaigns.settings()["ssh_host"]))
    monkeypatch.setattr("controller.result_archive.run", lambda *args: None)
    monkeypatch.setattr("controller.asset_store.run", lambda *args: None)
    try:
        campaigns.start()
        workspace = {"remote_root": "/work/example/deltaai-controller-workspace"}
        campaigns.configure({**DELTA, **workspace}, "deltaai")
        campaigns.configure({"poll_seconds": 60}, "deltaai")
        assert [cluster for cluster in campaigns._lanes] == [None, "delta", "deltaai"]
    finally:
        campaigns.stop()
    assert stopped.is_set() and not campaigns._lanes
    expected = {"": "unity", "-delta": "delta", "-deltaai": "deltaai"}
    assert {name: seen["portable-campaigns" + name] for name in expected} == expected
    assert {name: seen["campaign-staging-7" + name] for name in expected} == expected


def test_a_scratch_lease_belongs_to_the_default_cluster(delta):
    assert on("delta", scratch_lease.record) == {}
    assert on("delta", scratch_lease.maintain) is None


def test_a_campaign_of_an_alias_that_is_not_configured_stays_with_the_default_cluster(setup):
    spec, _ = setup
    campaigns.create(spec)
    campaigns.configure({"ssh_host": "renamed"})
    campaigns.configure(DELTA, "delta")
    assert store.identities_excluding(()) == ["study"] and on("delta", store.identities_excluding, ()) == []
    assert store.cluster_of("study") is None


@pytest.mark.parametrize("method, path", [("GET", "/api/v1/campaigns"), ("GET", "/api/v1/storage"), ("POST", "/api/v1/storage/reclaim")])
def test_a_route_for_no_single_cluster_refuses_a_cluster_name(delta, method, path):
    status, reply = http(method, path, {}, cluster="delta")
    assert status == 400 and "only the backend routes accept cluster" in reply["error"]


@pytest.mark.parametrize("manual", [True, False])
def test_a_removed_cluster_follows_the_frozen_login_setting_of_its_campaign(delta, setup, manual):
    campaigns.configure({"manual_login": manual}, "delta")
    campaigns.create(delta)
    shutil.move(campaigns.paths.controller_dir() / "clusters/delta", campaigns.paths.controller_dir() / "removed")
    assert clusters.names() == ["unity"]
    words = " ".join(campaigns.slurm_adapter(store.read("on-delta")).transport._words())
    assert ("ProxyCommand" in words) is manual
    assert "ProxyCommand" not in " ".join(cluster_access.Ssh("telemetry-alias")._words())


def test_two_first_settings_of_a_new_cluster_start_one_lane(delta, monkeypatch):
    started = []

    def start_lane(cluster):
        started.append(cluster)
        time.sleep(0.2)
        campaigns._lanes[cluster] = None
    monkeypatch.setattr(campaigns, "_start_lane", start_lane)
    monkeypatch.setitem(campaigns._lanes, None, None)
    workspace = {**DELTA, "remote_root": "/work/example/deltaai-controller-workspace"}
    threads = [threading.Thread(target=campaigns.configure, args=(workspace, "deltaai")) for _ in range(2)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    campaigns._lanes.pop("deltaai", None)
    assert started == ["deltaai"]


class Closing(FakeSlurm):
    """A cluster whose login closes once, in the middle of one step."""

    def __init__(self):
        super().__init__()
        self.closes = None

    def _step(self, name):
        if self.closes == name:
            self.closes = None
            raise cluster_access.LoginClosed("delta")

    def stage(self, campaign):
        self._step("stage")
        return super().stage(campaign)

    def collect(self, campaign, task):
        self._step("collect")
        self.collected = getattr(self, "collected", 0) + 1
        return super().collect(campaign, task)


def test_a_login_that_closes_during_the_work_costs_nothing(delta):
    campaigns.configure({"max_fetch_attempts": 1}, "delta")
    campaigns.create(delta)
    remote = Closing()
    remote.closes = "stage"
    assert on("delta", staging.stage_next, adapter=remote) is None
    waiting = store.read("on-delta")
    assert waiting["error"] is None and waiting["stage_failures"] == 0 and waiting["stage_retry_at"] == 0
    assert on("delta", staging.stage_next, adapter=remote) == "on-delta"
    worker = campaigns.Worker(adapter=remote, refresh_catalog=lambda: None)
    assert on("delta", worker.run_pass)["admission_progress"] == 1
    remote.terminal()
    remote.closes = "collect"
    on("delta", worker.run_pass)
    task = store.read("on-delta")["tasks"][0]
    assert task["state"] == "fetching" and task["observation"]["fetch_attempts"] == 0, task
    on("delta", worker.run_pass)
    assert remote.collected == 1 and "login" not in (store.read("on-delta")["tasks"][0]["error"] or "")


def test_a_lane_whose_threads_do_not_all_start_stops_the_others(delta, monkeypatch):
    stops = []

    class Idle:
        def __init__(self):
            self.stop = threading.Event()
            stops.append(self.stop)

        def run(self):
            self.stop.wait(30)

    monkeypatch.setattr(campaigns, "Worker", Idle)
    monkeypatch.setattr(staging, "run", lambda stop, slot: stop.wait(30))
    monkeypatch.setattr("controller.result_archive.run", lambda stop, *args: stop.wait(30))
    monkeypatch.delattr("controller.asset_store.run")
    with pytest.raises(AttributeError):
        campaigns._start_lane("delta")
    assert "delta" not in campaigns._lanes and stops[0].is_set()


def test_a_waiting_campaign_of_a_removed_cluster_can_be_cancelled(delta, setup):
    campaigns.create(delta)
    shutil.move(campaigns.paths.controller_dir() / "clusters/delta", campaigns.paths.controller_dir() / "removed")
    campaigns.cancel("on-delta")
    assert store.read("on-delta")["state"] == "cancelled"


def remove(cluster):
    shutil.move(campaigns.paths.controller_dir() / "clusters" / cluster, campaigns.paths.controller_dir() / "removed")


def restore(cluster):
    shutil.move(campaigns.paths.controller_dir() / "removed", campaigns.paths.controller_dir() / "clusters" / cluster)


def test_a_campaign_of_a_removed_cluster_with_a_manual_login_is_in_no_lane(delta, setup):
    """Its records come first in the result queue, and its staged campaign is ready for admission."""
    spec, _ = setup
    remote, unity = FakeSlurm(), FakeSlurm()
    campaigns.create(delta)
    on("delta", staging.stage_next, adapter=remote)
    on("delta", campaigns.Worker(adapter=remote, refresh_catalog=lambda: None).run_pass)
    store.request_archive("on-delta", "model-a", 1)
    campaigns.create({**delta, "campaign_id": "later"})
    on("delta", staging.stage_next, adapter=remote)
    remove("delta")
    campaigns.create(spec)
    assert staging.stage_next(adapter=unity) == "study"
    campaigns.Worker(adapter=unity, refresh_catalog=lambda: None).run_pass()
    store.request_archive("study", "model-a", 1)
    waiting = store.read("later")
    assert len(unity.submissions) == 1 and waiting["tasks"][0]["attempt"] == 0 and waiting["error"] is None
    assert store.identities_excluding(()) == ["study"]
    assert [record["campaign_id"] for record in store.archive_queue(("pending",), limit=1)] == ["study"]
    assert http("GET", "/api/v1/campaigns/later")[1]["campaign"]["login"] == (
        "The cluster delta is not configured, so the campaign waits until it is configured again.")
    restore("delta")
    assert on("delta", store.identities_excluding, ()) == ["on-delta", "later"]
    assert http("GET", "/api/v1/campaigns/later")[1]["campaign"]["login"] is None


def test_a_cancel_of_a_job_on_a_removed_cluster_waits_for_the_cluster(delta):
    campaigns.create(delta)
    remote = FakeSlurm()
    on("delta", staging.stage_next, adapter=remote)
    on("delta", campaigns.Worker(adapter=remote, refresh_catalog=lambda: None).run_pass)
    remove("delta")

    class Closed(FakeSlurm):
        def cancel(self, job_ids):
            raise cluster_access.LoginClosed("delta")
    campaign = campaigns.cancel("on-delta", adapter=Closed())
    assert campaign["state"] == "cancelling" and campaign["error"] is None
    assert "not configured" in http("GET", "/api/v1/campaigns/on-delta")[1]["campaign"]["login"]


def test_a_direct_cancel_at_a_closed_login_records_no_error(delta):
    campaigns.create(delta)
    remote = FakeSlurm()
    on("delta", staging.stage_next, adapter=remote)
    on("delta", campaigns.Worker(adapter=remote, refresh_catalog=lambda: None).run_pass)

    class Closed(FakeSlurm):
        def cancel(self, job_ids):
            raise cluster_access.LoginClosed("delta")
    campaign = campaigns.cancel("on-delta", adapter=Closed())
    assert campaign["state"] == "cancelling" and campaign["error"] is None


@pytest.mark.parametrize("upload, tried", [(False, ["first"]), (True, ["first", "second"])], ids=["staging", "drive"])
def test_a_closed_login_stops_result_staging_but_not_the_drive_upload(tmp_data_dir, monkeypatch, upload, tried):
    """A lane has one cluster with a manual login. Result staging needs it for each record, a Drive upload only sometimes."""
    from controller import result_archive
    records = [{"campaign_id": name, "task_id": "t", "attempt": 1, "state": "pending"} for name in ("first", "second")]
    monkeypatch.setattr(store, "archive_queue", lambda states, *args, **kwargs: records)
    monkeypatch.setattr(store, "archive_keys", lambda states, **kwargs: [record["campaign_id"] for record in records])
    monkeypatch.setattr(store, "archive_record", lambda key, states, **kwargs: next(r for r in records if r["campaign_id"] == key))
    monkeypatch.setattr(store, "worker_read", lambda name: {"id": name, "spec": {"backend": {"ssh_host": "delta"}},
                                                            "tasks": [{"task_id": "t", "attempt": 1, "state": "fetching"}]})
    seen = []

    def work(adapter, campaign, *args):
        seen.append(campaign["id"])
        if campaign["id"] == "first":
            raise cluster_access.LoginClosed("delta")
    monkeypatch.setattr(result_archive, "_stage", work)
    monkeypatch.setattr(result_archive, "_deliver", work)
    result_archive.process(lambda campaign: None, upload=upload)
    assert seen == tried


def laneless(delta, archive="local", manifest=()):
    """A campaign of delta with one submitted attempt, one asset, and a quota pool, after delta was removed."""
    campaigns.create(delta)
    remote = FakeSlurm()
    on("delta", staging.stage_next, adapter=remote)
    on("delta", campaigns.Worker(adapter=remote, refresh_catalog=lambda: None).run_pass)
    store.request_archive("on-delta", "model-a", 1, state=archive, manifest=manifest)
    with store._write() as con:
        con.execute("UPDATE campaigns SET spec=json_set(spec,'$.backend.assets',json(?),'$.backend.quota_pool','example-pool','$.storage_bytes',7)"
                    " WHERE id='on-delta'", (json.dumps([{"sha256": "a" * 64, "size_bytes": 5}]),))
    remove("delta")


def test_the_default_lane_uploads_the_local_results_of_a_campaign_without_a_lane(delta, monkeypatch):
    from controller import result_archive
    laneless(delta)
    delivered = []
    monkeypatch.setattr(result_archive, "_deliver", lambda adapter, campaign, record: delivered.append(campaign["id"]))
    result_archive.process(lambda campaign: None, upload=True)
    assert delivered == ["on-delta"]


def test_the_assets_of_a_campaign_without_a_lane_stay_pinned(delta):
    laneless(delta)
    assert "a" * 64 in store.asset_uses(0)[0]


def test_each_kind_of_query_follows_one_rule_for_a_campaign_without_a_lane(delta, setup):
    """The table in the docstring of campaign_store._mine."""
    spec, _ = setup
    laneless(delta)
    remote_work = {"admission": store.identities_excluding(()), "staging": store.staging_queue(time.time()),
                   "capacity": {task["campaign_id"] for task in store.tasks_in_states(campaigns.lifecycle.IN_SLURM)},
                   "results": {record["campaign_id"] for record in store.archive_queue(("local",))}}
    assert not any("on-delta" in found for found in remote_work.values()), remote_work
    assert [record["campaign_id"] for record in store.archive_queue(("local",), local=True)] == ["on-delta"]
    assert "a" * 64 in store.asset_uses(0)[0] and store.at_root(DELTA["remote_root"]) == ["on-delta"]
    assert store.storage_reservations()["example-pool"] == 7
    with pytest.raises(Conflict):
        campaigns.create({**spec, "campaign_id": "on-delta"})


def item(route):
    return {"path": "results.jsonl", "size_bytes": 1, "sha256": "c" * 64, "route": route, "verified": True, "drive_id": "example"}


def deliver_unless_closed(delivered, login):
    """A Drive upload: an item of Route B is verified through the cluster."""
    def deliver(adapter, campaign, record):
        if any(entry["route"] == "B" for entry in record["manifest"]) and login["closed"]:
            raise cluster_access.LoginClosed(campaign["spec"]["backend"]["ssh_host"])
        delivered.append((campaign["id"], record["attempt"]))
        store.update_archive(record, "verified")
    return deliver


def test_33_refused_records_let_a_later_record_run_and_run_when_the_login_opens(delta, ssh_tools, monkeypatch):
    from controller import result_archive
    campaigns.create(delta)
    with store._write() as con:
        con.executemany("INSERT INTO attempts(campaign_id,task_id,attempt) VALUES('on-delta','model-a',?)", [(n,) for n in range(1, 35)])
    for attempt in range(1, 35):
        store.request_archive("on-delta", "model-a", attempt, state="local", manifest=[item("B" if attempt < 34 else "A")])
    delivered, login = [], {"closed": True}
    monkeypatch.setattr(result_archive, "_deliver", deliver_unless_closed(delivered, login))
    ssh_tools.respond("ssh -O", {"rc": 255})
    on("delta", result_archive.process, lambda campaign: None, upload=True)
    assert delivered == [("on-delta", 34)]
    login["closed"] = False
    ssh_tools.respond("ssh -O", {"rc": 0})
    for _ in range(2):
        on("delta", result_archive.process, lambda campaign: None, upload=True)
    assert sorted(attempt for _, attempt in delivered) == list(range(1, 35))


def storage_of(identity, path, pool, asset=None):
    with store._write() as con:
        con.execute("UPDATE campaigns SET spec=json_set(spec,'$.backend.remote_root',?,'$.backend.quota_pool',?,'$.backend.assets',json(?),"
                    "'$.storage_bytes',0,'$.result_bytes',0,'$.backend.managed_storage',json('{\"results\":{\"quota_pool\":\"results\"}}'))"
                    " WHERE id=?", (path, pool, json.dumps([asset] if asset else []), identity))


def test_a_new_asset_in_one_pool_hides_no_charge_in_another_pool_with_the_same_path(delta, setup, monkeypatch):
    spec, _ = setup
    campaigns.create(spec)
    campaigns.create(delta)
    asset = {"sha256": "d" * 64, "size_bytes": 5}
    storage_of("on-delta", "/work/example/scratch", "pool-a", asset)
    storage_of("study", "/work/example/scratch", "pool-b")
    with store._write() as con:
        con.execute("INSERT INTO staging_claims(campaign_id,slot,started) VALUES('study',1,1)")
    monkeypatch.setattr(managed_storage, "_quota", lambda command, location, kind: (10**9, 0, 1))
    scratch = {"path": "/work/example/scratch", "quota_pool": "pool-b", "quota_anchor": "/work/example", "eligible": True, "headroom_bytes": 0}
    with pytest.raises(CampaignError, match="insufficient quota"):
        managed_storage.reserve_asset_replacement("study", scratch, asset, "fence", None)
    assert sorted(store.at_root(scratch["path"])) == ["on-delta", "study"]  # Protection: the path alone.


def test_one_pool_on_two_clusters_with_one_path_shares_its_assets(delta, setup):
    spec, _ = setup
    campaigns.create(spec)
    campaigns.create(delta)
    asset = {"sha256": "d" * 64, "size_bytes": 5}
    storage_of("on-delta", "/work/example/scratch", "pool-a", asset)
    storage_of("study", "/work/example/scratch", "pool-a")
    scratch = {"path": "/work/example/scratch", "quota_pool": "pool-a"}
    assert store.active_assets(scratch) == on("delta", store.active_assets, scratch) == {"d" * 64}
    assert sorted(store.at_root(scratch["path"])) == ["on-delta", "study"]


def test_two_pools_with_one_path_and_digest_each_charge_the_asset(delta, setup, monkeypatch):
    spec, _ = setup
    campaigns.create(spec)
    campaigns.create(delta)
    asset = {"sha256": "d" * 64, "size_bytes": 5}
    storage_of("on-delta", "/work/example/scratch", "pool-a", asset)
    storage_of("study", "/work/example/scratch", "pool-b", asset)
    assert store.storage_reservations() == {"pool-a": 5, "pool-b": 5, "results": 0}
    monkeypatch.setattr(managed_storage, "_quota", lambda command, location, kind: (10**9, 0, 5))
    scratch = {"path": "/work/example/scratch", "quota_pool": "pool-b", "quota_anchor": "/work/example", "eligible": True, "headroom_bytes": 0}
    assert "insufficient quota" in managed_storage._fit("scratch", scratch, 1, store.storage_reservations(), None)


def queued(routes):
    """One result record for each route, in this order, of the campaign on-delta."""
    with store._write() as con:
        con.executemany("INSERT INTO attempts(campaign_id,task_id,attempt) VALUES('on-delta','model-a',?)", [(n,) for n in range(1, len(routes) + 1)])
    for attempt, route in enumerate(routes, 1):
        store.request_archive("on-delta", "model-a", attempt, state="local", manifest=[item(route)])


@pytest.mark.parametrize("removed", [False, True], ids=["closed-login", "removed-cluster"])
def test_waiting_drive_records_skip_file_checks_and_resume_in_order(delta, ssh_tools, monkeypatch, removed):
    from controller import drive_transfer, result_archive

    campaigns.create(delta)
    with store._write() as con:
        con.execute("UPDATE campaigns SET spec=json_set(spec,'$.backend.managed_storage',json(?)) WHERE id='on-delta'",
                    (json.dumps({"drive": {"folder_id": "example-folder", "direct": True},
                                 "results": {"path": "/work/example/results"}}),))
    queued(["B"] * 1001)
    last = store.archive_record(("on-delta", "model-a", 1001), ("local",))
    del last["manifest"][0]["verified"]
    store.update_archive(last, "local")
    if removed:
        remove("delta")
    ssh_tools.respond("ssh -O", {"rc": 255})
    ssh_tools.respond("ssh", {"rc": 255})

    checks = []
    monkeypatch.setattr(result_archive, "_verify", lambda path, receipt: checks.append(int(path.parent.name[1:])))

    def verify(adapter, *_):
        if adapter is not None:
            assert adapter.command("true").returncode == 0

    # The final record has a reserved Route B ID but can still upload through the controller.
    monkeypatch.setattr(drive_transfer, "verify", verify)
    monkeypatch.setattr(drive_transfer, "upload", lambda adapter, *_: verify(adapter))
    for expected in ([1001], []):
        checks.clear()
        ssh_tools.clear()
        on(None if removed else "delta", result_archive.process, campaigns.slurm_adapter, upload=True)
        assert checks == expected
        assert [call["argv"] for call in ssh_tools.calls()] == ([] if removed else [["ssh", "-O", "check", "delta"]])
        assert store.archive_record(("on-delta", "model-a", 1001), ("verified",))["manifest"][0]["route"] == "A"

    if removed:
        restore("delta")
    ssh_tools.respond("ssh -O", {"rc": 0})
    ssh_tools.respond("ssh", {"rc": 0})
    monkeypatch.setattr(drive_transfer, "verify", lambda *_: None)
    for start in range(1, 1001, 32):
        checks.clear()
        on("delta", result_archive.process, campaigns.slurm_adapter, upload=True)
        assert checks == list(range(start, min(start + 32, 1001)))
    assert on("delta", store.archive_keys, ("local",), local=True) == []


def test_a_pass_finds_every_ready_upload_after_31_refused_ones(delta, ssh_tools, monkeypatch):
    from controller import result_archive
    campaigns.create(delta)
    queued(["B"] * 31 + ["A"] * 4)
    delivered = []
    monkeypatch.setattr(result_archive, "_deliver", deliver_unless_closed(delivered, {"closed": True}))
    ssh_tools.respond("ssh -O", {"rc": 255})
    on("delta", result_archive.process, lambda campaign: None, upload=True)
    assert [attempt for _, attempt in delivered] == [32, 33, 34, 35]


def test_a_pass_works_on_32_records_in_queue_order_and_the_next_pass_on_the_rest(delta, monkeypatch):
    from controller import result_archive
    campaigns.create(delta)
    queued(["A"] * 40)
    delivered = []
    monkeypatch.setattr(result_archive, "_deliver", deliver_unless_closed(delivered, {"closed": False}))
    on("delta", result_archive.process, lambda campaign: None, upload=True)
    assert [attempt for _, attempt in delivered] == list(range(1, 33))
    on("delta", result_archive.process, lambda campaign: None, upload=True)
    assert [attempt for _, attempt in delivered] == list(range(1, 41))
