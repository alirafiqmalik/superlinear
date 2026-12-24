"""One job accepts several GPU models, and interchangeable tasks share one work pool."""
import copy
import json
import re
from types import SimpleNamespace

import pytest

import worker_pass
from controller import attestation, campaign_lifecycle as lc, campaign_store as store, campaigns, hardware_class
from controller.campaign_contract import CampaignError
from controller.campaign_slurm import script
from test_campaigns import FakeClock, setup  # noqa: F401
from test_mig_attestation import environment, evidence, smi

L40S = {"gpu_type": "l40s", "expected_gpu_name": "NVIDIA L40S", "expected_gpu_memory_mb": 46068}
A40 = {"gpu_type": "a40", "expected_gpu_name": "NVIDIA A40", "expected_gpu_memory_mb": 46068}
A100 = {"gpu_type": "a100", "expected_gpu_name": "NVIDIA A100-SXM4-80GB", "expected_gpu_memory_mb": 81920}
SMALL_A100 = {"gpu_type": "a100", "feature": "a100-40g", "expected_gpu_name": "NVIDIA A100-SXM4-80GB", "expected_gpu_memory_mb": 40960}


def flexible(spec, *options, **changes):
    resources = spec["tasks"][0]["resources"]
    for key in ("gpu_type", "expected_gpu_name", "expected_gpu_memory_mb", "constraint"):
        resources.pop(key)
    resources.update(gpu_options=copy.deepcopy(list(options)), **changes)
    return spec


def node(name, features, gpus):
    return {"name": name, "cpus": 64, "memory_mb": 500000, "features": features, "partitions": ["gpu"], "gpus": gpus}


def test_one_job_accepts_several_gpu_models(setup):
    spec, _ = setup
    campaign = campaigns.create(flexible(spec, L40S, A40, constraint="avx512"))
    task = campaigns._intent(campaign, campaign["tasks"][0])
    text = script(campaign["spec"]["backend"], campaign, task, {"selected_partitions": ["gpu"], "qos": "short"})
    assert "#SBATCH --gres=gpu:1\n" in text
    assert "#SBATCH --constraint=avx512&(a40|l40s)\n" in text
    lock = hardware_class.fingerprint(task["spec"]["resources"])
    assert [option["gpu_type"] for option in lock["gpu_options"]] == ["a40", "l40s"]


@pytest.mark.parametrize("options, changes, message", [
    ([], {}, "1 to 32"),
    ([L40S, L40S], {}, "repeat"),
    ([{**L40S, "extra": 1}], {}, "each GPU option"),
    ([{**L40S, "expected_gpu_name": ""}], {}, "expected_gpu_name"),
    ([{**L40S, "expected_gpu_memory_mb": 0}], {}, "expected_gpu_memory_mb"),
    ([{**L40S, "gpu_type": "a|b"}], {}, "exact"),
    ([{**L40S, "feature": "a|b"}], {}, "one node feature"),
    ([L40S], {"gpu_type": "l40s"}, "replaces"),
    ([L40S], {"expected_gpu_uuid": "GPU-a"}, "replaces"),
])
def test_gpu_options_are_validated(setup, options, changes, message):
    spec, _ = setup
    with pytest.raises(CampaignError, match=message):
        campaigns.plan(flexible(spec, *options, **changes))


def test_placement_accepts_any_option_and_refuses_a_mixed_node(setup):
    spec, catalog = setup
    resources = campaigns.plan(flexible(spec, L40S, A40))["tasks"][0]
    resources = campaigns.contract.validate(spec)["tasks"][0]["resources"]
    catalog["nodes"] = [node("gpu1", ["l40s"], {"l40s": 4}), node("gpu2", ["a100"], {"a100": 4})]
    select = lambda: campaigns.planner.select(resources, campaigns.settings(), catalog)
    chosen = select()
    assert chosen["selected_partitions"] == ["gpu"]
    assert next(p for p in chosen["partitions"] if p["partition"] == "gpu")["matching_nodes"] == ["gpu1"]
    catalog["nodes"] = [node("gpu1", [], {"l40s": 4})]  # the job names the model as a node feature
    assert not select()["selected_partitions"]
    catalog["nodes"] = [node("gpu1", ["l40s"], {"l40s": 4, "a100": 4})]
    assert not select()["selected_partitions"]
    catalog["nodes"] = [node("gpu1", ["a100", "a100-40g"], {"a100": 4})]
    resources["gpu_options"] = [{**A100, "feature": "a100-80g"}]
    assert not select()["selected_partitions"], "the feature separates two sizes of one GPU type"
    resources["gpu_options"].append(SMALL_A100)
    assert select()["selected_partitions"] == ["gpu"]
    resources["gpu_options"] = [{**L40S, "feature": "l40s"}]
    resources["gpu_count"] = 5
    catalog["nodes"] = [node("gpu1", ["l40s"], {"l40s": 4})]
    assert not select()["selected_partitions"]


def test_a_partition_uses_the_shortest_history_of_its_options(setup):
    from controller import campaign_planner as planner
    profiles = {"gpu/l40s": 50, "gpu/a40": 5}
    original = planner.historical_profile
    try:
        planner.historical_profile = lambda name, gpu, p: {"wait_p50_seconds": p.get(f"{name}/{gpu}"), "samples": 1}
        assert planner._shortest_wait("gpu", ["l40s", "a40", "a100"], profiles)["wait_p50_seconds"] == 5
        assert planner._shortest_wait("gpu", ["a100"], profiles)["wait_p50_seconds"] is None
    finally:
        planner.historical_profile = original


REQUEST = {"gpu_count": 2, "gpu_memory_tolerance_mb": 1024, "gpu_options": [A100, SMALL_A100, L40S]}


@pytest.mark.parametrize("rows, error", [
    (["NVIDIA L40S, 46068", "NVIDIA L40S, 46068"], None),
    (["NVIDIA A100-SXM4-80GB, 81920", "NVIDIA A100-SXM4-80GB, 81920"], None),
    (["NVIDIA A100-SXM4-80GB, 40960", "NVIDIA A100-SXM4-80GB, 40960"], None),
    (["NVIDIA L40S, 46068", "NVIDIA A100-SXM4-80GB, 81920"], "GPU model mismatch"),
    (["NVIDIA A100-SXM4-80GB, 81920", "NVIDIA A100-SXM4-80GB, 40960"], "GPU memory mismatch"),
    (["NVIDIA A40, 46068", "NVIDIA A40, 46068"], "GPU model mismatch"),
    (["NVIDIA L40S, 24000", "NVIDIA L40S, 24000"], "GPU memory mismatch"),
    (["NVIDIA L40S, 46068"], "count"),
], ids=["l40s", "a100", "small-a100", "two-models", "two-sizes", "not-an-option", "wrong-memory", "count"])
def test_the_job_attests_one_accepted_model(tmp_path, rows, error):
    environ = environment(tmp_path, CUDA_VISIBLE_DEVICES=",".join(str(i) for i in range(len(rows))))
    lines = [f"{i}, GPU-{i}, {row}, 595.91.07" for i, row in enumerate(rows)]
    code = attestation.main(["-", json.dumps(REQUEST)], environ,
                            query=lambda e: attestation.query_devices(e, run=smi(*lines)))
    record = evidence(tmp_path)
    assert (code == 0) == record["verified"] == (error is None)
    if error:
        assert error in record["error"]
    gpus = [dict(name=row.rsplit(", ", 1)[0], memory_mb=int(row.rsplit(", ", 1)[1])) for row in rows]
    assert (hardware_class.devices_mismatch(REQUEST, gpus) is None) == (error is None)


# The work pool -----------------------------------------------------------------------------------

class PoolSlurm:
    def __init__(self):
        self.jobs, self.observations, self.cancelled, self.refuse = {}, {}, [], set()

    def stage(self, campaign):
        return {}

    def submit(self, campaign, task, placement):
        job = str(100 + len(self.jobs))
        self.jobs[task["job_name"]] = job
        self.end(task["job_name"], "RUNNING", None)
        return {"outcome": "accepted", "job_id": job}

    def end(self, name, state, code="0:0"):
        self.observations[name] = {"job_id": self.jobs[name], "state": state, "exit_code": code}

    def observe(self, campaign, tasks):
        return self.observations

    def cancel(self, jobs):
        self.cancelled.extend(jobs)
        for name, job in self.jobs.items():
            if job in jobs:
                self.end(name, "CANCELLED")

    def collect(self, campaign, task):
        local = store.root(campaign["id"]) / "results" / task["task_id"]
        (local / ".controller").mkdir(parents=True, exist_ok=True)
        (local / ".controller" / f"hardware-{task['attempt']}.json").write_text(json.dumps(
            {"verified": True, "task_id": task["task_id"], "attempt": task["attempt"],
             "gpus": [{"name": "NVIDIA L40S", "memory_mb": 46068}]}))
        for name in ("results.jsonl", "summary.json"):
            (local / name).write_text("{}\n")
        return local


def pool(spec, tasks=3, **changes):
    flexible(spec, L40S, A100)
    spec["tasks"] = [{**copy.deepcopy(spec["tasks"][0]), "task_id": f"lane-{i}"} for i in range(tasks)]
    return {**spec, "work_pool": True, "max_concurrent": 2, "max_attempts": 50, **changes}


@pytest.fixture
def placed(setup):
    spec, catalog = setup
    catalog["nodes"] = [node("gpu1", ["l40s"], {"l40s": 4})]
    from lib import paths
    campaigns._write_json(paths.controller_dir() / "backend-catalog.json", catalog)
    return spec


def names(campaign):
    return {task["task_id"]: task["job_name"] for task in campaign["tasks"]}


def test_the_first_finished_task_completes_the_pool_and_stops_the_rest(placed):
    campaigns.create(pool(placed))
    slurm = PoolSlurm()
    worker_pass.tick("study", slurm)
    assert len(slurm.jobs) == 2
    slurm.end(names(store.read("study"))["lane-0"], "COMPLETED")
    worker_pass.tick("study", slurm)  # collect lane-0, then the pool stops
    value = store.read("study")
    assert value["state"] == "cancelling"
    assert {t["task_id"]: t["state"] for t in value["tasks"]} == {
        "lane-0": "completed", "lane-1": "running", "lane-2": "cancelled"}
    assert len(slurm.jobs) == 2, "a finished pool admits nothing"
    worker_pass.tick("study", slurm)
    assert slurm.cancelled == [slurm.jobs[names(value)["lane-1"]]]
    worker_pass.tick("study", slurm)
    value = store.read("study")
    assert value["state"] == "completed"
    assert {t["state"] for t in value["tasks"]} == {"completed", "cancelled"}


@pytest.mark.parametrize("state, code, recorded", [
    ("FAILED", "75:0", "FAILED"), ("TIMEOUT", "0:0", "TIMEOUT"), ("PREEMPTED", "0:15", "PREEMPTED")])
def test_a_pool_task_continues_in_a_new_attempt(placed, state, code, recorded):
    campaigns.create(pool(placed, tasks=1))
    slurm, clock = PoolSlurm(), FakeClock(0)
    for attempt in range(1, 5):  # more attempts than a normal exponential delay would allow in this time
        worker_pass.tick("study", slurm, clock=clock)
        task = store.read("study")["tasks"][0]
        assert (task["state"], task["attempt"]) == ("accepted", attempt)
        slurm.end(task["job_name"], state, code)
        worker_pass.tick("study", slurm, clock=clock)
        value = store.read("study")
        assert value["tasks"][0]["state"] == "waiting" and value["attempts"][-1]["state"] == recorded
        clock.now += 1


def test_a_defect_still_fails_a_pool_task_and_other_tasks_can_finish(placed):
    campaigns.create(pool(placed, tasks=2))
    slurm = PoolSlurm()
    worker_pass.tick("study", slurm)
    jobs = names(store.read("study"))
    slurm.end(jobs["lane-0"], "FAILED", "1:0")
    worker_pass.tick("study", slurm)
    value = store.read("study")
    assert value["tasks"][0]["state"] == "failed" and value["state"] == "running"
    slurm.end(jobs["lane-1"], "COMPLETED")
    worker_pass.tick("study", slurm)
    assert store.read("study")["state"] == "completed"


def test_a_time_limit_still_fails_a_normal_task(placed):
    spec = pool(placed, tasks=1, work_pool=False, max_attempts=5)
    campaigns.create(spec)
    slurm = PoolSlurm()
    worker_pass.tick("study", slurm)
    slurm.end(names(store.read("study"))["lane-0"], "TIMEOUT")
    worker_pass.tick("study", slurm)
    assert store.read("study")["state"] == "failed"


def test_pool_directory_is_shared_by_all_tasks(placed):
    campaign = campaigns.create(pool(placed))
    task = campaigns._intent(campaign, campaign["tasks"][0])
    placement = {"selected_partitions": ["gpu"], "qos": "short"}
    text = script(campaign["spec"]["backend"], campaign, task, placement)
    base = campaign["spec"]["backend"]["remote_root"] + "/campaigns/study"
    assert f"mkdir -p -- {base}/pool\n" in text and f"export HPC_POOL_DIR={base}/pool\n" in text
    campaign["spec"].pop("work_pool")
    assert "HPC_POOL_DIR" not in script(campaign["spec"]["backend"], campaign, task, placement)


@pytest.mark.parametrize("changes, message", [
    ({"work_pool": "yes"}, "boolean"), ({"max_attempts": 101}, "max_attempts"),
    ({"work_pool": False, "max_attempts": 11}, "max_attempts")])
def test_work_pool_is_validated(placed, changes, message):
    with pytest.raises(CampaignError, match=message):
        campaigns.plan(pool(placed, **changes))
    dependent = pool_with_dependency(placed) if "work_pool" not in changes else None
    if dependent:
        with pytest.raises(CampaignError, match="interchangeable"):
            campaigns.plan(dependent)


def pool_with_dependency(spec):
    spec = {**spec, "work_pool": True, "max_attempts": 2,
            "tasks": [{**copy.deepcopy(spec["tasks"][0]), "task_id": f"lane-{i}"} for i in range(2)]}
    spec["tasks"][1]["depends_on"] = ["lane-0"]
    return spec


def test_pool_transitions():
    assert lc.pool_finished(["completed", "running"]) and not lc.pool_finished(["completed", "failed"])
    assert not lc.pool_finished(["running", "waiting"])
    assert lc.campaign_state("cancelling", ["completed", "cancelled"], pool=True) == "completed"
    assert lc.campaign_state("cancelling", ["cancelled", "cancelled"], pool=True) == "cancelled"
    assert lc.campaign_state("running", ["failed", "cancelled"], pool=True) == "failed"
    assert lc.attempt_outcome("waiting", {"state": "TIMEOUT"}) == "TIMEOUT"
