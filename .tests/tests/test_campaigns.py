"""Portable campaign seam: faults and restarts must not duplicate compute."""
import collections
import copy
import fcntl
import hashlib
import io
import json
import os
import shutil
import shlex
import socket
import struct
import subprocess
import threading
import time
import urllib.error
from pathlib import Path
from types import SimpleNamespace

import pytest

import worker_pass
from controller import cluster_access, campaigns, campaign_lifecycle as lifecycle, campaign_store as store, events, gpu_idle, staging
from controller import catalog as catalog_module
from controller.campaign_contract import CampaignError, Conflict
from controller.campaign_slurm import SlurmAdapter, script
from controller.http import Request, handle


@pytest.fixture
def setup(tmp_data_dir, tmp_path, monkeypatch):
    source = tmp_path / "source"
    source.mkdir()
    (source / "run.py").write_text("print('scientific task')\n")
    campaigns.configure({"account": "pi_test", "remote_root": "/work/pi_test/controller", "retry_backoff_seconds": 1})
    catalog = {"observed_at": store.now(), "nodes": [{"name": "gpu013", "cpus": 112, "memory_mb": 2000000, "features": ["a100-80g", "sapphirerapids"], "partitions": ["gpu", "gpu-preempt"], "gpus": {"a100": 8}}],
               "partitions": {"gpu": {"state": "UP", "allow_accounts": ["ALL"], "max_walltime_seconds": 86400, "preempt_mode": "OFF"}, "gpu-preempt": {"state": "UP", "allow_accounts": ["ALL"], "max_walltime_seconds": 86400, "preempt_mode": "REQUEUE"}}, "account": {"qos": ["normal"]}, "qos": {"normal": {}}}
    campaigns.paths.write_json(tmp_data_dir / "controller/backend-catalog.json", catalog)
    spec = {"schema_version": 1, "campaign_id": "study", "bundle": {"path": str(source)}, "max_concurrent": 2, "max_attempts": 2,
            "tasks": [{"task_id": "model-a", "model_class": "small-a10080-v1", "argv": ["python3", "run.py", "{output_dir}"], "env": {},
                       "resources": {"gpu_type": "a100", "gpu_count": 1, "cpus": 4, "memory_mb": 32768, "walltime_seconds": 3600, "constraint": "a100-80g&sapphirerapids", "expected_gpu_name": "NVIDIA A100-SXM4-80GB", "expected_gpu_memory_mb": 81151}, "outputs": ["results.jsonl", "summary.json"]}]}
    return spec, catalog


class FakeSlurm:
    def writers_stopped(self, fences):
        return True

    def __init__(self):
        self.submissions, self.observations, self.staged = [], {}, 0
        self.receipt = {"outcome": "accepted", "job_id": "123"}
        self.missing, self.fetch_failure, self.gpu_name = False, False, "NVIDIA A100-SXM4-80GB"
        self.verified = True
        self.cancelled = []

    def stage(self, campaign):
        self.staged += 1
        return {}

    def submit(self, campaign, task, placement):
        self.submissions.append((task["job_name"], placement))
        return self.receipt

    def observe(self, campaign, tasks):
        return self.observations

    def cancel(self, job_ids):
        self.cancelled.append(list(job_ids))

    def collect(self, campaign, task):
        if self.fetch_failure:
            raise RuntimeError("network interrupted during fetch")
        local = store.root(campaign["id"]) / "results" / task["task_id"]
        (local / ".controller").mkdir(parents=True, exist_ok=True)
        (local / ".controller" / f"hardware-{task['attempt']}.json").write_text(json.dumps({"verified": self.verified, "task_id": task["task_id"], "attempt": task["attempt"], "gpus": [{"name": self.gpu_name, "memory_mb": 81151}]}))
        (local / "results.jsonl").write_text('{"result":"ok"}\n')
        if not self.missing:
            (local / "summary.json").write_text('{"count":1}\n')
        return local

    def terminal(self, state="COMPLETED", job_id="123"):
        name = self.submissions[-1][0]
        self.observations[name] = {"job_id": job_id, "state": state, "exit_code": "0:0"}


class Canned:
    def __init__(self, stdout):
        self.stdout, self.commands = stdout, []

    def run(self, command, *, timeout, input=None):
        self.commands.append(command)
        return subprocess.CompletedProcess([], 0, self.stdout, "")

    def run_script(self, *args, **kwargs):
        raise AssertionError("unexpected script")

    def transfer(self, *args, **kwargs):
        raise AssertionError("unexpected transfer")


class FakeClock:
    """The Worker's clock in tests: time stays where the test sets it."""
    def __init__(self, wall=0.0, monotonic=0.0):
        self.now, self.elapsed = wall, monotonic
    def wall(self):
        return self.now
    def monotonic(self):
        return self.elapsed


def test_cancel_fences_waiting_tasks_and_ends_live_jobs(setup, monkeypatch):
    spec, _ = setup
    dependent = copy.deepcopy(spec["tasks"][0])
    dependent.update(task_id="model-b", depends_on=["model-a"])
    spec["tasks"].append(dependent)
    campaigns.create(spec)
    fake = FakeSlurm()
    worker_pass.tick("study", fake)
    value = campaigns.cancel("study", adapter=fake)
    assert value["state"] == "cancelling"
    assert [task["state"] for task in value["tasks"]] == ["accepted", "cancelled"]
    assert fake.cancelled == [["123"]]
    fake.observations[fake.submissions[0][0]] = {"job_id": "123", "state": "RUNNING"}
    worker_pass.tick("study", fake)
    assert store.read("study")["tasks"][0]["state"] == "cancelling"
    assert fake.cancelled == [["123"], ["123"]]
    fake.terminal("CANCELLED")
    worker_pass.tick("study", fake)
    value = store.read("study")
    assert value["state"] == "cancelled"
    assert value["tasks"][0]["state"] == "cancelled"
    assert value["attempts"][0]["state"] == "cancelled"
    assert campaigns.cancel("study")["state"] == "cancelled"
    pairs = {(event["task_id"], event["kind"]) for event in store.results("study")["events"]}
    assert {(None, "cancelling"), (None, "cancelled"), ("model-b", "cancelled")} <= pairs


def test_failed_dependency_blocks_dependent_task(setup):
    spec, _ = setup
    dependent = copy.deepcopy(spec["tasks"][0])
    dependent.update(task_id="model-b", depends_on=["model-a"])
    spec["tasks"].append(dependent)
    campaigns.create(spec)
    fake = FakeSlurm()
    worker_pass.tick("study", fake)
    fake.terminal("FAILED")
    worker_pass.tick("study", fake)
    value = store.read("study")
    assert [task["state"] for task in value["tasks"]] == ["failed", "blocked"]
    assert value["tasks"][1]["error"] == "a required task did not complete"
    assert value["state"] == "failed"
    assert len(fake.submissions) == 1


def test_record_transition_rejects_unknown_task_state(setup):
    spec, _ = setup
    value = campaigns.create(spec)
    cursor = value["result_cursor"]
    with pytest.raises(ValueError, match="unknown task state"):
        store.record_transition("study", "model-a", "done")
    assert store.read("study")["tasks"][0]["state"] == "waiting"
    assert store.results("study", after=cursor)["events"] == []


def test_source_freeze_idempotency_and_persistent_hardware_lock(setup):
    spec, _ = setup
    first = campaigns.create(spec)
    assert first["state"] == "accepted" and not first["idempotent"]
    assert campaigns.create(spec)["idempotent"]
    changed = copy.deepcopy(spec)
    changed["campaign_id"] = "new-study"
    changed["tasks"][0]["resources"]["expected_gpu_memory_mb"] = 40960
    with pytest.raises(Conflict, match="locked"):
        campaigns.create(changed)
    (Path(spec["bundle"]["path"]) / "run.py").write_text("changed source")
    with pytest.raises(Conflict, match="different declaration or source"):
        campaigns.create(spec)


def test_evidence_from_a_job_submitted_before_the_change_completes_the_task(setup, tmp_data_dir):
    import sqlite3

    spec, _ = setup
    spec["tasks"][0]["resources"]["expected_gpu_uuid"] = "GPU-5f0c3a52-8d1e-4b7a-9c2f-000000000001"
    campaigns.create(spec)

    class OldJobSlurm(FakeSlurm):
        def collect(self, campaign, task):
            local = super().collect(campaign, task)
            fixture = Path(__file__).parent / "fixtures/hardware-evidence-plain.json"
            (local / ".controller/hardware-1.json").write_text(fixture.read_text())
            return local

    fake = OldJobSlurm()
    worker_pass.tick("study", fake)
    fake.terminal()
    worker_pass.tick("study", fake)
    assert store.read("study")["tasks"][0]["state"] == "completed"
    with sqlite3.connect(tmp_data_dir / "controller/campaigns.db") as con:
        assert con.execute("SELECT observed FROM hardware_locks").fetchone()[0] == (
            '[{"memory_mb": 81151, "name": "NVIDIA A100-SXM4-80GB"}]')


def test_uncertain_submit_and_restart_never_submit_twice(setup):
    spec, _ = setup
    campaigns.create(spec)
    slurm = FakeSlurm()
    slurm.receipt = {"outcome": "uncertain", "error": "ssh disconnected after acceptance"}
    worker_pass.tick("study", slurm)
    assert store.read("study")["tasks"][0]["state"] == "uncertain"
    worker_pass.tick("study", slurm)
    assert len(slurm.submissions) == 1
    slurm.terminal()
    worker_pass.tick("study", slurm)
    assert store.read("study")["state"] == "completed"
    assert len(slurm.submissions) == 1
    assert store.results("study")["events"][-1]["kind"] == "completed"


def test_interrupted_persisted_intent_reconciles_without_resubmit(setup):
    spec, _ = setup
    campaign = campaigns.create(spec)
    task = campaigns._intent(campaign, campaign["tasks"][0])
    slurm = FakeSlurm()
    worker_pass.tick("study", slurm)
    assert store.read("study")["tasks"][0]["state"] == "uncertain"
    assert not slurm.submissions
    slurm.observations[task["job_name"]] = {"job_id": "123", "state": "RUNNING"}
    worker_pass.tick("study", slurm)
    assert store.read("study")["tasks"][0]["job_id"] == "123"
    assert not slurm.submissions


def test_fetch_failure_retries_fetch_without_compute_and_missing_output_fails(setup):
    spec, _ = setup
    campaigns.create(spec)
    slurm = FakeSlurm()
    worker_pass.tick("study", slurm, clock=FakeClock(0))
    slurm.terminal()
    slurm.fetch_failure = True
    worker_pass.tick("study", slurm, clock=FakeClock(0))
    assert store.read("study")["tasks"][0]["state"] == "fetching"
    slurm.fetch_failure, slurm.missing = False, True
    worker_pass.tick("study", slurm, clock=FakeClock(2))
    assert store.read("study")["state"] == "failed"
    assert store.read("study")["tasks"][0]["artifacts"]["missing"] == ["summary.json"]
    assert len(slurm.submissions) == 1


@pytest.mark.parametrize("scheduler_state,missing,expected", [
    ("COMPLETED", False, "completed"), ("COMPLETED", True, "failed"), ("CANCELLED", False, "cancelled"),
])
def test_terminal_delivery_updates_attempt_without_repeating_job_id(setup, scheduler_state, missing, expected):
    spec, _ = setup
    campaigns.create(spec)
    slurm = FakeSlurm()
    worker_pass.tick("study", slurm)
    slurm.missing = missing
    slurm.terminal(scheduler_state)
    worker_pass.tick("study", slurm)
    campaign = store.read("study")
    assert campaign["tasks"][0]["state"] == expected
    attempt = campaign["attempts"][0]
    assert attempt["state"] == expected
    assert attempt["job_id"] == "123"
    assert attempt["observation"]["state"] == scheduler_state
    assert attempt["receipt"] == {"outcome": "accepted", "job_id": "123", "granted": {"walltime_seconds": 3600, "partitions": ["gpu", "gpu-preempt"]}}


@pytest.mark.parametrize("failure", ["PREEMPTED", "NODE_FAIL", "BOOT_FAIL"])
def test_retry_retains_previous_attempt_scheduler_outcome_and_observation(setup, failure):
    spec, _ = setup
    campaigns.create(spec)
    slurm = FakeSlurm()
    worker_pass.tick("study", slurm, clock=FakeClock(0))
    slurm.terminal(failure)
    first_name = slurm.submissions[0][0]
    slurm.observations[first_name]["node_list"] = "gpu013"
    worker_pass.tick("study", slurm, clock=FakeClock(0))
    campaign = store.read("study")
    assert campaign["tasks"][0]["state"] == "waiting"
    first = campaign["attempts"][0]
    assert first["state"] == failure
    assert first["observation"]["node_list"] == "gpu013"
    slurm.receipt = {"outcome": "accepted", "job_id": "124"}
    worker_pass.tick("study", slurm, clock=FakeClock(2))
    assert store.read("study")["attempts"][1]["observation"] is None
    slurm.terminal("COMPLETED", job_id="124")
    worker_pass.tick("study", slurm, clock=FakeClock(4))
    attempts = store.read("study")["attempts"]
    assert attempts[0] == first
    assert attempts[1]["state"] == "completed"
    assert attempts[1]["observation"]["state"] == "COMPLETED"
    assert attempts[1]["job_id"] == "124"


def test_retry_delivers_diagnostics_from_earlier_attempts(setup):
    spec, _ = setup
    campaigns.create(spec)

    class LoggedSlurm(FakeSlurm):
        def collect(self, campaign, task):
            local = super().collect(campaign, task)
            (local / (task["job_name"] + ".out")).write_text(f"attempt {task['attempt']}\n")
            return local

    slurm = LoggedSlurm()
    worker_pass.tick(adapter=slurm, clock=FakeClock(0))
    slurm.terminal("NODE_FAIL")
    worker_pass.tick(adapter=slurm, clock=FakeClock(0))
    slurm.receipt = {"outcome": "accepted", "job_id": "124"}
    worker_pass.tick(adapter=slurm, clock=FakeClock(2))
    slurm.terminal("COMPLETED", job_id="124")
    worker_pass.tick(adapter=slurm, clock=FakeClock(4))
    first, second = (name for name, _ in slurm.submissions)
    task = store.read("study")["tasks"][0]
    assert task["state"] == "completed" and task["attempt"] == 2
    assert {r["path"] for r in task["artifacts"]["controller_files"]} == {
        first + ".out", second + ".out", ".controller/hardware-1.json", ".controller/hardware-2.json"}


def test_worker_pass_reads_no_result_cursor_and_admission_reads_no_attempts(setup, monkeypatch):
    spec, _ = setup
    spec["max_concurrent"] = 1
    spec["tasks"].append({**copy.deepcopy(spec["tasks"][0]), "task_id": "model-b"})
    campaigns.create(spec)
    fake = FakeSlurm()
    worker_pass.tick(adapter=fake)
    assert len(fake.submissions) == 1
    statements = []
    original = store._connect

    def connect(path):
        connection = original(path)
        connection.set_trace_callback(statements.append)
        return connection

    monkeypatch.setattr(store, "_connect", connect)
    worker_pass.tick(adapter=fake)
    assert len(fake.submissions) == 1
    assert not [s for s in statements if "MAX(cursor)" in s]
    assert [s for s in statements if s.startswith("SELECT") and "FROM attempts WHERE" in s] == [
        "SELECT task_id,attempt,job_name,job_id,state FROM attempts WHERE campaign_id='study' ORDER BY task_id,attempt"]


def test_detail_resend_and_cancel_keep_the_full_snapshot(setup):
    spec, _ = setup
    assert handle(Request("POST", "/api/v1/campaigns", body=json.dumps(spec).encode())).status == 202
    fake = FakeSlurm()
    worker_pass.tick("study", fake)
    detail = json.loads(handle(Request("GET", "/api/v1/campaigns/study")).body)["campaign"]
    resend = handle(Request("POST", "/api/v1/campaigns", body=json.dumps(spec).encode()))
    assert resend.status == 200
    cancelled = campaigns.cancel("study", adapter=fake)
    for value in (detail, json.loads(resend.body)["campaign"], cancelled):
        assert value["attempts"][0]["receipt"] == {"outcome": "accepted", "job_id": "123", "granted": {"walltime_seconds": 3600, "partitions": ["gpu", "gpu-preempt"]}}
        assert value["result_cursor"] > 0
    assert cancelled["result_cursor"] == store.results("study")["next_cursor"]


def test_only_bounded_infrastructure_retry_with_same_hardware(setup):
    spec, _ = setup
    campaigns.create(spec)
    slurm = FakeSlurm()
    worker_pass.tick("study", slurm, clock=FakeClock(0))
    slurm.terminal("NODE_FAIL")
    worker_pass.tick("study", slurm, clock=FakeClock(0))
    assert len(slurm.submissions) == 1
    worker_pass.tick("study", slurm, clock=FakeClock(2))
    assert len(slurm.submissions) == 2
    assert slurm.submissions[0][0] != slurm.submissions[1][0]
    slurm.terminal("NODE_FAIL")
    worker_pass.tick("study", slurm, clock=FakeClock(4))
    assert store.read("study")["state"] == "failed"
    assert store.read("study")["tasks"][0]["attempt"] == 2


def test_wrong_gpu_rejects_scientific_outputs(setup):
    spec, _ = setup
    campaigns.create(spec)
    slurm = FakeSlurm()
    worker_pass.tick("study", slurm)
    slurm.terminal()
    slurm.gpu_name = "NVIDIA A100-PCIE-40GB"
    worker_pass.tick("study", slurm)
    assert store.read("study")["state"] == "failed"
    assert "hardware lock" in store.read("study")["tasks"][0]["error"]


def test_placement_enforces_access_walltime_constraint_nodelist_and_staleness(setup, tmp_data_dir):
    spec, catalog = setup
    resources = spec["tasks"][0]["resources"]
    assert campaigns.plan(spec)["ready"]
    catalog["partitions"]["gpu"]["allow_accounts"] = ["another-pi"]
    catalog["partitions"]["gpu-preempt"]["max_walltime_seconds"] = 600
    selected = campaigns.planner.select(resources, campaigns.settings(), catalog)
    assert not selected["selected_partitions"]
    catalog["partitions"]["gpu"]["allow_accounts"] = ["ALL"]
    resources["nodelist"] = "gpu099"
    assert not campaigns.planner.select(resources, campaigns.settings(), catalog)["selected_partitions"]
    resources.pop("nodelist")
    catalog["observed_at"] = "2000-01-01T00:00:00+00:00"
    campaigns.paths.write_json(tmp_data_dir / "controller/backend-catalog.json", catalog)
    campaigns.create(spec)
    fake = FakeSlurm()
    worker_pass.tick("study", fake)
    assert not fake.submissions


@pytest.mark.parametrize("path", ["/api/v1/cluster", "/api/v1/cluster/queue", "/api/v1/cluster/usage"])
def test_retired_cluster_routes_answer_gone(path):
    response = handle(Request("GET", path, query={"hours": ["24"]}))
    assert response.status == 410
    assert "/api/v1/campaigns/plan" in json.loads(response.body)["error"]


def test_headless_api_no_registration_and_incremental_cursor(setup):
    spec, _ = setup
    response = handle(Request("POST", "/api/v1/campaigns", body=json.dumps(spec).encode()))
    assert response.status == 202
    assert handle(Request("POST", "/api/v1/projects", body=b'{}')).status == 410
    assert json.loads(handle(Request("GET", "/")).body)["mode"] == "backend"
    results = store.results("study")
    assert results["next_cursor"] > 0
    assert not store.results("study", results["next_cursor"])["events"]
    response = handle(Request("GET", "/api/v1/campaigns/study/artifacts", query={"task_id": ["model-a"], "path": ["../../escape"]}))
    assert response.status == 400


def test_script_quotes_argv_and_uses_exact_gres_with_preflight(setup, tmp_path):
    spec, _ = setup
    campaign = campaigns.create(spec)
    task = campaigns._intent(campaign, campaign["tasks"][0])
    text = script(campaign["spec"]["backend"], campaign, task, campaigns.planner.select(task["spec"]["resources"], campaigns.settings()))
    assert "#SBATCH --gres=gpu:a100:1" in text
    assert "#SBATCH --constraint=a100-80g&sapphirerapids" in text
    assert "#SBATCH --no-requeue" in text
    assert text.index("HPC_PREFLIGHT") < text.index("python3 run.py")
    path = tmp_path / "job.sh"
    path.write_text(text)
    assert subprocess.run(["bash", "-n", str(path)]).returncode == 0


@pytest.mark.parametrize("gpu_count, limit, persist, sampler, guard", [
    (1, 1200, True, True, True),
    (1, 0, True, True, False),
    (1, 1200, False, True, True),
    (1, 0, False, False, False),
    (0, 1200, True, False, False),
])
def test_gpu_idle_script_settings(setup, gpu_count, limit, persist, sampler, guard):
    spec, _ = setup
    campaign = campaigns.create(spec)
    task = campaigns._intent(campaign, campaign["tasks"][0])
    task["spec"]["resources"]["gpu_count"] = gpu_count
    settings = {**campaign["spec"]["backend"], "gpu_idle_limit_seconds": limit, "sample_gpu_metrics": persist}
    text = script(settings, campaign, task, {"selected_partitions": ["test"], "qos": "normal"})
    assert ('nvidia-smi --id=' in text) == sampler
    assert ('trap ' in text) == sampler
    assert (gpu_idle.evidence(task["attempt"]) in text) == guard
    assert ('gpu-samples-1.csv' in text) == (sampler and persist)
    if guard:
        assert text.index("\n: >") < text.index(gpu_idle.evidence(task["attempt"]))


@pytest.mark.parametrize("limit", [-1, True, 1.5, 86401])
def test_gpu_idle_limit_must_be_an_integer_in_range(setup, limit):
    with pytest.raises(CampaignError, match="gpu_idle_limit_seconds"):
        campaigns.configure({"gpu_idle_limit_seconds": limit})
    assert campaigns.settings()["gpu_idle_limit_seconds"] == 1200
    assert campaigns.configure({"gpu_idle_limit_seconds": 0})["gpu_idle_limit_seconds"] == 0


@pytest.mark.parametrize("idle", [True, False])
def test_generated_gpu_guard_runs_and_stops_descendants(setup, tmp_path, monkeypatch, idle):
    spec, _ = setup
    campaign = campaigns.create(spec)
    task = campaigns._intent(campaign, campaign["tasks"][0])
    remote = tmp_path / "remote with spaces"
    base = remote / "campaigns/study"
    source = base / "source"
    source.mkdir(parents=True)
    (base / "receipts").mkdir()
    child_pid = tmp_path / "child.pid"
    program = """
import signal, subprocess, sys
if sys.argv[1] == "idle":
    child = subprocess.Popen([sys.executable, "-c", "import signal,time; signal.signal(signal.SIGTERM, signal.SIG_IGN); time.sleep(60)"])
    with open(sys.argv[2], "w") as f:
        f.write(str(child.pid))
    child.wait()
else:
    import time
    time.sleep(1.5)
    sys.exit(23 if input() == "quoted input" else 24)
"""
    task["spec"]["argv"] = ["python3", "-c", program, "idle" if idle else "busy", str(child_pid)]
    path = tmp_path / "nvidia-smi"
    path.write_text("""#!/usr/bin/env bash
if [[ $1 == --query-gpu=* ]]; then
    echo "0, GPU-test, NVIDIA A100-SXM4-80GB, 81151, 535.0"
    exit 0
fi
echo "$$" > "$HPC_OUTPUT_DIR/sampler.pid"
while true; do
    echo "now, 1, GPU-other, 99 %, 10 MiB, 10 W"
    echo "now, 0, GPU-test, """ + ("0" if idle else "13") + """ %, 40 MiB, 20 W"
    sleep 0.1
done
""")
    path.chmod(0o755)
    monkeypatch.setenv("PATH", str(tmp_path) + ":/usr/bin:/bin")
    settings = {**campaign["spec"]["backend"], "remote_root": str(remote), "gpu_idle_limit_seconds": 1}
    job = tmp_path / "job.sh"
    job.write_text(script(settings, campaign, task, {"selected_partitions": ["gpu"], "qos": "normal"}))
    result = subprocess.run(["bash", str(job)], input="quoted input\n", capture_output=True, text=True, timeout=20)
    output = base / "outputs/model-a"
    marker = output / gpu_idle.evidence(1)
    assert result.returncode == (gpu_idle.EXIT_STATUS if idle else 23), result.stderr
    assert marker.exists() == idle
    if idle:
        record = json.loads(marker.read_text())
        assert record["reason"] == gpu_idle.REASON
        assert record["limit_seconds"] == 1
        assert record["window_end"] - record["window_start"] == pytest.approx(1)
        assert record["sample_count"] >= len(record["last_samples"]) > 0
        assert {sample["uuid"] for sample in record["last_samples"]} == {"GPU-test"}

    def running(pid_path):
        stat = Path("/proc") / pid_path.read_text().strip() / "stat"
        try:
            return stat.read_text().rsplit(")", 1)[1].split()[0] != "Z"
        except FileNotFoundError:
            return False

    processes = [output / "sampler.pid"] + ([child_pid] if idle else [])
    for _ in range(30):
        if not any(running(pid) for pid in processes):
            break
        time.sleep(0.1)
    assert not any(running(pid) for pid in processes)


@pytest.mark.parametrize("state, exit_code", [("FAILED", "87:0"), ("PREEMPTED", "0:15")])
def test_gpu_idle_evidence_fails_without_retry(setup, state, exit_code):
    spec, _ = setup
    campaigns.create(spec)

    class IdleSlurm(FakeSlurm):
        def collect(self, campaign, task):
            local = super().collect(campaign, task)
            (local / gpu_idle.evidence(task["attempt"])).write_text(json.dumps({"reason": gpu_idle.REASON}))
            return local

    fake = IdleSlurm()
    worker_pass.tick("study", fake)
    fake.terminal(state)
    fake.observations[fake.submissions[0][0]]["exit_code"] = exit_code
    worker_pass.tick("study", fake)
    worker_pass.tick("study", fake)
    saved = store.read("study")
    task = saved["tasks"][0]
    assert task["state"] == saved["attempts"][0]["state"] == "failed"
    assert task["error"] == gpu_idle.REASON
    assert len(fake.submissions) == 1
    assert handle(Request("GET", "/api/v1/campaigns/study/artifacts",
                          query={"task_id": ["model-a"], "path": [gpu_idle.evidence(1)]})).status == 200


def test_constraint_gpu_submission_retains_exact_hardware_attestation(setup):
    spec, _ = setup
    resources = spec["tasks"][0]["resources"]
    resources.update(gpu_request_by_constraint=True, constraint="a100&a100-80g")
    campaign = campaigns.create(spec)
    task = campaigns._intent(campaign, campaign["tasks"][0])
    text = script(campaign["spec"]["backend"], campaign, task,
                  {"selected_partitions": ["gpu"], "qos": "normal"})
    assert "#SBATCH --gres=gpu:1\n" in text
    assert "#SBATCH --constraint=a100&a100-80g\n" in text
    assert "NVIDIA A100-SXM4-80GB" in text
    assert "81151" in text
    assert "HPC_PREFLIGHT" in text


@pytest.mark.parametrize("flag,constraint,message", [
    (True, "a100-80g", "exact gpu_type feature"),
    ("true", "a100", "must be a boolean"),
])
def test_constraint_gpu_submission_rejects_ambiguous_hardware(setup, flag, constraint, message):
    spec, _ = setup
    spec["tasks"][0]["resources"].update(gpu_request_by_constraint=flag, constraint=constraint)
    with pytest.raises(CampaignError, match=message):
        campaigns.create(spec)


def test_diagnostic_downloads_are_bounded_and_do_not_become_required_outputs(setup):
    spec, _ = setup
    campaign = campaigns.create(spec)
    task = campaigns._intent(campaign, campaign["tasks"][0])
    fake = FakeSlurm()
    local = fake.collect(campaign, task)
    metrics = local / ".controller/gpu-samples-1.csv"
    metrics.write_text("timestamp,uuid,utilization\nnow,GPU-test,90\n")
    (local / (task["job_name"] + ".err")).write_text("")
    (local / ".controller/unrelated-secret.txt").write_text("not a diagnostic")
    (local / ".controller/gpu-samples-2.csv").write_text("future attempt")
    campaigns._collect(campaign, task, fake, True)
    saved = store.read("study")["tasks"][0]
    assert saved["state"] == "completed"
    assert {r["path"] for r in saved["artifacts"]["files"]} == {"results.jsonl", "summary.json"}
    diagnostics = {r["path"]: r for r in saved["artifacts"]["controller_files"]}
    assert set(diagnostics) == {".controller/hardware-1.json", ".controller/gpu-samples-1.csv", task["job_name"] + ".err"}
    assert diagnostics[task["job_name"] + ".err"]["size_bytes"] == 0
    response = handle(Request("GET", "/api/v1/campaigns/study/artifacts", query={"task_id": [task["task_id"]], "path": [".controller/gpu-samples-1.csv"]}))
    assert response.status == 200
    assert campaigns.artifact("study", task["task_id"], ".controller/gpu-samples-1.csv").read_bytes() == metrics.read_bytes()
    for forbidden in (".controller/unrelated-secret.txt", ".controller/gpu-samples-2.csv"):
        with pytest.raises(FileNotFoundError):
            campaigns.artifact("study", task["task_id"], forbidden)
    metrics.unlink()
    metrics.symlink_to(local / "results.jsonl")
    with pytest.raises(FileNotFoundError):
        campaigns.artifact("study", task["task_id"], ".controller/gpu-samples-1.csv")


def test_failed_gpu_attestation_still_delivers_diagnostics(setup):
    spec, _ = setup
    campaign = campaigns.create(spec)
    task = campaigns._intent(campaign, campaign["tasks"][0])
    fake = FakeSlurm()
    fake.gpu_name = "different GPU"
    with pytest.raises(Conflict, match="hardware lock"):
        campaigns._collect(campaign, task, fake, True)
    saved = store.read("study")["tasks"][0]
    assert saved["artifacts"]["complete"] is False
    assert saved["artifacts"]["files"] == []
    path = campaigns.artifact("study", task["task_id"], ".controller/hardware-1.json")
    assert json.loads(path.read_text())["gpus"][0]["name"] == "different GPU"


@pytest.mark.parametrize("verified", [True, False])
def test_delivery_hashes_each_retrieved_file_once_and_records_the_published_diagnostics(setup, monkeypatch, verified):
    spec, _ = setup
    campaigns.create(spec)
    slurm = FakeSlurm()
    slurm.verified = verified
    worker_pass.tick("study", slurm)
    slurm.terminal()
    local = store.root("study") / "results" / "model-a"
    hashed = collections.Counter()
    real_open = Path.open

    def counting_open(self, mode="r", *args, **kwargs):
        if mode == "rb" and self.is_relative_to(local):
            hashed[self.relative_to(local).as_posix()] += 1
        return real_open(self, mode, *args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(Path, "open", counting_open)
        worker_pass.tick("study", slurm)
    task = store.read("study")["tasks"][0]
    published = [e["payload"]["controller_files"] for e in store.results("study")["events"] if e["kind"] == "diagnostics_available"]
    assert [[r["path"] for r in receipts] for receipts in published] == [[".controller/hardware-1.json"]]
    assert task["artifacts"]["controller_files"] == published[0]
    assert len(slurm.submissions) == 1
    if verified:
        assert task["state"] == "completed"
        assert hashed == {".controller/hardware-1.json": 1, "results.jsonl": 1, "summary.json": 1}
    else:
        assert task["state"] == "failed"
        assert "hardware attestation is missing, invalid" in task["error"]
        assert task["artifacts"]["complete"] is False
        assert hashed == {".controller/hardware-1.json": 1}
        assert json.loads(campaigns.artifact("study", "model-a", ".controller/hardware-1.json").read_text())["verified"] is False


def test_download_reads_only_the_target_task(setup, monkeypatch):
    spec, _ = setup
    spec["tasks"] = [{**copy.deepcopy(spec["tasks"][0]), "task_id": f"task-{n:03d}"} for n in range(128)]
    campaign = campaigns.create(spec)
    task = campaigns._intent(campaign, campaign["tasks"][64])
    campaigns._collect(store.read("study"), task, FakeSlurm(), True)
    artifacts = store.read("study")["tasks"][64]["artifacts"]
    receipts = {r["path"]: r for r in artifacts["files"] + artifacts["controller_files"]}
    decoded, statements = [], []
    original_decode, original_connect = store._decode, store._connect

    def decode(row):
        decoded.append(set(row.keys()))
        return original_decode(row)

    def connect(path):
        connection = original_connect(path)
        connection.set_trace_callback(statements.append)
        return connection

    monkeypatch.setattr(store, "_decode", decode)
    monkeypatch.setattr(store, "_connect", connect)
    for output in ("summary.json", ".controller/hardware-1.json"):
        decoded.clear(), statements.clear()
        data = campaigns.artifact("study", "task-064", output).read_bytes()
        assert len(data) == receipts[output]["size_bytes"]
        assert hashlib.sha256(data).hexdigest() == receipts[output]["sha256"]
        assert decoded == [{"spec", "artifacts"}]
        assert not any(table in sql for sql in statements for table in ("attempts", "events"))
    with pytest.raises(FileNotFoundError, match="^artifact has not been retrieved$"):
        campaigns.artifact("study", "task-000", "summary.json")


def test_download_tells_an_unknown_campaign_from_an_unknown_task(setup):
    spec, _ = setup
    campaigns.create(spec)

    def download(campaign_id, task_id, path="summary.json"):
        response = handle(Request("GET", f"/api/v1/campaigns/{campaign_id}/artifacts", query={"task_id": [task_id], "path": [path]}))
        return response.status, json.loads(response.body)["error"]

    assert download("missing", "model-a") == (404, "unknown campaign: missing")
    assert download("study", "model-z") == (404, "artifact is not a declared output or retrieved controller diagnostic")
    assert download("study", "model-a", "run.py") == (404, "artifact is not a declared output or retrieved controller diagnostic")
    assert download("study", "model-a") == (404, "artifact has not been retrieved")
    assert download("missing", "../model-a") == (400, "task_id must contain letters, digits, '.', '_', or '-'")
    assert download("missing", "model-a", "../summary.json") == (400, "output paths must stay inside the task output directory")
    assert download("bad$id", "model-a") == (400, "campaign_id must contain letters, digits, '.', '_', or '-'")


def test_bundle_rejects_symlink_and_dependency_cycle(setup):
    spec, _ = setup
    spec["tasks"][0]["depends_on"] = ["model-a"]
    with pytest.raises(CampaignError, match="cycle"):
        campaigns.create(spec)
    spec["tasks"][0]["depends_on"] = []
    source = Path(spec["bundle"]["path"])
    (source / "escape").symlink_to("/etc/passwd")
    with pytest.raises(CampaignError, match="symlink"):
        campaigns.create(spec)


def test_catalog_probe_failure_still_reconciles_tasks(setup):
    spec, _ = setup
    probes = []
    clock = FakeClock(monotonic=100.0)
    fake = FakeSlurm()

    def broken_probe():
        probes.append(True)
        raise RuntimeError("sacctmgr policy service unavailable")

    worker = campaigns.Worker(clock=clock, adapter=fake, refresh_catalog=broken_probe)
    assert worker.run_pass() is None
    assert probes == []
    campaigns.create(spec)
    staging.stage_next(adapter=fake)
    report = worker.run_pass()
    assert probes == [True]
    assert report["admission_progress"] == 1
    assert len(fake.submissions) == 1
    clock.elapsed = 999.0
    worker.run_pass()
    assert probes == [True]
    clock.elapsed = 1000.0
    worker.run_pass()
    assert probes == [True, True]
    assert any(entry["kind"] == "campaign-probe-error" for entry in events.recent(50))


def test_known_qos_submit_limit_caps_admission(setup, tmp_data_dir):
    spec, catalog = setup
    second = copy.deepcopy(spec["tasks"][0])
    second["task_id"] = "model-b"
    spec["tasks"].append(second)
    catalog["qos"]["normal"]["max_submit_jobs"] = 1
    campaigns.paths.write_json(tmp_data_dir / "controller/backend-catalog.json", catalog)
    campaigns.create(spec)
    fake = FakeSlurm()
    worker_pass.tick("study", fake)
    assert len(fake.submissions) == 1
    assert [t["state"] for t in store.read("study")["tasks"]] == ["accepted", "waiting"]


def test_current_controller_capacity_releases_cpu_without_raising_gpu_cap(setup, tmp_data_dir):
    spec, catalog = setup
    second = copy.deepcopy(spec["tasks"][0])
    second["task_id"] = "model-b"
    spec["tasks"].append(second)
    campaigns.configure({"max_active_tasks": 1, "max_active_gpus": 1})
    campaigns.create(spec)
    gpu = FakeSlurm()
    worker_pass.tick("study", gpu)
    assert len(gpu.submissions) == 1

    catalog["partitions"]["cpu"] = {"state": "UP", "allow_accounts": ["ALL"], "max_walltime_seconds": 86400}
    catalog["nodes"].append({"name": "cpu001", "cpus": 32, "memory_mb": 131072, "partitions": ["cpu"], "features": [], "gpus": {}})
    campaigns.paths.write_json(tmp_data_dir / "controller/backend-catalog.json", catalog)
    cpu_spec = copy.deepcopy(spec)
    cpu_spec["campaign_id"] = "grade"
    cpu_spec["tasks"] = [{"task_id": "checker", "argv": ["python3", "run.py"], "env": {},
                          "resources": {"gpu_count": 0, "cpus": 4, "memory_mb": 32768, "walltime_seconds": 3600, "partitions": ["cpu"]},
                          "outputs": ["summary.json"]}]
    campaigns.create(cpu_spec)
    cpu = FakeSlurm()
    cpu.receipt = {"outcome": "accepted", "job_id": "124"}
    worker_pass.tick("grade", cpu)
    assert not cpu.submissions

    campaigns.configure({"max_active_tasks": 2, "max_active_gpus": 1})
    worker_pass.tick("grade", cpu)
    assert len(cpu.submissions) == 1
    assert store.read("grade")["spec"]["backend"]["max_active_tasks"] == 1
    worker_pass.tick("study", gpu)
    assert len(gpu.submissions) == 1
    assert store.read("study")["tasks"][1]["state"] == "waiting"


@pytest.mark.parametrize("ceiling", ["max_active_tasks", "max_active_gpus"])
def test_reduced_current_ceiling_applies_to_already_accepted_campaign(setup, ceiling):
    spec, _ = setup
    second = copy.deepcopy(spec["tasks"][0])
    second["task_id"] = "model-b"
    spec["tasks"].append(second)
    campaigns.configure({"max_active_tasks": 2, "max_active_gpus": 2})
    campaigns.create(spec)
    store.record_transition("study", "model-b", "waiting", eligible_at=100)
    fake = FakeSlurm()
    worker_pass.tick("study", fake, clock=FakeClock(0))
    campaigns.configure({ceiling: 1, "remote_root": "/work/pi_test/new-location"})
    worker_pass.tick("study", fake, clock=FakeClock(200))
    assert len(fake.submissions) == 1
    assert store.read("study")["spec"]["backend"]["remote_root"] == "/work/pi_test/controller"


def test_blank_user_limits_preserve_known_account_ceiling(setup):
    spec, catalog = setup
    catalog["account"].update(name="pi_test", grp_tres="cpu=2,gres/gpu=1")
    catalog["associations"] = {"pi_test": {"qos": ["normal"], "grp_tres": None, "max_jobs": None}}
    result = campaigns.planner.select(spec["tasks"][0]["resources"], campaigns.settings(), catalog)
    assert not result["selected_partitions"]
    assert result["account_limits"]["grp_tres"] == "cpu=2,gres/gpu=1"


def test_accounting_reconciliation_crosses_midnight_utc_safely(setup):
    from controller.campaign_slurm import SlurmAdapter
    spec, _ = setup
    campaign = campaigns.create(spec)
    campaign["created_at"] = "2026-10-06T00:05:00+00:00"
    task = campaigns._intent(campaign, campaign["tasks"][0])
    output = f"QUEUE\nACCOUNTING\n123|{task['job_name']}|COMPLETED|0:0|gpu013|300|2026-10-06T00:05:01|2026-10-06T00:05:05|2026-10-06T00:10:05|gres/gpu:a100=1|||\n"
    transport = Canned(output)
    adapter = SlurmAdapter(campaign["spec"]["backend"], transport=transport)
    observed = adapter.observe(campaign, [task])
    assert observed[task["job_name"]]["state"] == "COMPLETED"
    assert "-S 2026-10-05T00:05:00 -E now" in transport.commands[0]


@pytest.mark.parametrize("live_state,accounting_state,reason,estimate", [
    ("PENDING", "PENDING", "Priority", "2026-10-06T04:30:00"),
    ("RUNNING", "PENDING", "gpu019", "N/A"),
    ("COMPLETING", "COMPLETED", "gpu019", "N/A"),
])
def test_live_queue_owns_state_and_keeps_accounting_details(setup, live_state, accounting_state, reason, estimate):
    from controller.campaign_slurm import SlurmAdapter
    spec, _ = setup
    campaign = campaigns.create(spec)
    task = campaigns._intent(campaign, campaign["tasks"][0])
    live_node = "(null)" if live_state == "PENDING" else "gpu019"
    output = f"QUEUE\n123|{task['job_name']}|{live_state}|{reason}|{live_node}|{estimate}\nACCOUNTING\n123|{task['job_name']}|{accounting_state}|0:0|None assigned|300|2026-10-06T00:05:01|Unknown|Unknown|gres/gpu:a100=1|128M|00:04:00|gres/gpuutil=42\n"
    output += f"123.batch|{task['job_name']}|FAILED|1:0|gpu019\n"
    transport = Canned(output)
    record = SlurmAdapter(campaign["spec"]["backend"], transport=transport).observe(campaign, [task])[task["job_name"]]
    assert isinstance(record, dict) and record["job_id"] == "123", record
    assert record["state"] == live_state
    assert record["node_list"] == live_node
    assert record["accounting_state"] == accounting_state
    assert record["alloc_tres"] == "gres/gpu:a100=1" and record["total_cpu"] == "00:04:00"
    assert record["pending_reason"] == (reason if live_state == "PENDING" else None)
    assert record["estimated_start"] == (estimate if live_state == "PENDING" else None)
    assert record["sources"] == ["QUEUE", "ACCOUNTING"]


def test_accounting_terminal_state_releases_only_after_queue_disappears(setup):
    from controller.campaign_slurm import SlurmAdapter
    spec, _ = setup
    campaign = campaigns.create(spec)
    task = campaigns._intent(campaign, campaign["tasks"][0])
    output = f"QUEUE\nACCOUNTING\n123|{task['job_name']}|COMPLETED|0:0|gpu019|300|2026-10-06T00:05:01|2026-10-06T00:05:05|2026-10-06T00:10:05|gres/gpu:a100=1|||\n"
    transport = Canned(output)
    record = SlurmAdapter(campaign["spec"]["backend"], transport=transport).observe(campaign, [task])[task["job_name"]]
    assert record["state"] == "COMPLETED" and record["source"] == "ACCOUNTING"
    assert record["sources"] == ["ACCOUNTING"]


def test_compact_queue_cli_uses_controller_observation_without_ssh(setup, monkeypatch, capsys):
    from controller import campaign_cli
    spec, _ = setup
    campaigns.create(spec)
    store.record_transition("study", "model-a", "accepted", job_id="123",
                            observation={"state": "PENDING", "pending_reason": "Priority", "estimated_start": None,
                                         "observed_at": "2026-10-06T04:00:00+00:00"})
    reads = []
    def read_controller(base, route, method="GET", payload=None):
        reads.append((route, method))
        response = handle(Request(method, route))
        assert response.status == 200
        return json.loads(response.body)
    monkeypatch.setattr(campaign_cli, "request", read_controller)
    assert campaign_cli.main(["queue", "study"]) == 0
    result = json.loads(capsys.readouterr().out)
    assert reads == [("/api/v1/campaigns/study/queue", "GET")]
    assert result["jobs"][0]["pending_reason"] == "Priority"
    assert result["jobs"][0]["estimated_start"] is None
    assert result["task_counts"] == {"accepted": 1}


def test_routine_polls_refresh_measurements_without_repeated_running_events(setup):
    spec, _ = setup
    campaigns.create(spec)
    fake = FakeSlurm()
    worker_pass.tick("study", fake)
    name = fake.submissions[0][0]
    fake.observations[name] = {"job_id": "123", "state": "RUNNING", "node_list": "gpu013", "observed_at": "first", "elapsed_seconds": 10, "total_cpu": "00:00:01"}
    worker_pass.tick("study", fake)
    cursor = store.results("study")["next_cursor"]
    fake.observations[name].update(observed_at="second", elapsed_seconds=40, total_cpu="00:00:30")
    worker_pass.tick("study", fake)
    assert not store.results("study", cursor)["events"]
    latest = store.read("study")["tasks"][0]["observation"]
    assert latest["observed_at"] == "second" and latest["elapsed_seconds"] == 40
    assert latest["total_cpu"] == "00:00:30"


def test_admission_count_bound_requests_immediate_reconciliation_until_no_eligible_work(setup):
    spec, _ = setup
    spec["max_concurrent"] = 3
    for identity in ("model-b", "model-c"):
        task = copy.deepcopy(spec["tasks"][0])
        task["task_id"] = identity
        spec["tasks"].append(task)
    campaigns.configure({"max_new_tasks_per_pass": 1})
    campaigns.create(spec)
    fake = FakeSlurm()
    first = worker_pass.tick("study", fake)
    assert len(fake.submissions) == 1 and first["continue_immediately"]
    second = worker_pass.tick("study", fake)
    assert len(fake.submissions) == 2 and second["continue_immediately"]
    final = worker_pass.tick("study", fake)
    assert len(fake.submissions) == 3 and not final["continue_immediately"]


def test_admission_time_budget_finishes_inflight_submission_then_reconciles_before_more_work(setup):
    spec, _ = setup
    campaigns.create(spec)
    another = copy.deepcopy(spec)
    another["campaign_id"] = "another-study"
    campaigns.create(another)
    clock = FakeClock()
    calls = []
    class SlowSubmit(FakeSlurm):
        def submit(self, campaign, task, placement):
            calls.append("submit")
            clock.elapsed += 11
            return super().submit(campaign, task, placement)
        def observe(self, campaign, tasks):
            calls.append("observe")
            return super().observe(campaign, tasks)
    fake = SlowSubmit()
    report = worker_pass.tick(adapter=fake, clock=clock)
    assert len(fake.submissions) == 1 and report["continue_immediately"]
    assert report["admission_seconds"] == 11
    calls.clear()
    worker_pass.tick(adapter=fake, clock=clock)
    assert calls == ["observe", "submit"] and len(fake.submissions) == 2


def test_slow_placement_does_not_defer_its_own_submission(setup, monkeypatch):
    spec, _ = setup
    campaigns.create(spec)
    another = copy.deepcopy(spec)
    another["campaign_id"] = "another-study"
    campaigns.create(another)
    clock = FakeClock()
    original = campaigns.planner.select

    def slow_select(*args, **kwargs):
        clock.elapsed += campaigns.settings()["admission_budget_seconds"] + 1
        return original(*args, **kwargs)

    monkeypatch.setattr(campaigns.planner, "select", slow_select)
    fake = FakeSlurm()
    report = worker_pass.tick(adapter=fake, clock=clock)
    assert len(fake.submissions) == 1 and report["continue_immediately"]
    worker_pass.tick(adapter=fake, clock=clock)
    assert len(fake.submissions) == 2


def test_full_capacity_and_no_progress_use_normal_polling(setup):
    spec, _ = setup
    spec["tasks"].append({**copy.deepcopy(spec["tasks"][0]), "task_id": "model-b"})
    campaigns.configure({"max_active_tasks": 1, "max_new_tasks_per_pass": 1})
    campaigns.create(spec)
    fake = FakeSlurm()
    assert not worker_pass.tick("study", fake)["continue_immediately"]
    assert len(fake.submissions) == 1
    assert not worker_pass.tick("study", fake)["continue_immediately"]
    assert len(fake.submissions) == 1


def test_admission_ignores_completed_bundles_and_preserves_global_capacity(setup, monkeypatch):
    spec, _ = setup
    fake = FakeSlurm()
    campaigns.create(spec)
    worker_pass.tick("study", fake)
    fake.terminal()
    worker_pass.tick("study", fake)
    assert store.read("study")["state"] == "completed"
    for identity in ("waiting-a", "waiting-b"):
        pending = copy.deepcopy(spec)
        pending["campaign_id"] = identity
        campaigns.create(pending)
    campaigns.configure({"max_active_gpus": 1})
    original_read, original_worker_read = store.read, store.worker_read

    def read_active_only(identity):
        if identity == "study":
            pytest.fail("completed bundle read during admission")
        return original_read(identity)

    def worker_read_active_only(identity, **kwargs):
        if identity == "study":
            pytest.fail("completed bundle read during a general pass")
        return original_worker_read(identity, **kwargs)

    def no_full_listing():
        pytest.fail("worker loaded every historical source manifest")

    monkeypatch.setattr(store, "read", read_active_only)
    monkeypatch.setattr(store, "worker_read", worker_read_active_only)
    monkeypatch.setattr(store, "listing", no_full_listing)
    fake.submissions.clear()
    first = worker_pass.tick(adapter=fake)
    assert first["admission_progress"] == 1 and len(fake.submissions) == 1
    assert len(store.tasks_in_states(lifecycle.ACTIVE)) == 1
    assert set(store.identities_excluding(lifecycle.CAMPAIGN_TERMINAL)) == {"waiting-a", "waiting-b"}
    campaigns.Worker(adapter=fake, refresh_catalog=lambda: None).run_pass()
    assert len(fake.submissions) == 1
    worker_pass.tick(adapter=fake)
    assert len(fake.submissions) == 1


def test_campaign_that_reconciliation_finishes_is_not_read_for_admission(setup, monkeypatch):
    spec, _ = setup
    fake = FakeSlurm()
    campaigns.create(spec)
    worker_pass.tick(adapter=fake)
    fake.terminal()
    reads = []
    original = store.worker_read

    def worker_read(identity, **kwargs):
        reads.append((identity, kwargs))
        return original(identity, **kwargs)

    monkeypatch.setattr(store, "worker_read", worker_read)
    worker_pass.tick(adapter=fake)
    assert store.read("study")["state"] == "completed"
    assert reads == [("study", {"attempt_identities": True})]


def test_failed_staging_has_no_immediate_retry_loop(setup):
    spec, _ = setup
    campaigns.create(spec)
    class FailedStage(FakeSlurm):
        def stage(self, campaign):
            raise RuntimeError("shared storage unavailable")
    fake = FailedStage()
    report = worker_pass.tick("study", fake)
    assert report["admission_progress"] == 0 and not report["continue_immediately"]
    assert not fake.submissions


def test_worker_skips_sleep_only_for_progress_with_deferred_eligible_admission(setup, monkeypatch):
    spec, _ = setup
    spec["tasks"].append({**copy.deepcopy(spec["tasks"][0]), "task_id": "model-b"})
    campaigns.configure({"max_new_tasks_per_pass": 1})
    campaigns.create(spec)
    fake = FakeSlurm()

    waits, stop = [], threading.Event()
    monkeypatch.setattr(campaigns.pass_wanted, "wait", lambda seen, seconds: (waits.append(seconds), stop.set()))
    staging.stage_next(adapter=fake)
    campaigns.Worker(clock=FakeClock(), adapter=fake, refresh_catalog=lambda: None, stop=stop).run()
    assert len(fake.submissions) == 2
    assert waits == [30]


@pytest.mark.parametrize("field,value", [
    ("pending_reason", "Resources"), ("estimated_start", "2026-10-06T06:00:00"),
    ("node_list", "gpu014"), ("fetch_attempts", 1),
])
def test_actionable_observation_changes_remain_in_incremental_stream(setup, field, value):
    spec, _ = setup
    campaigns.create(spec)
    observation = {"state": "PENDING", "job_id": "123", "pending_reason": "Priority", "estimated_start": None, "node_list": "", "fetch_attempts": 0}
    store.record_transition("study", "model-a", "accepted", job_id="123", observation=observation)
    cursor = store.results("study")["next_cursor"]
    observation[field] = value
    store.record_transition("study", "model-a", "accepted", observation=observation)
    assert len(store.results("study", cursor)["events"]) == 1


def test_retry_backoff_changes_remain_visible_even_with_same_waiting_state(setup):
    spec, _ = setup
    campaigns.create(spec)
    store.record_transition("study", "model-a", "waiting", eligible_at=60, error="preempted")
    cursor = store.results("study")["next_cursor"]
    store.record_transition("study", "model-a", "waiting", eligible_at=120, error="preempted")
    assert len(store.results("study", cursor)["events"]) == 1


def test_replaying_remote_submit_intent_consumes_one_sbatch(setup, tmp_path):
    from controller.campaign_slurm import SlurmAdapter
    spec, _ = setup
    campaign = campaigns.create(spec)
    task = campaigns._intent(campaign, campaign["tasks"][0])
    remote = tmp_path / "remote"
    (remote / "campaigns/study/jobs").mkdir(parents=True)
    (remote / "campaigns/study/receipts").mkdir()
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    counter = tmp_path / "submissions"
    (bin_dir / "sbatch").write_text('#!/bin/sh\necho accepted >>"' + str(counter) + '"\necho 123\n')
    (bin_dir / "sbatch").chmod(0o755)
    adapter = SlurmAdapter({**campaign["spec"]["backend"], "remote_root": str(remote)}, transport=cluster_access.LocalShell(path=[bin_dir]))
    placement = campaigns.planner.select(task["spec"]["resources"], campaigns.settings())
    assert adapter.submit(campaign, task, placement) == {"outcome": "accepted", "job_id": "123"}
    assert adapter.submit(campaign, task, placement) == {"outcome": "accepted", "job_id": "123"}
    assert counter.read_text().splitlines() == ["accepted"]


@pytest.mark.parametrize("message", [
    "Invalid generic resource (gres) specification",
    "Invalid time limit", "Invalid memory specification", "Invalid CPU count",
    "Invalid feature specification", "Job dependency problem",
    "Job violates accounting/QOS policy (job submit limit, user's size and/or time limits)",
    "site job_submit: a project tag is required",
    "site job_submit: checking request\nsbatch: error: Invalid partition name specified",
    "Unexpected message received",
])
def test_permanent_sbatch_error_rejects_once_and_fences_late_work(lost, message):
    lost.tool("sbatch", "printf '%s\\n' " + shlex.quote(message) + " >&2; exit 1")
    lost.tool("squeue", "exit 0")
    receipt = lost.submit()
    assert receipt["outcome"] == "rejected" and receipt["error"].strip() == message
    step = lifecycle.submitted(receipt, now=1000, retry_backoff_seconds=1)
    store.record_submission("study", "model-a", 1, receipt, step)
    clock = FakeClock(wall=1000)
    for _ in range(3):
        clock.now += lifecycle.WITHDRAW_SECONDS
        campaigns.tick("study", adapter=lost.adapter, clock=clock)
    campaign = store.read("study")
    assert campaign["state"] == "failed"
    attempt, = campaign["attempts"]
    assert attempt["state"] == "rejected"
    assert campaign["tasks"][0]["error"].strip() == message
    assert Path(str(lost.receipt) + ".start").readlink() == Path("withdrawn")
    assert lost.run() == 1 and not lost.worked()


@pytest.mark.parametrize("message, queue_rc, outcome", [
    ("Connection reset by peer", 0, "uncertain"),
    ("Socket timed out on send/recv operation", 0, "uncertain"),
    ("Zero Bytes were transmitted or received", 0, "uncertain"),
    ("Unable to contact slurm controller (receive failure)", 0, "uncertain"),
    ("Unable to contact slurm controller (send failure)", 0, "uncertain"),
    ("Unable to contact slurm controller (shutdown failure)", 0, "uncertain"),
    ("Invalid time limit", 1, "uncertain"),
    ("QOSMaxSubmitJobPerUserLimit\nJob violates accounting/QOS policy", 0, "waiting"),
    ("AssocMaxSubmitJobLimit", 1, "waiting"),
    ("Unable to contact slurm controller (connect failure)", 0, "waiting"),
    ("QOSMaxSubmitJobPerUserLimit\nConnection reset by peer", 0, "uncertain"),
])
def test_ambiguous_or_retryable_sbatch_errors_do_not_set_a_marker(lost, message, queue_rc, outcome):
    lost.tool("sbatch", "printf '%s\\n' " + shlex.quote(message) + " >&2; exit 1")
    lost.tool("squeue", f"exit {queue_rc}")
    assert lost.submit()["outcome"] == outcome
    assert not Path(str(lost.receipt) + ".start").is_symlink()


@pytest.mark.parametrize("rc, stdout, stderr, outcome", [
    (255, "", "ssh: connect to host cluster.test port 22: Connection refused\n", "waiting"),
    (255, "", "ssh: Could not resolve hostname cluster.test: Name or service not known\n", "waiting"),
    (255, "", "ssh: connect to host cluster.test port 22: Connection timed out\n", "waiting"),
    (1, "", "ssh: connect to host cluster.test port 22: Connection refused\n", "uncertain"),
    (255, "remote output\n", "ssh: connect to host cluster.test port 22: Connection refused\n", "uncertain"),
    (255, "", "mux_client_request_session: read from master failed: Broken pipe\n"
     "ssh: connect to host cluster.test port 22: Connection refused\n", "uncertain"),
    (255, "", "mux_client_request_session: read from master failed: Broken pipe\n"
     "ssh: Could not resolve hostname cluster.test: Name or service not known\n", "uncertain"),
    (0, "HPC_JOB_SCRIPT_NOT_SUBMITTED\n",
     "mux_client_request_session: read from master failed: Broken pipe\n", "uncertain"),
    (255, "", "Connection to cluster.test closed by remote host.\n", "uncertain"),
    (255, "", "ssh: connection timed out", "uncertain"),
    (None, "", "", "uncertain"),
])
def test_only_confirmed_ssh_connect_failures_retry_the_same_attempt(lost, monkeypatch, rc, stdout, stderr, outcome):
    def run(*args, **kwargs):
        if rc is None:
            raise subprocess.TimeoutExpired("ssh", 60)
        return subprocess.CompletedProcess([], rc, stdout, stderr)

    monkeypatch.setattr(lost.adapter.transport, "run", run)
    receipt = lost.submit()
    assert receipt["outcome"] == outcome
    if outcome == "waiting":
        step = lifecycle.submitted(receipt, now=1000, retry_backoff_seconds=60)
        store.record_submission("study", "model-a", 1, receipt, step)
        task, = store.read("study")["tasks"]
        assert (task["attempt"], task["eligible_at"]) == (0, 1060)


@pytest.mark.parametrize("failure, outcome", [
    ("reset-before-banner", "waiting"),
    ("banner-timeout", "waiting"),
    ("multiple-connect-errors", "waiting"),
    ("close-after-banner", "uncertain"),
    ("reset-without-exchange-line", "uncertain"),
    ("timeout-without-exchange-line", "uncertain"),
    ("mux-then-banner-timeout", "uncertain"),
])
def test_openssh_submission_failures(lost, monkeypatch, failure, outcome):
    # Bypass the test suite's SSH stub and the operator's SSH configuration.
    ssh = shutil.which("ssh", path=os.defpath)
    if ssh is None:
        pytest.skip("OpenSSH client required")
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        if failure != "multiple-connect-errors":
            listener.listen()
        listener.settimeout(5)
        command = [ssh, "-F", "/dev/null", "-o", "BatchMode=yes", "-o", "ConnectTimeout=1",
                   "-p", str(listener.getsockname()[1]), "test@127.0.0.1", "true"]
        with subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
                              env={**os.environ, "LC_ALL": "C"}) as client:
            try:
                if failure == "multiple-connect-errors":
                    stdout, stderr = client.communicate(timeout=5)
                else:
                    connection, _ = listener.accept()
                    with connection:
                        connection.settimeout(5)
                        if failure.startswith("reset-"):
                            assert connection.recv(4096)
                            connection.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
                            connection.close()
                        elif failure == "close-after-banner":
                            connection.sendall(b"SSH-2.0-loopback-test\r\n")
                            connection.shutdown(socket.SHUT_WR)
                        stdout, stderr = client.communicate(timeout=5)
            finally:
                client.kill()
        assert client.returncode == 255 and stdout == ""

    lines = stderr.splitlines(keepends=True)
    if failure.startswith("reset-"):
        assert len(lines) == 2 and lines[0].startswith("kex_exchange_identification: ")
        assert lines[1].startswith("Connection reset by ")
    elif "timeout" in failure:
        assert len(lines) == 2 and lines[0].strip() == "Connection timed out during banner exchange"
        assert lines[1].startswith("Connection to ") and lines[1].strip().endswith(" timed out")
    elif failure == "close-after-banner":
        assert len(lines) == 1 and lines[0].startswith("Connection closed by ")
    else:
        assert len(lines) == 1 and lines[0].startswith("ssh: connect to host ")

    if failure == "multiple-connect-errors":
        stderr *= 2
    elif failure.endswith("-without-exchange-line"):
        stderr = lines[-1]
    elif failure == "mux-then-banner-timeout":
        stderr = "mux_client_request_session: read from master failed: Broken pipe\n" + stderr
    monkeypatch.setattr(lost.adapter.transport, "run",
                        lambda *args, **kwargs: subprocess.CompletedProcess(command, client.returncode, stdout, stderr))
    receipt = lost.submit()
    assert receipt["outcome"] == outcome
    step = lifecycle.submitted(receipt, now=1000, retry_backoff_seconds=60)
    assert (step.state, step.fields["eligible_at"]) == (outcome, 1060 if outcome == "waiting" else 1600)


def test_a_full_submit_limit_keeps_the_task_and_its_attempt_budget(setup):
    spec, _ = setup
    spec["tasks"].append(dict(copy.deepcopy(spec["tasks"][0]), task_id="model-b"))
    campaigns.create(spec)
    fake, clock = FakeSlurm(), FakeClock(wall=1000.0)
    fake.receipt = {"outcome": "waiting", "error": "sbatch: error: QOSMaxSubmitJobPerUserLimit"}
    worker_pass.tick("study", fake, clock)
    assert len(fake.submissions) == 1, "one refusal ends the admission of this campaign for the pass"
    for _ in range(4):
        clock.now += 1000
        worker_pass.tick("study", fake, clock)
    campaign = store.read("study")
    first = campaign["tasks"][0]
    assert campaign["state"] == "running" and first["state"] == "waiting" and first["attempt"] == 0
    assert "QOSMaxSubmitJobPerUserLimit" in first["error"] and first["eligible_at"] > clock.now
    refused = [a for a in campaign["attempts"] if a["task_id"] == "model-a"]
    assert [(a["attempt"], a["state"], a["job_id"]) for a in refused] == [(1, "rejected", None)]
    fake.receipt = {"outcome": "accepted", "job_id": "123"}
    campaigns.cancel("study", adapter=fake)
    assert store.read("study")["state"] == "cancelled" and fake.cancelled == [[]]


def test_a_refused_attempt_is_submitted_again_and_can_still_retry_after_preemption(setup):
    spec, _ = setup
    campaigns.create(spec)
    fake, clock = FakeSlurm(), FakeClock(wall=1000.0)
    outcomes = iter([{"outcome": "waiting", "error": "limit"}, {"outcome": "accepted", "job_id": "123"},
                     {"outcome": "waiting", "error": "limit"}, {"outcome": "accepted", "job_id": "124"}])
    fake.submit = lambda campaign, task, placement: (fake.submissions.append((task["job_name"], placement)), next(outcomes))[1]
    def step():
        clock.now += 1000
        worker_pass.tick("study", fake, clock)
        return store.read("study")
    step()
    campaign = step()
    assert campaign["tasks"][0]["state"] == "accepted" and campaign["tasks"][0]["attempt"] == 1
    assert campaign["attempts"][0]["receipt"]["outcome"] == "accepted" and campaign["tasks"][0]["error"] is None
    assert fake.submissions[0][0] == fake.submissions[1][0]
    fake.terminal("NODE_FAIL")
    campaign = step()
    campaign = step() if campaign["tasks"][0]["attempt"] == 1 and len(fake.submissions) == 2 else campaign
    assert campaign["tasks"][0]["state"] == "waiting" and campaign["tasks"][0]["attempt"] == 1
    assert [(a["attempt"], a["state"], a["job_id"]) for a in campaign["attempts"]] == [(1, "NODE_FAIL", "123"), (2, "rejected", None)]
    campaign = step()
    assert campaign["tasks"][0]["attempt"] == 2 and campaign["tasks"][0]["job_id"] == "124"
    fake.terminal(job_id="124")
    assert step()["state"] == "completed"


def test_a_refusal_keeps_the_record_of_the_attempt_before_it(setup):
    spec, _ = setup
    campaigns.create(spec)
    fake, clock = FakeSlurm(), FakeClock(wall=1000.0)
    worker_pass.tick("study", fake, clock)
    fake.terminal("NODE_FAIL")
    fake.receipt = {"outcome": "waiting", "error": "limit"}
    for _ in range(3):
        clock.now += 1000
        worker_pass.tick("study", fake, clock)
    task, = store.read("study")["tasks"]
    assert (task["state"], task["attempt"], task["job_id"], task["error"]) == ("waiting", 1, "123", "limit")
    campaigns.cancel("study", adapter=fake)
    campaign = store.read("study")
    assert campaign["state"] == "cancelled"
    assert [(a["attempt"], a["state"], a["job_id"]) for a in campaign["attempts"]] == [(1, "NODE_FAIL", "123"), (2, "rejected", None)]


def test_a_full_qos_does_not_hold_back_the_tasks_of_another_qos(setup, monkeypatch):
    spec, _ = setup
    spec["tasks"] += [dict(copy.deepcopy(spec["tasks"][0]), task_id="model-b"), dict(copy.deepcopy(spec["tasks"][0]), task_id="model-c")]
    campaigns.create(spec)
    qos = iter(["short", "short", "normal"])
    monkeypatch.setattr(campaigns.planner, "select", lambda *a, **k: {
        "warnings": [], "selected_partitions": ["gpu"], "partitions": [], "qos": next(qos), "qos_limits": {}, "account_limits": {}})
    fake = FakeSlurm()
    fake.submit = lambda campaign, task, placement: (fake.submissions.append((task["task_id"], placement["qos"])),
        {"outcome": "waiting", "error": "limit"} if placement["qos"] == "short" else {"outcome": "accepted", "job_id": "123"})[1]
    worker_pass.tick("study", fake, FakeClock(wall=1000.0))
    assert fake.submissions == [("model-a", "short"), ("model-c", "normal")]


def test_a_stopping_worker_submits_nothing_more(setup):
    spec, _ = setup
    spec["tasks"].append(dict(copy.deepcopy(spec["tasks"][0]), task_id="model-b"))
    campaigns.create(spec)
    fake, stop = FakeSlurm(), threading.Event()
    while staging.stage_next(adapter=fake):
        pass
    submit = fake.submit
    def last(*args):
        stop.set()
        return submit(*args)
    fake.submit = last
    campaigns.tick(adapter=fake, stop=stop)
    assert len(fake.submissions) == 1
    assert [t["state"] for t in store.read("study")["tasks"]] == ["accepted", "waiting"]


def test_an_attempt_with_a_job_never_gets_a_second_intent(setup):
    spec, _ = setup
    campaign = campaigns.create(spec)
    fake = FakeSlurm()
    worker_pass.tick("study", fake)
    with pytest.raises(store.Conflict, match="submission intent"):
        campaigns._intent(campaign, campaign["tasks"][0])


def test_a_job_that_slurm_created_before_the_connection_broke_is_found(setup, tmp_path):
    """sbatch reported a failure, but Slurm knows the unique job name."""
    spec, _ = setup
    campaign = campaigns.create(spec)
    task = campaigns._intent(campaign, campaign["tasks"][0])
    remote = tmp_path / "remote"
    (remote / "campaigns/study/jobs").mkdir(parents=True)
    (remote / "campaigns/study/receipts").mkdir()
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    (bin_dir / "sbatch").write_text("#!/bin/sh\necho 'sbatch: error: Batch job submission failed: Connection reset by peer' >&2\nexit 1\n")
    (bin_dir / "squeue").write_text('#!/bin/sh\n[ "$5" = "' + task["job_name"] + '" ] && cat "' + str(tmp_path / "queue") + '"\n')
    for tool in bin_dir.iterdir():
        tool.chmod(0o755)
    adapter = SlurmAdapter({**campaign["spec"]["backend"], "remote_root": str(remote)}, transport=cluster_access.LocalShell(path=[bin_dir]))
    placement = campaigns.planner.select(task["spec"]["resources"], campaigns.settings())
    assert adapter.submit(campaign, task, placement)["outcome"] == "uncertain", "squeue failed, so nothing proves a refusal"
    (tmp_path / "queue").write_text("")
    assert adapter.submit(campaign, task, placement)["outcome"] == "uncertain", "Slurm can still create the job"
    (tmp_path / "queue").write_text("987\n")
    assert adapter.submit(campaign, task, placement) == {"outcome": "accepted", "job_id": "987"}
    (tmp_path / "queue").write_text("")
    assert adapter.submit(campaign, task, placement) == {"outcome": "accepted", "job_id": "987"}


def test_collects_a_job_that_ended_before_the_failed_sbatch_reply(setup, tmp_path):
    spec, catalog = setup
    catalog["partitions"]["cpu"] = catalog["partitions"]["gpu"]
    catalog["nodes"][0]["partitions"].append("cpu")
    campaigns.paths.write_json(catalog_module.path(), catalog)
    spec["tasks"][0].pop("model_class")
    spec["tasks"][0]["resources"] = {"gpu_count": 0, "cpus": 1, "memory_mb": 1024, "walltime_seconds": 600}
    spec["tasks"][0]["argv"] = ["sh", "-c", 'echo "{}" >"$HPC_OUTPUT_DIR/results.jsonl"; echo "{}" >"$HPC_OUTPUT_DIR/summary.json"']
    remote = tmp_path / "remote"
    base = remote / "campaigns/study"
    for name in ("jobs", "logs", "receipts", "outputs", "source"):
        (base / name).mkdir(parents=True)
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    attempts = tmp_path / "attempts"
    accounting = tmp_path / "accounting"
    visible = tmp_path / "accounting-visible"
    tools = {
        "sbatch": f'''for job; do :; done
printf 'submitted\\n' >>'{attempts}'
bash "$job" || exit 2
name=$(basename "$job" .sh)
printf '123|%s|COMPLETED|0:0|node|1|||||||\\n' "$name" >'{accounting}'
echo 'sbatch: error: Batch job submission failed: Unexpected message received' >&2
exit 1
''',
        "squeue": "exit 0\n",
        "sacct": f"if test -f '{visible}'; then cat '{accounting}'; fi\n",
    }
    for name, body in tools.items():
        tool = bin_dir / name
        tool.write_text("#!/bin/sh\n" + body)
        tool.chmod(0o755)
    campaign = campaigns.create(spec)
    adapter = SlurmAdapter({**campaign["spec"]["backend"], "remote_root": str(remote)},
                           transport=cluster_access.LocalShell(path=[bin_dir]))
    adapter.stage = lambda campaign: {}
    clock = FakeClock(wall=1000)
    worker_pass.tick("study", adapter, clock)
    assert accounting.exists(), "the fake Slurm job ran and ended"
    assert store.read("study")["tasks"][0]["state"] == "uncertain"
    clock.now += lifecycle.WITHDRAW_SECONDS
    worker_pass.tick("study", adapter, clock)
    task, = store.read("study")["tasks"]
    assert task["state"] == "uncertain" and "started" in task["error"]
    visible.touch()
    worker_pass.tick("study", adapter, clock)
    campaign = store.read("study")
    assert campaign["state"] == "completed"
    task, = campaign["tasks"]
    assert (task["job_id"], task["attempt"]) == ("123", 1)
    assert attempts.read_text().splitlines() == ["submitted"]


@pytest.fixture
def lost(setup, tmp_path):
    """An attempt with a recorded intent, its adapter over a local shell, and its files on Unity."""
    spec, _ = setup
    spec["tasks"][0].update(argv=["sh", "-c", "echo ran >>" + str(tmp_path / "work")],
                            resources={"gpu_count": 0, "cpus": 1, "memory_mb": 1024, "walltime_seconds": 600})
    spec["tasks"][0].pop("model_class")
    campaign = campaigns.create(spec)
    task = campaigns._intent(campaign, campaign["tasks"][0])
    remote, bin_dir = tmp_path / "remote site", tmp_path / "bin"
    base = remote / "campaigns/study"
    for name in ("jobs", "logs", "receipts", "outputs", "source"):
        (base / name).mkdir(parents=True)
    bin_dir.mkdir()
    (bin_dir / "sbatch").write_text('#!/bin/sh\nfor last; do :; done\necho "$last" >>"' + str(tmp_path / "queue") + '"\necho 123\n')
    (bin_dir / "sbatch").chmod(0o755)
    settings = {**campaign["spec"]["backend"], "remote_root": str(remote)}
    adapter = SlurmAdapter(settings, transport=cluster_access.LocalShell(path=[bin_dir]))
    placement = {"selected_partitions": ["cpu"], "qos": "normal"}
    job = base / "jobs" / (task["job_name"] + ".sh")

    class Lost:
        receipt = base / "receipts" / task["job_name"]
        def submit(self):
            return adapter.submit(campaign, task, placement)
        def upload(self):
            job.write_text(script(settings, campaign, task, placement))
        def withdraw(self):
            return adapter.withdraw(campaign, [task])[task["job_name"]]
        def run(self):
            return subprocess.run(["bash", str(job)], capture_output=True, text=True, timeout=20).returncode
        def worked(self):
            return (tmp_path / "work").exists()
        def queued(self):
            return (tmp_path / "queue").exists()
        def tool(self, name, body):
            path = bin_dir / name
            path.write_text("#!/bin/sh\n" + body + "\n")
            path.chmod(0o755)
        def mark_uncertain(self):
            store.record_transition(campaign["id"], task["task_id"], "uncertain")
    Lost.job = job
    Lost.adapter = adapter
    Lost.queue = tmp_path / "queue"
    return Lost()


def test_a_withdrawn_attempt_does_no_work_when_its_job_starts_late(lost):
    lost.upload()
    assert lost.withdraw() == {"outcome": "withdrawn"}
    assert lost.withdraw() == {"outcome": "withdrawn"}, "a repeated call gives the same answer"
    assert lost.run() == 1 and not lost.worked()


def test_a_late_submission_shell_does_not_submit_a_withdrawn_attempt(lost):
    assert lost.withdraw() == {"outcome": "withdrawn"}, "no job script arrived, so no job can exist"
    assert lost.submit()["outcome"] == "uncertain"
    assert not lost.queued()


def test_an_attempt_whose_job_started_cannot_be_withdrawn(lost):
    lost.upload()
    assert lost.run() == 0 and lost.worked()
    answer = lost.withdraw()
    assert answer["outcome"] == "uncertain" and "started" in answer["error"]
    assert lost.run() == 0, "a job that Slurm starts again keeps its attempt"


@pytest.mark.parametrize("field, invalid", [
    ("operator", "x" * 101), ("reason", "x" * 501),
    ("operator", "person\nname"), ("reason", "reason\x00text"),
])
def test_close_uncertain_rejects_invalid_audit_text(lost, field, invalid):
    lost.mark_uncertain()
    body = {"task_id": "model-a", "attempt": 1, "operator": "operator-test", "reason": "checked", field: invalid}
    reply = handle(Request("POST", "/api/v1/campaigns/study/close-uncertain", body=json.dumps(body).encode()))
    assert reply.status == 400
    assert not Path(str(lost.receipt) + ".start").is_symlink()


@pytest.mark.parametrize("evidence", [None, "squeue", "sacct", "marker", "receipt", "query-failed"])
def test_close_uncertain_checks_slurm_and_journals_the_operator(lost, monkeypatch, evidence):
    from controller import campaign_cli

    lost.mark_uncertain()
    for command in ("squeue", "sacct"):
        body = "exit 0"
        if command == evidence:
            body = f"echo '123|{lost.receipt.name}|COMPLETED|0:0|node'"
        if command == "sacct" and evidence == "query-failed":
            body = "exit 1"
        lost.tool(command, body)
    if evidence == "marker":
        lost.upload()
        assert lost.run() == 0
    if evidence == "receipt":
        assert lost.submit()["outcome"] == "accepted"
    monkeypatch.setattr(campaigns, "slurm_adapter", lambda *args: lost.adapter)

    def request(_base, route, method, payload):
        response = handle(Request(method, route, body=json.dumps(payload).encode()))
        assert response.status == (200 if evidence is None else 409)
        if response.status != 200:
            raise urllib.error.HTTPError(route, response.status, "conflict", {}, io.BytesIO(response.body))
        return json.loads(response.body)

    monkeypatch.setattr(campaign_cli, "request", request)
    assert campaign_cli.main(["close-uncertain", "study", "model-a", "1", "--operator", "operator-test",
                              "--reason", "checked the scheduler history"]) == (0 if evidence is None else 1)
    campaign = store.read("study")
    events = [event for event in store.results("study")["events"] if event["kind"] == "uncertain_closed"]
    task, = campaign["tasks"]
    if evidence is None:
        assert task["state"] == "waiting" and campaign["attempts"][0]["state"] == "cancelled"
        event, = events
        assert event["payload"] == {"attempt": 1, "job_name": lost.receipt.name,
                                    "operator": "operator-test", "reason": "checked the scheduler history"}
        lost.upload()
        assert lost.run() == 1 and not lost.worked()
    else:
        assert task["state"] == "uncertain" and not events


def test_a_receipt_answers_a_lost_submission(lost):
    assert lost.submit() == {"outcome": "accepted", "job_id": "123"}
    assert lost.withdraw() == {"outcome": "accepted", "job_id": "123"}
    assert lost.run() == 0 and lost.worked()


def test_sends_script_and_submits_in_a_single_remote_call(lost, monkeypatch):
    run = lost.adapter.transport.run
    calls = []

    def record(command, *, timeout, input=None):
        calls.append(input)
        return run(command, timeout=timeout, input=input)

    monkeypatch.setattr(lost.adapter.transport, "run", record)
    assert lost.submit() == {"outcome": "accepted", "job_id": "123"}
    assert calls == [lost.job.read_text()]


def test_a_lost_connection_after_sbatch_keeps_one_job(lost, monkeypatch):
    run = lost.adapter.transport.run

    def disconnect(command, *, timeout, input=None):
        reply = run(command, timeout=timeout, input=input)
        assert reply.stdout == "123\n"
        return subprocess.CompletedProcess([], 255, "", "connection closed before the receipt arrived")

    with monkeypatch.context() as patch:
        patch.setattr(lost.adapter.transport, "run", disconnect)
        receipt = lost.submit()
    assert receipt["outcome"] == "uncertain"
    step = lifecycle.submitted(receipt, now=1000, retry_backoff_seconds=1)
    store.record_submission("study", "model-a", 1, receipt, step)
    for command in ("squeue", "sacct"):
        lost.tool(command, "exit 0")
    campaigns.tick("study", adapter=lost.adapter, clock=FakeClock(wall=1600))
    task, = store.read("study")["tasks"]
    assert (task["state"], task["job_id"], task["attempt"]) == ("accepted", "123", 1)
    assert lost.queue.read_text().splitlines() == [str(lost.job)]


def test_a_running_submission_shell_holds_off_the_withdrawal(lost):
    lost.upload()
    with open(str(lost.receipt) + ".lock", "w") as handle:
        fcntl.flock(handle, fcntl.LOCK_EX)
        assert lost.withdraw() == {"outcome": "uncertain", "error": "the submission command still runs on Unity"}
    assert lost.withdraw() == {"outcome": "withdrawn"}


def test_a_job_script_without_the_start_guard_is_never_withdrawn(lost):
    lost.upload()
    lost.job.write_text("".join(line for line in lost.job.read_text().splitlines(True) if ".start" not in line))
    answer = lost.withdraw()
    assert answer["outcome"] == "uncertain" and "before 0.33.0" in answer["error"]
    assert not os.path.lexists(str(lost.receipt) + ".start")


def test_a_marker_name_in_the_task_command_is_no_start_guard(lost):
    lost.upload()
    unguarded = "".join(line for line in lost.job.read_text().splitlines(True) if ".start" not in line)
    lost.job.write_text(unguarded + "# receipts/" + lost.receipt.name + ".start\n")
    assert lost.withdraw()["outcome"] == "uncertain"


def test_a_short_script_is_not_submitted_and_does_not_replace_the_script(lost, monkeypatch):
    lost.upload()
    whole = lost.job.read_text()
    run = lost.adapter.transport.run

    def partial(command, *, timeout, input=None):
        return run(command, timeout=timeout, input=input[:40])

    with monkeypatch.context() as patch:
        patch.setattr(lost.adapter.transport, "run", partial)
        assert lost.submit()["outcome"] == "waiting"
    assert lost.job.read_text() == whole and not lost.queued()
    assert lost.submit() == {"outcome": "accepted", "job_id": "123"}
    assert lost.job.read_text() == whole and sorted(p.name for p in lost.job.parent.iterdir()) == [lost.job.name]


def test_an_unreadable_campaign_directory_proves_nothing(lost):
    lost.receipt.parent.rmdir()
    with pytest.raises(RuntimeError, match="lost submission"):
        lost.withdraw()


def test_a_lost_submission_starts_a_new_attempt_only_after_its_withdrawal(setup):
    spec, _ = setup
    campaigns.create(spec)
    fake, clock, asked = FakeSlurm(), FakeClock(wall=1000.0), []
    answer = {"outcome": "uncertain", "error": "the submission command still runs on Unity"}
    fake.receipt = {"outcome": "uncertain", "error": "ssh connection lost"}
    fake.withdraw = lambda campaign, tasks: asked.append([t["job_name"] for t in tasks]) or {t["job_name"]: answer for t in tasks}
    def passes(seconds):
        clock.now += seconds
        worker_pass.tick(adapter=fake, clock=clock)
        return store.read("study")["tasks"][0]
    assert passes(0)["state"] == "uncertain"
    assert passes(599)["state"] == "uncertain" and not asked
    task = passes(1)
    assert (task["state"], task["error"], len(asked)) == ("uncertain", answer["error"], 1)
    passes(599)
    assert len(asked) == 1
    answer = {"outcome": "withdrawn"}
    fake.receipt = {"outcome": "accepted", "job_id": "124"}
    task = passes(1)
    assert (task["state"], task["attempt"], task["job_id"]) == ("accepted", 2, "124")
    names = [name for name, _ in fake.submissions]
    assert len(set(names)) == 2 and asked == [[names[0]]] * 2
    assert [(a["attempt"], a["state"], a["job_id"]) for a in store.read("study")["attempts"]] == [(1, "cancelled", None), (2, "accepted", "124")]


def test_a_withdrawn_attempt_uses_nothing_of_the_attempt_budget(setup):
    spec, _ = setup
    campaigns.create(spec)
    fake, clock = FakeSlurm(), FakeClock(wall=1000.0)
    fake.receipt = {"outcome": "uncertain", "error": "ssh connection lost"}
    fake.withdraw = lambda campaign, tasks: {t["job_name"]: {"outcome": "withdrawn"} for t in tasks}
    worker_pass.tick(adapter=fake, clock=clock)
    fake.receipt = {"outcome": "accepted", "job_id": "124"}
    for state in (None, "NODE_FAIL", "NODE_FAIL"):
        if state:
            fake.terminal(state, "124")
        clock.now += 600
        worker_pass.tick(adapter=fake, clock=clock)
        clock.now += 600
        worker_pass.tick(adapter=fake, clock=clock)
    assert [a["state"] for a in store.read("study")["attempts"]] == ["cancelled", "NODE_FAIL", "failed"]


def test_a_cancelled_campaign_ends_after_the_withdrawal_of_its_lost_submission(setup):
    spec, _ = setup
    campaigns.create(spec)
    fake, clock = FakeSlurm(), FakeClock(wall=1000.0)
    fake.receipt = {"outcome": "uncertain", "error": "ssh connection lost"}
    fake.withdraw = lambda campaign, tasks: {t["job_name"]: {"outcome": "withdrawn"} for t in tasks}
    worker_pass.tick(adapter=fake, clock=clock)
    campaigns.cancel("study", adapter=fake)
    clock.now += 600
    worker_pass.tick(adapter=fake, clock=clock)
    campaign = store.read("study")
    assert (campaign["state"], campaign["tasks"][0]["state"], len(fake.submissions)) == ("cancelled", "cancelled", 1)


@pytest.mark.parametrize("found", [None, {"outcome": "accepted", "job_id": "123"}])
def test_a_failed_check_or_a_receipt_never_starts_a_second_attempt(setup, found):
    spec, _ = setup
    campaigns.create(spec)
    fake, clock = FakeSlurm(), FakeClock(wall=1000.0)
    fake.receipt = {"outcome": "uncertain", "error": "ssh connection lost"}
    def withdraw(campaign, tasks):
        if found is None:
            raise RuntimeError("ssh: connection timed out")
        return {tasks[0]["job_name"]: found}
    fake.withdraw = withdraw
    worker_pass.tick(adapter=fake, clock=clock)
    clock.now += 600
    worker_pass.tick(adapter=fake, clock=clock)
    campaign = store.read("study")
    task = campaign["tasks"][0]
    assert len(fake.submissions) == 1 and campaign["error"] is None
    assert (task["state"], task["job_id"]) == (("uncertain", None) if found is None else ("accepted", "123"))


@pytest.mark.parametrize("cancelled", [False, True])
def test_one_ambiguous_attempt_does_not_stop_its_siblings(setup, cancelled):
    spec, _ = setup
    spec["tasks"].append(dict(copy.deepcopy(spec["tasks"][0]), task_id="model-b"))
    campaigns.create(spec)
    fake = FakeSlurm()
    ids = iter(("123", "124"))
    fake.submit = lambda campaign, task, placement: (fake.submissions.append((task["job_name"], placement)), {"outcome": "accepted", "job_id": next(ids)})[1]
    worker_pass.tick(adapter=fake)
    if cancelled:
        campaigns.cancel("study", adapter=fake)
    (a, _), (b, _) = fake.submissions
    fake.observations = {a: RuntimeError("multiple scheduler jobs match one submission intent"),
                         b: {"job_id": "124", "state": "CANCELLED" if cancelled else "COMPLETED", "exit_code": "0:0"}}
    for _ in range(3):
        worker_pass.tick(adapter=fake)
    campaign = store.read("study")
    assert [t["state"] for t in campaign["tasks"]] == ["accepted", "cancelled" if cancelled else "completed"]
    assert campaign["error"] == "reconcile: multiple scheduler jobs match one submission intent"


def test_a_failed_scancel_is_recorded_and_sent_again(setup):
    spec, _ = setup
    campaigns.create(spec)
    fake = FakeSlurm()
    worker_pass.tick(adapter=fake)
    works = fake.cancel
    def gone(jobs):
        raise RuntimeError("scancel: Unable to contact slurm controller")
    fake.cancel = gone
    campaign = campaigns.cancel("study", adapter=fake)
    assert campaign["state"] == "cancelling" and "Unable to contact" in campaign["error"]
    fake.cancel = works
    fake.observations = {fake.submissions[0][0]: {"job_id": "123", "state": "RUNNING"}}
    worker_pass.tick(adapter=fake)
    assert fake.cancelled == [["123"]] and store.read("study")["error"] is None


def test_cancel_sends_no_job_that_already_ended(setup):
    spec, _ = setup
    campaigns.create(spec)
    fake = FakeSlurm()
    worker_pass.tick(adapter=fake)
    fake.terminal()
    fake.fetch_failure = True
    worker_pass.tick(adapter=fake)
    assert store.read("study")["tasks"][0]["state"] == "fetching"
    campaigns.cancel("study", adapter=fake)
    assert fake.cancelled == [[]]


def test_each_slurm_query_contains_at_most_two_hundred_job_names(setup):
    spec, _ = setup
    spec["tasks"] = [dict(spec["tasks"][0], task_id=f"trial-{index}") for index in range(201)]
    campaign = campaigns.create(spec)
    names = [campaigns._intent(campaign, task)["job_name"] for task in campaign["tasks"]]
    queries = []
    adapter = FakeSlurm()

    def observe(since, tasks):
        queries.append([task["job_name"] for task in tasks])
        return {}

    adapter.observe = observe
    campaigns.tick(adapter=adapter)
    assert sorted(map(len, queries)) == [1, 200]
    assert sorted(name for query in queries for name in query) == sorted(names)


def test_scheduler_name_keeps_configuration_and_unique_attempt(setup):
    spec, _ = setup
    spec['campaign_id'] = 'sg-q9-l40s-bf16-c32k-p4-1g-' + 'x' * 65
    campaign = campaigns.create(spec)
    first = campaigns._intent(campaign, campaign['tasks'][0])
    second = campaigns._intent(campaign, first)
    assert first['job_name'].startswith('sg-q9-l40s-bf16-c32k-p4-1g-')
    assert len(first['job_name']) <= 97
    assert first['job_name'] != second['job_name']


def test_identical_retry_does_not_wait_for_worker_lock(setup, monkeypatch):
    spec, _ = setup
    campaigns.create(spec)
    def locked():
        raise AssertionError('retry must not acquire worker lock')
    monkeypatch.setattr(campaigns, 'lock', locked)
    assert campaigns.create(spec)['idempotent']
    changed = copy.deepcopy(spec)
    changed['tasks'][0]['argv'] = ['python3', 'different.py']
    with pytest.raises(Conflict): campaigns.create(changed)


@pytest.mark.parametrize("nodelist", ["gpu[5-1]", "gpu[1-a]"])
def test_unexpandable_nodelist_is_rejected_before_acceptance(setup, nodelist):
    spec, _ = setup
    spec["tasks"][0]["resources"]["nodelist"] = nodelist
    for route in ("/api/v1/campaigns/plan", "/api/v1/campaigns"):
        response = handle(Request("POST", route, body=json.dumps(spec).encode()))
        assert response.status == 400
        assert "nodelist" in str(response.body)
    with pytest.raises(FileNotFoundError):
        store.read("study")
    spec["tasks"][0]["resources"]["nodelist"] = "gpu[013-013]"
    assert handle(Request("POST", "/api/v1/campaigns/plan", body=json.dumps(spec).encode())).status == 200
    assert handle(Request("POST", "/api/v1/campaigns", body=json.dumps(spec).encode())).status == 202


def test_pass_judges_catalog_age_by_its_clock(setup):
    spec, _ = setup
    campaigns.create(spec)
    fake = FakeSlurm()
    worker_pass.tick("study", fake, clock=FakeClock(time.time() + 7200))
    assert fake.submissions == []
    assert "stale" in store.read("study")["tasks"][0]["error"]
    worker_pass.tick("study", fake, clock=FakeClock(time.time()))
    assert len(fake.submissions) == 1


def test_planner_failure_in_one_campaign_does_not_stop_the_pass(setup, monkeypatch):
    spec, _ = setup
    pinned = copy.deepcopy(spec)
    pinned["campaign_id"] = "pinned"
    pinned["tasks"][0]["model_class"] = "pinned-a10080-v1"
    pinned["tasks"][0]["resources"]["nodelist"] = "gpu013"
    campaigns.create(pinned)
    campaigns.create(spec)
    assert store.identities_excluding(lifecycle.CAMPAIGN_TERMINAL) == ["pinned", "study"]
    fake = FakeSlurm()

    def expand_nodes(expression):
        if expression:
            raise CampaignError("nodelist cannot be expanded: " + expression)
        return set()

    with monkeypatch.context() as patch:
        patch.setattr(campaigns.planner, "expand_nodes", expand_nodes)
        worker_pass.tick(adapter=fake)
        assert len(fake.submissions) == 1
        assert fake.submissions[0][0].startswith("study-")
        worker_pass.tick(adapter=fake)
        error = "placement: nodelist cannot be expanded: gpu013"
        campaign = store.read("pinned")
        assert campaign["error"] == error
        assert campaign["tasks"][0]["state"] == "waiting"
        assert json.loads(handle(Request("GET", "/api/v1/campaigns/pinned")).body)["campaign"]["error"] == error
        assert store.read("study")["error"] is None
        entries = [entry for entry in events.recent(50)
                   if entry["kind"] == "campaign-error" and entry.get("campaign_id") == "pinned"]
        assert len(entries) == 1
        assert entries[0]["message"] == "pinned: placement: nodelist cannot be expanded: gpu013"
    worker_pass.tick(adapter=fake)
    assert store.read("pinned")["error"] is None
    assert len(fake.submissions) == 2


def test_cancel_transport_failure_is_contained_to_its_campaign(setup, monkeypatch):
    spec, _ = setup

    class FlakyCancel(FakeSlurm):
        cancel_failure = False

        def cancel(self, job_ids):
            if self.cancel_failure:
                raise RuntimeError("scancel: Unable to contact slurm controller")
            super().cancel(job_ids)

    fake = FlakyCancel()
    campaigns.create(spec)
    worker_pass.tick("study", fake)
    fake.receipt = {"outcome": "accepted", "job_id": "124"}
    newer = copy.deepcopy(spec)
    newer["campaign_id"] = "newer"
    campaigns.create(newer)
    assert store.identities_excluding(lifecycle.CAMPAIGN_TERMINAL) == ["study", "newer"]
    worker_pass.tick("newer", fake)
    campaigns.cancel("newer", adapter=fake)
    fake.observations[fake.submissions[1][0]] = {"job_id": "124", "state": "RUNNING"}
    fake.observations[fake.submissions[0][0]] = {"job_id": "123", "state": "COMPLETED", "exit_code": "0:0"}
    fake.cancel_failure = True
    worker_pass.tick(adapter=fake)
    assert store.read("study")["state"] == "completed"
    campaign = store.read("newer")
    assert campaign["tasks"][0]["state"] == "accepted"
    assert campaign["state"] == "cancelling"
    assert campaign["error"] == "reconcile: scancel: Unable to contact slurm controller"
    fake.cancel_failure = False
    worker_pass.tick(adapter=fake)
    campaign = store.read("newer")
    assert campaign["tasks"][0]["state"] == "cancelling"
    assert campaign["error"] is None
    assert fake.cancelled == [["124"], ["124"]]


def test_failure_between_intent_and_outcome_stays_fenced_while_other_campaigns_advance(setup, monkeypatch):
    spec, _ = setup
    first = copy.deepcopy(spec)
    first["campaign_id"] = "first"
    campaigns.create(first)
    campaigns.create(spec)
    assert store.identities_excluding(lifecycle.CAMPAIGN_TERMINAL) == ["first", "study"]
    fake = FakeSlurm()
    original = store.record_submission

    def record_submission(identity, *args):
        if identity == "first":
            raise RuntimeError("journal unavailable")
        return original(identity, *args)

    with monkeypatch.context() as patch:
        patch.setattr(store, "record_submission", record_submission)
        worker_pass.tick(adapter=fake)
    assert len(fake.submissions) == 2
    campaign = store.read("first")
    assert campaign["tasks"][0]["state"] == "submitting"
    assert campaign["attempts"][0]["state"] == "submitting"
    assert campaign["error"] == "admission: journal unavailable"
    assert store.read("study")["tasks"][0]["state"] == "accepted"
    worker_pass.tick(adapter=fake)
    campaign = store.read("first")
    assert campaign["tasks"][0]["state"] == "uncertain"
    assert len(fake.submissions) == 2
    assert campaign["error"] is None
    fake.observations[fake.submissions[0][0]] = {"job_id": "123", "state": "RUNNING"}
    worker_pass.tick(adapter=fake)
    task = store.read("first")["tasks"][0]
    assert task["state"] == "running"
    assert task["job_id"] == "123"
    assert len(fake.submissions) == 2


def test_failed_admission_keeps_its_submitting_task_in_the_capacity_count(setup, monkeypatch):
    spec, _ = setup
    campaigns.configure({"max_active_tasks": 1})
    first = copy.deepcopy(spec)
    first["campaign_id"] = "first"
    campaigns.create(first)
    campaigns.create(spec)
    assert store.identities_excluding(lifecycle.CAMPAIGN_TERMINAL) == ["first", "study"]
    fake = FakeSlurm()
    original = store.record_submission

    def record_submission(identity, *args):
        if identity == "first":
            raise RuntimeError("journal unavailable")
        return original(identity, *args)

    with monkeypatch.context() as patch:
        patch.setattr(store, "record_submission", record_submission)
        worker_pass.tick(adapter=fake)
    assert len(fake.submissions) == 1
    assert fake.submissions[0][0].startswith("first-")
    assert store.read("study")["tasks"][0]["state"] == "waiting"
    assert [task["campaign_id"] for task in store.tasks_in_states(lifecycle.ACTIVE)] == ["first"]


@pytest.mark.parametrize("ceiling", ["qos_cpu", "account_gpu", "controller_gpu"])
def test_failed_outcome_write_keeps_its_intent_in_every_capacity_total(setup, tmp_data_dir, monkeypatch, ceiling):
    spec, catalog = setup
    if ceiling == "qos_cpu":
        catalog["qos"]["normal"]["max_tres_per_user"] = "cpu=4"
    elif ceiling == "account_gpu":
        catalog["account"]["grp_tres"] = "gres/gpu=1"
    else:
        campaigns.configure({"max_active_gpus": 1})
    campaigns.paths.write_json(tmp_data_dir / "controller/backend-catalog.json", catalog)
    first = copy.deepcopy(spec)
    first["campaign_id"] = "first"
    campaigns.create(first)
    campaigns.create(spec)
    fake = FakeSlurm()
    original = store.record_submission

    def record_submission(identity, *args):
        if identity == "first":
            raise RuntimeError("journal unavailable")
        return original(identity, *args)

    with monkeypatch.context() as patch:
        patch.setattr(store, "record_submission", record_submission)
        report = worker_pass.tick(adapter=fake)
    assert [name.split("-")[0] for name, _ in fake.submissions] == ["first"]
    assert report["admission_attempts"] == 1 and report["admission_progress"] == 0
    assert store.read("first")["tasks"][0]["state"] == "submitting"
    assert store.read("study")["tasks"][0]["state"] == "waiting"


@pytest.mark.parametrize("outcome,admitted", [("accepted", ["first"]), ("uncertain", ["first"]), ("rejected", ["first", "study"])])
def test_an_active_submit_outcome_occupies_capacity_in_the_same_pass(setup, outcome, admitted):
    spec, _ = setup
    campaigns.configure({"max_active_gpus": 1})
    first = copy.deepcopy(spec)
    first["campaign_id"] = "first"
    campaigns.create(first)
    campaigns.create(spec)
    fake = FakeSlurm()
    fake.receipt = {"outcome": outcome, "job_id": "123"} if outcome == "accepted" else {"outcome": outcome, "error": "sbatch"}
    worker_pass.tick(adapter=fake)
    assert [name.split("-")[0] for name, _ in fake.submissions] == admitted


@pytest.mark.parametrize("limit", ["max_concurrent", "max_active_tasks", "max_active_gpus", "qos"])
def test_a_job_that_ended_frees_its_slot_before_its_results_arrive(setup, tmp_data_dir, limit):
    spec, catalog = setup
    spec["tasks"].append(dict(copy.deepcopy(spec["tasks"][0]), task_id="model-b"))
    if limit == "max_concurrent":
        spec["max_concurrent"] = 1
    elif limit == "qos":
        catalog["qos"]["normal"] = {"max_submit_jobs": 1}
        campaigns.paths.write_json(tmp_data_dir / "controller/backend-catalog.json", catalog)
    else:
        campaigns.configure({limit: 1})
    campaigns.create(spec)
    fake = FakeSlurm()
    worker_pass.tick(adapter=fake)
    fake.observations[fake.submissions[0][0]] = {"job_id": "123", "state": "COMPLETING"}
    worker_pass.tick(adapter=fake)
    assert len(fake.submissions) == 1, "the job still runs"
    fake.terminal()
    fake.fetch_failure = True
    worker_pass.tick(adapter=fake)
    assert [t["state"] for t in store.read("study")["tasks"]] == ["fetching", "accepted"]


@pytest.mark.parametrize("undeclared", [{}, {"qos": ""}])
def test_active_task_counts_under_the_qos_it_runs_under(setup, tmp_data_dir, undeclared):
    """A task without resources.qos runs under its own campaign's frozen default QOS, and counts there."""
    spec, catalog = setup
    catalog["account"]["qos"] = ["normal", "long"]
    catalog["qos"]["long"] = {"max_submit_jobs": 1}
    campaigns.paths.write_json(tmp_data_dir / "controller/backend-catalog.json", catalog)
    spec["tasks"][0]["resources"].update(undeclared)
    campaigns.create(spec)
    fake = FakeSlurm()
    worker_pass.tick("study", fake)
    assert len(fake.submissions) == 1 and fake.submissions[0][1]["qos"] == "normal"

    campaigns.configure({"qos": "long"})
    long_default = copy.deepcopy(spec)
    long_default["campaign_id"] = "long-default"
    campaigns.create(long_default)
    campaigns.configure({"qos": "normal"})
    long_explicit = copy.deepcopy(spec)
    long_explicit["campaign_id"] = "long-explicit"
    long_explicit["tasks"][0]["resources"]["qos"] = "long"
    campaigns.create(long_explicit)

    worker_pass.tick("long-default", fake)
    assert len(fake.submissions) == 2 and fake.submissions[1][1]["qos"] == "long"
    worker_pass.tick("long-explicit", fake)
    assert len(fake.submissions) == 2
    assert store.read("long-explicit")["tasks"][0]["state"] == "waiting"


def test_account_job_limit_counts_active_tasks_of_every_qos(setup, tmp_data_dir):
    spec, catalog = setup
    catalog["account"].update(qos=["normal", "long"], max_submit_jobs=1)
    catalog["qos"]["long"] = {"max_submit_jobs": 5}
    campaigns.paths.write_json(tmp_data_dir / "controller/backend-catalog.json", catalog)
    campaigns.create(spec)
    fake = FakeSlurm()
    worker_pass.tick("study", fake)
    assert len(fake.submissions) == 1 and fake.submissions[0][1]["qos"] == "normal"
    other = copy.deepcopy(spec)
    other["campaign_id"] = "other-qos"
    other["tasks"][0]["resources"]["qos"] = "long"
    campaigns.create(other)
    worker_pass.tick("other-qos", fake)
    assert len(fake.submissions) == 1
    assert store.read("other-qos")["tasks"][0]["state"] == "waiting"


def test_observe_failure_is_shown_until_the_next_completed_reconcile(setup):
    spec, _ = setup

    class FlakyObserve(FakeSlurm):
        observe_failure = False

        def observe(self, campaign, tasks):
            if self.observe_failure:
                raise RuntimeError("scheduler observation failed: ssh timeout")
            return super().observe(campaign, tasks)

    campaigns.create(spec)
    fake = FlakyObserve()
    worker_pass.tick("study", fake)
    fake.observe_failure = True
    worker_pass.tick("study", fake)
    assert store.read("study")["error"] == "reconcile: scheduler observation failed: ssh timeout"
    fake.observe_failure = False
    worker_pass.tick("study", fake)
    assert store.read("study")["error"] is None


def test_staging_error_stays_until_staging_succeeds(setup):
    spec, _ = setup

    class FlakyStage(FakeSlurm):
        stage_failure = False

        def stage(self, campaign):
            if self.stage_failure:
                raise RuntimeError("shared storage unavailable")
            return super().stage(campaign)

    other = copy.deepcopy(spec)
    other["campaign_id"] = "other"
    campaigns.create(other)
    fake = FlakyStage()
    worker_pass.tick("other", fake)
    campaigns.create(spec)
    fake.stage_failure = True
    clock = FakeClock(wall=time.time())
    worker_pass.tick("study", fake, clock)
    assert store.read("study")["error"] == "stage: shared storage unavailable"
    fake.stage_failure = False
    worker_pass.tick("study", fake, clock)
    assert store.read("study")["error"] == "stage: shared storage unavailable"
    assert fake.staged == 1
    clock.now += 2
    worker_pass.tick("study", fake, clock)
    campaign = store.read("study")
    assert campaign["error"] is None
    assert campaign["tasks"][0]["state"] == "accepted"


def test_failure_that_the_journal_cannot_record_ends_the_pass(setup, monkeypatch):
    spec, _ = setup
    campaigns.create(spec)
    staging.stage_next(adapter=FakeSlurm())
    monkeypatch.setattr(store, "record_campaign_error", unwritable := lambda *args: (_ for _ in ()).throw(RuntimeError("journal is read-only")))
    monkeypatch.setattr(store, "record_intent", unwritable)
    fake = FakeSlurm()
    with pytest.raises(RuntimeError, match="journal is read-only"):
        campaigns.tick(adapter=fake)
    assert fake.submissions == []
    assert "study: admission: journal is read-only" in [entry["message"] for entry in events.recent(50) if entry["kind"] == "campaign-error"]


def test_slurm_cancel_runs_scancel_through_the_local_shell(tmp_path):
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    log = tmp_path / "cancelled"
    scancel = bin_dir / "scancel"
    scancel.write_text('#!/bin/sh\nprintf "%s\\n" "$*" >>"' + str(log) + '"\n')
    scancel.chmod(0o755)
    adapter = SlurmAdapter({}, transport=cluster_access.LocalShell(path=[bin_dir]))
    adapter.cancel(["123", "456"])
    adapter.cancel([])
    assert log.read_text().splitlines() == ["123 456"]
    with pytest.raises(CampaignError, match="invalid scheduler identity"):
        adapter.cancel(["12a"])
    assert log.read_text().splitlines() == ["123 456"]
    scancel.write_text('#!/bin/sh\necho "scancel: Unable to contact slurm controller" >&2\nexit 1\n')
    with pytest.raises(RuntimeError, match="scancel: Unable to contact slurm controller"):
        adapter.cancel(["123"])


@pytest.mark.skipif(shutil.which("rsync") is None, reason="rsync is not installed")
def test_slurm_collect_retrieves_declared_outputs_and_evidence_through_the_local_shell(tmp_data_dir, tmp_path):
    remote = tmp_path / "remote"
    base = remote / "campaigns/study"
    output = base / "outputs/model-a"
    (output / "sub").mkdir(parents=True)
    (output / ".controller").mkdir()
    files = ["results.jsonl", "sub/summary.json", "a[1].txt", "a1.txt", "secret.txt", ".controller/hardware-1.json", gpu_idle.evidence(1)]
    for name in files:
        (output / name).write_text(name + "\n")
    (base / "logs").mkdir()
    (base / "logs/job-a.out").write_text("job log\n")
    task = {"task_id": "model-a", "job_name": "job-a", "attempt": 1,
            "spec": {"outputs": ["results.jsonl", "sub/summary.json", "a[1].txt"]}}
    adapter = SlurmAdapter({"remote_root": str(remote)}, transport=cluster_access.LocalShell())
    local = adapter.collect({"id": "study"}, task)
    assert sorted(str(p.relative_to(local)) for p in local.rglob("*") if p.is_file()) == [
        gpu_idle.evidence(1), ".controller/hardware-1.json", "a[1].txt", "job-a.out", "results.jsonl", "sub/summary.json",
    ]
    for name in ["results.jsonl", "sub/summary.json", "a[1].txt", ".controller/hardware-1.json"]:
        assert (local / name).read_bytes() == (output / name).read_bytes()
    assert (local / "job-a.out").read_text() == "job log\n"


def test_slurm_adapter_provider_freezes_backend_and_takes_current_mail(setup, ssh_tools):
    spec, _ = setup
    campaigns.create(spec)
    campaigns.configure({"mail_user": "operator@example.edu", "remote_root": "/work/elsewhere", "gpu_idle_limit_seconds": 0})
    adapter = campaigns.slurm_adapter(store.read("study"))
    assert adapter.settings["remote_root"] == "/work/pi_test/controller"
    assert adapter.settings["mail_user"] == "operator@example.edu"
    assert adapter.settings["gpu_idle_limit_seconds"] == 0
    assert campaigns.slurm_adapter().settings["remote_root"] == "/work/elsewhere"
    assert isinstance(adapter.transport, cluster_access.Ssh)
    assert adapter.transport.host == "unity"
    assert ssh_tools.calls() == []


def test_planner_history_reads_the_canonical_gpu_name(tmp_data_dir):
    import sqlite3
    from datetime import datetime, timezone

    from controller import campaign_planner
    from lib import paths, telemetry_archive

    today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    con = sqlite3.connect(paths.summaries_db())
    telemetry_archive.ensure(con)
    con.executemany(
        "INSERT INTO task_run(job_id, hardware, partition, state, wait_s, elapsed_s, max_rss_mb, day_utc) VALUES(?,?,?,?,?,?,?,?)",
        [(str(i), "rtx8000", "gpu", "COMPLETED", 10.0 * i, 100.0, 512.0, today) for i in range(1, 5)])
    con.commit()
    con.close()
    history = campaign_planner.historical_profile("gpu", "RTX_8000")
    assert history["hardware"] == "rtx8000"
    assert history["sample_count"] == 4
    assert history["wait_p50_seconds"] == 20.0
    cpu = campaign_planner.historical_profile("gpu", None)
    assert (cpu["hardware"], cpu["sample_count"]) == ("cpu", 0)


def test_plan_reads_history_once_per_partition_and_hardware(setup, tmp_data_dir, monkeypatch):
    import sqlite3
    from datetime import datetime, timezone

    from lib import paths, telemetry_archive

    spec, _ = setup
    today = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    con = sqlite3.connect(paths.summaries_db())
    telemetry_archive.ensure(con)
    con.executemany("INSERT INTO task_run(job_id, hardware, partition, state, wait_s, elapsed_s, max_rss_mb, day_utc) VALUES(?,?,?,?,?,?,?,?)",
                    [(str(i), "a100", "gpu-preempt", "COMPLETED", 5.0 * i, 100.0, 512.0, today) for i in range(1, 5)])
    con.commit()
    con.close()
    base, spec["tasks"] = spec["tasks"][0], []
    for task_id, gpu_type in (("a", "a100"), ("b", "A100"), ("c", "a100")):
        task = copy.deepcopy(base)
        task.update(task_id=task_id, model_class=f"class-{task_id}")
        task["resources"]["gpu_type"] = gpu_type
        spec["tasks"].append(task)
    for task_id in ("cpu-a", "cpu-b"):
        spec["tasks"].append({**copy.deepcopy(base), "task_id": task_id, "resources": {"gpu_type": ["odd"], "partitions": ["cpu"]}})
    reads = []
    original = telemetry_archive.completed_runs
    monkeypatch.setattr(telemetry_archive, "completed_runs", lambda *key: reads.append(key) or original(*key))
    value = campaigns.plan(spec)
    assert reads == [("gpu", "a100"), ("gpu-preempt", "a100"), ("cpu", ["odd"]), ("cpu", ["odd"])]
    for task in value["tasks"]:
        for row in task["placement"]["partitions"]:
            assert row["history"] == campaigns.planner.historical_profile(row["partition"], task["resources"].get("gpu_type"))
    assert value["tasks"][1]["placement"]["partitions"][0]["history"]["wait_p50_seconds"] == 10.0


def test_pass_reads_the_catalog_once_and_keeps_it(setup, tmp_data_dir, monkeypatch):
    spec, catalog = setup
    for task_id in ("model-b", "model-c"):
        task = copy.deepcopy(spec["tasks"][0])
        task["task_id"] = task_id
        spec["tasks"].append(task)
    spec["max_concurrent"] = 3
    campaigns.configure({"max_new_tasks_per_pass": 2})
    campaigns.create(spec)
    loads = []
    original = catalog_module.load

    def counting():
        loads.append(True)
        return original()

    monkeypatch.setattr(catalog_module, "load", counting)

    class ReplacingSlurm(FakeSlurm):
        def submit(self, campaign, task, placement):
            receipt = super().submit(campaign, task, placement)
            if len(self.submissions) == 1:
                campaigns.paths.write_json(tmp_data_dir / "controller/backend-catalog.json",
                                      {**catalog, "observed_at": "2000-01-01T00:00:00+00:00"})
            return receipt

    fake = ReplacingSlurm()
    worker_pass.tick("study", fake)
    assert len(fake.submissions) == 2
    assert len(loads) == 1
    worker_pass.tick("study", fake)
    assert len(fake.submissions) == 2
    task = next(task for task in store.read("study")["tasks"] if task["task_id"] == "model-c")
    assert task["state"] == "waiting"
    assert "stale" in task["error"]
    assert len(loads) == 2


def test_plan_reads_the_catalog_once(setup, monkeypatch):
    spec, _ = setup
    for task_id in ("model-b", "model-c"):
        task = copy.deepcopy(spec["tasks"][0])
        task["task_id"] = task_id
        spec["tasks"].append(task)
    loads = []
    original = catalog_module.load

    def counting():
        loads.append(True)
        return original()

    monkeypatch.setattr(catalog_module, "load", counting)
    value = campaigns.plan(spec)
    assert len(loads) == 1
    assert len(value["tasks"]) == 3
    assert len({task["placement"]["observed_at"] for task in value["tasks"]}) == 1


NO_FIT = "no verified node fits the exact features, GPU type/count, CPU, and memory request"


def ranked(placement):
    return [(p["partition"], p["eligible"], p["reasons"], p["matching_nodes"]) for p in placement["partitions"]]


def test_plan_lists_a_node_under_each_of_its_partitions(setup, tmp_data_dir, monkeypatch):
    spec, catalog = setup
    fit = {"cpus": 112, "memory_mb": 2000000, "features": ["a100-80g", "sapphirerapids"], "gpus": {"a100": 8}}
    catalog["nodes"] = [{**fit, "name": "gpu001", "partitions": ["gpu", "gpu-preempt"]},
                        {**fit, "name": "gpu002", "partitions": ["gpu-preempt"]},
                        {**fit, "name": "gpu003", "partitions": ["gpu"], "features": ["a100-40g"]},
                        {**fit, "name": "gpu004", "partitions": ["gpu-preempt", "gpu", "gpu-preempt"]},
                        {**fit, "name": "gpu005", "partitions": ["gpu-other"]}]
    catalog["partitions"]["gpu"]["priority_tier"] = 1
    catalog["partitions"]["gpu-preempt"]["priority_tier"] = 2
    catalog["partitions"]["gpu-empty"] = {"state": "UP", "allow_accounts": ["ALL"], "max_walltime_seconds": 86400, "preempt_mode": "OFF"}
    campaigns.paths.write_json(tmp_data_dir / "controller/backend-catalog.json", catalog)
    campaigns.configure({"allowed_partitions": ["gpu", "gpu-preempt", "gpu-empty"]})
    fixed = time.time()
    monkeypatch.setattr(campaigns.planner, "time", SimpleNamespace(time=lambda: fixed))
    base, spec["tasks"] = spec["tasks"][0], []
    for task_id, nodelist in (("absent", None), ("null", None), ("empty", ""), ("listed", "gpu[002-004]")):
        task = copy.deepcopy(base)
        task.update(task_id=task_id, model_class=f"class-{task_id}")
        task["resources"]["partitions"] = ["gpu", "gpu-preempt", "gpu-empty"]
        if task_id != "absent":
            task["resources"]["nodelist"] = nodelist
        spec["tasks"].append(task)
    value = campaigns.plan(spec)
    every = [("gpu-preempt", True, [], ["gpu001", "gpu002", "gpu004"]), ("gpu", True, [], ["gpu001", "gpu004"]), ("gpu-empty", False, [NO_FIT], [])]
    listed = [("gpu-preempt", True, [], ["gpu002", "gpu004"]), ("gpu", True, [], ["gpu004"]), ("gpu-empty", False, [NO_FIT], [])]
    assert {task["task_id"]: ranked(task["placement"]) for task in value["tasks"]} == {"absent": every, "null": every, "empty": every, "listed": listed}
    assert {tuple(task["placement"]["selected_partitions"]) for task in value["tasks"]} == {("gpu-preempt", "gpu")}
    assert value["ready"]
    for task in value["tasks"]:
        assert campaigns.planner.select(task["resources"], campaigns.settings(), catalog) == task["placement"]


def test_plan_keeps_candidate_partitions_when_the_catalog_lists_no_nodes(setup, tmp_data_dir):
    spec, catalog = setup
    del catalog["nodes"]
    campaigns.paths.write_json(tmp_data_dir / "controller/backend-catalog.json", catalog)
    value = campaigns.plan(spec)
    assert ranked(value["tasks"][0]["placement"]) == [("gpu", False, [NO_FIT], []), ("gpu-preempt", False, [NO_FIT], [])]
    assert not value["ready"]


def test_plan_groups_catalog_nodes_once_and_visits_only_candidate_partitions(setup, monkeypatch):
    spec, catalog = setup
    reads, expansions = {}, []

    class Node(dict):
        def get(self, key, default=None):
            reads[key] = reads.get(key, 0) + 1
            return super().get(key, default)

    node = catalog["nodes"][0]
    catalog["nodes"] = [Node(node, name=f"gpu{i:03d}", partitions=[partition])
                        for i, partition in enumerate(["gpu", "gpu-preempt", "gpu-long", "gpu-other"] * 3)]
    catalog["partitions"]["gpu-long"] = dict(catalog["partitions"]["gpu"])
    campaigns.configure({"allowed_partitions": ["gpu", "gpu-preempt", "gpu-long"]})
    monkeypatch.setattr(catalog_module, "load", lambda: catalog)
    original = campaigns.planner.expand_nodes
    monkeypatch.setattr(campaigns.planner, "expand_nodes", lambda value: expansions.append(value) or original(value))
    base, spec["tasks"] = spec["tasks"][0], []
    for index in range(4):
        task = copy.deepcopy(base)
        task.update(task_id=f"task-{index}", model_class=f"class-{index}")
        task["resources"].update(partitions=["gpu", "gpu-preempt", "gpu-long"], nodelist="gpu[000-011]")
        spec["tasks"].append(task)
    value = campaigns.plan(spec)
    assert [task["placement"]["selected_partitions"] for task in value["tasks"]] == [["gpu", "gpu-preempt", "gpu-long"]] * 4
    assert reads["partitions"] == 12
    assert reads["features"] == 4 * 9
    assert len(expansions) == 4


def test_stale_catalog_blocks_submission_not_retrieval(setup, tmp_data_dir):
    spec, catalog = setup
    task = copy.deepcopy(spec["tasks"][0])
    task["task_id"] = "model-b"
    spec["tasks"].append(task)
    spec["max_concurrent"] = 1
    campaigns.create(spec)
    fake = FakeSlurm()
    worker_pass.tick("study", fake)
    assert len(fake.submissions) == 1
    catalog["observed_at"] = "2000-01-01T00:00:00+00:00"
    campaigns.paths.write_json(tmp_data_dir / "controller/backend-catalog.json", catalog)
    fake.terminal()
    worker_pass.tick("study", fake)
    tasks = store.read("study")["tasks"]
    assert tasks[0]["state"] == "completed"
    assert {row["path"] for row in tasks[0]["artifacts"]["files"]} == {"results.jsonl", "summary.json"}
    assert tasks[1]["state"] == "waiting"
    assert "stale" in tasks[1]["error"]
    assert len(fake.submissions) == 1


def test_null_catalog_document_is_read_once_and_blocks_the_pass(setup, tmp_data_dir, monkeypatch):
    spec, catalog = setup
    for task_id in ("model-b", "model-c"):
        task = copy.deepcopy(spec["tasks"][0])
        task["task_id"] = task_id
        spec["tasks"].append(task)
    spec["max_concurrent"] = 3
    campaigns.create(spec)
    stored = tmp_data_dir / "controller/backend-catalog.json"
    stored.write_text("null\n")
    loads = []
    original = catalog_module.load

    def replacing_after_the_read():
        value = original()
        loads.append(value)
        campaigns.paths.write_json(stored, catalog)
        return value

    monkeypatch.setattr(catalog_module, "load", replacing_after_the_read)
    fake = FakeSlurm()
    worker_pass.tick("study", fake)
    assert loads == [None]
    assert fake.submissions == []
    campaign = store.read("study")
    assert [task["state"] for task in campaign["tasks"]] == ["waiting"] * 3
    assert campaign["attempts"] == []
    assert campaign["error"].startswith("placement: ")


def test_null_catalog_document_fails_a_plan_after_one_read(setup, tmp_data_dir, monkeypatch):
    spec, catalog = setup
    stored = tmp_data_dir / "controller/backend-catalog.json"
    stored.write_text("null\n")
    loads = []
    original = catalog_module.load

    def replacing_after_the_read():
        value = original()
        loads.append(value)
        campaigns.paths.write_json(stored, catalog)
        return value

    monkeypatch.setattr(catalog_module, "load", replacing_after_the_read)
    response = handle(Request("POST", "/api/v1/campaigns/plan", body=json.dumps(spec).encode()))
    assert response.status == 500
    assert loads == [None]


def test_watch_prints_the_event_that_ended_the_campaign(monkeypatch, capsys):
    """The campaign ends between two requests of the watch loop."""
    from controller import campaign_cli
    log, state = [{"cursor": 1, "kind": "running"}], ["running"]

    def request(url, route, method="GET", payload=None):
        if "/results" in route:
            after = int(route.rpartition("=")[2])
            page = [event for event in log if event["cursor"] > after]
            if state == ["running"]:
                log.append({"cursor": 2, "kind": "completed"})
                state[0] = "completed"
            return {"events": page, "next_cursor": page[-1]["cursor"] if page else after}
        return {"campaign": {"state": state[0]}}

    monkeypatch.setattr(campaign_cli, "request", request)
    monkeypatch.setattr("sys.argv", ["hpc-campaign", "watch", "study"])
    assert campaign_cli.main() == 0
    assert [json.loads(line)["kind"] for line in capsys.readouterr().out.splitlines()] == ["running", "completed"]
