"""The results of a cluster without managed storage go from the controller to the same Drive as all other results."""
import json
import threading

import pytest

import worker_pass
from controller import campaign_store as store, campaigns, cluster_access, clusters, drive_layout, events, project_results, result_archive
from controller.campaign_contract import CampaignError
from test_campaigns import FakeSlurm, setup  # noqa: F401
from test_clusters import delta, http, on  # noqa: F401
from test_drive_layout import ROOT, FakeDrive
from test_managed_storage import config  # noqa: F401

NO_ADAPTER = lambda campaign: None  # noqa: E731


class DeltaSlurm(FakeSlurm):
    def collect(self, campaign, task):
        self.gpu_name = "NVIDIA A100-SXM4-40GB"
        local = super().collect(campaign, task)
        evidence = local / ".controller" / f"hardware-{task['attempt']}.json"
        evidence.write_text(evidence.read_text().replace("81151", "40960"))
        return local


@pytest.fixture
def drive(delta, config, monkeypatch):  # noqa: F811
    """The default cluster sends its results to Drive through the controller. Returns the fake Drive."""
    remote = FakeDrive()
    monkeypatch.setattr(drive_layout, "_run", remote.run)
    monkeypatch.setattr(drive_layout._Drive, "sha256", lambda drive, *args: remote.sha256(drive, *args))
    share(config, folder_id=ROOT, direct=False, rclone_remote="fixture")
    remote.migrate()
    return remote


def share(config, **drive):  # noqa: F811
    campaigns.configure({"managed_storage": {**config, "drive": drive}})


def finish(declaration, slurm=None):
    """Run the campaign on delta until its job ended."""
    slurm = slurm or DeltaSlurm()
    campaigns.create(declaration)
    on("delta", worker_pass.tick, adapter=slurm)
    slurm.terminal()
    on("delta", worker_pass.tick, adapter=slurm)
    return slurm


def archives(identity="on-delta"):
    return store.read(identity)["result_archives"]


def test_results_of_another_cluster_go_to_the_shared_drive(delta, drive):  # noqa: F811
    declaration = {**delta, "project_id": "thesis"}
    assert campaigns.plan(declaration)["result_storage"] == "gdrive"
    finish(declaration)
    assert store.read("on-delta")["state"] == "completed"
    assert [record["state"] for record in archives()] == ["local"] and not drive.writes

    result_archive.process(NO_ADAPTER, upload=True)
    assert archives()[0]["state"] == "local", "the default cluster must not take the work of another lane"
    on("delta", result_archive.process, NO_ADAPTER, upload=True)

    record, = archives()
    assert record["state"] == "verified" and record["error"] is None
    prefix = "unity_experiments/results/on-delta/" + record["task_id"] + "/a1"
    outputs = delta["tasks"][0]["outputs"]
    assert sorted(item["drive_path"] for item in record["manifest"]) == sorted(f"{prefix}/files/{name}" for name in outputs)
    manifest = json.loads(drive.content[record["manifest"][0]["drive_manifest_id"]])
    assert manifest["cluster"] == "delta" and manifest["project_id"] == "thesis"
    assert "result-archive-error" not in {event["kind"] for event in events.recent(50)}
    listed, = project_results.listing("thesis", 0, 10)["results"]
    assert listed["destination"] == "gdrive" and len(listed["files"]) == len(outputs)


def test_the_controller_keeps_its_copy_for_reads(delta, drive):  # noqa: F811
    finish({**delta, "project_id": "thesis"})
    on("delta", result_archive.process, NO_ADAPTER, upload=True)
    task, output = archives()[0]["task_id"], delta["tasks"][0]["outputs"][0]
    for scope in ({}, {"project": "thesis", "attempt": 1}):
        path = project_results.artifact("on-delta", task, output, **scope)
        assert path == store.root("on-delta") / "results" / task / output and path.stat().st_size
    assert not drive.downloads


def test_a_closed_login_does_not_stop_the_upload(delta, drive, ssh_tools, monkeypatch):  # noqa: F811
    finish({**delta, "project_id": "thesis"})
    ssh_tools.respond("ssh -O", {"rc": 255})
    assert on("delta", cluster_access.login_closed)
    stop = threading.Event()
    monkeypatch.setattr(stop, "wait", lambda seconds: stop.set())
    on("delta", result_archive.run, stop, NO_ADAPTER, "drive")
    assert archives()[0]["state"] == "verified"


def test_a_drive_failure_changes_no_result_and_is_tried_again(delta, drive, monkeypatch):  # noqa: F811
    finish({**delta, "project_id": "thesis"})

    def refused(*args, **kwargs):
        raise drive_layout.DriveTransferError("transient", "the rclone operation failed", True)
    with monkeypatch.context() as patch:
        patch.setattr(drive_layout, "_run", refused)
        on("delta", result_archive.process, NO_ADAPTER, upload=True)
    record, = archives()
    assert record["state"] == "local" and "Drive unverified, retaining all copies (transient)" in record["error"]
    assert store.read("on-delta")["state"] == "completed"
    on("delta", result_archive.process, NO_ADAPTER, upload=True)
    assert archives()[0]["state"] == "verified"


def test_a_stop_before_the_task_completes_does_not_lose_the_upload(delta, drive, monkeypatch):  # noqa: F811
    slurm = DeltaSlurm()
    record = store.record_transition

    def stopped(identity, task_id, state, **fields):
        if state == "completed":
            raise RuntimeError("the controller stopped")
        return record(identity, task_id, state, **fields)
    with monkeypatch.context() as patch:
        patch.setattr(store, "record_transition", stopped)
        finish({**delta, "project_id": "thesis"}, slurm)
    assert store.read("on-delta")["tasks"][0]["state"] == "fetching" and len(archives()) == 1
    monkeypatch.setattr(campaigns.time, "time", lambda now=campaigns.time.time: now() + 7200)
    on("delta", worker_pass.tick, adapter=slurm)
    assert store.read("on-delta")["state"] == "completed" and len(archives()) == 1


def test_local_results_stay_on_the_controller(delta, drive):  # noqa: F811
    finish({**delta, "result_storage": "local"})
    assert store.read("on-delta")["state"] == "completed" and "result_archives" not in store.read("on-delta")
    on("delta", result_archive.process, NO_ADAPTER, upload=True)
    assert not drive.writes


def test_drive_needs_a_project(delta, drive):  # noqa: F811
    for step in (campaigns.plan, campaigns.create):
        with pytest.raises(CampaignError, match="project_id"):
            step(delta)
    assert http("GET", "/api/v1/campaigns")[1]["campaigns"] == []


@pytest.mark.parametrize("settings", [{}, {"folder_id": ROOT}, {"folder_id": ROOT, "direct": True}])
def test_a_drive_that_the_controller_cannot_send_to_is_not_shared(delta, config, settings):  # noqa: F811
    share(config, **settings)
    assert campaigns.plan(delta)["result_storage"] == "local"
    assert "drive" not in campaigns.create(delta)["spec"]["backend"]
    with pytest.raises(CampaignError, match="Google Drive is not configured"):
        campaigns.plan({**delta, "result_storage": "gdrive"})


def test_the_default_cluster_without_managed_storage_is_unchanged(setup):  # noqa: F811
    spec, _ = setup
    assert clusters.current() is None and campaigns.plan(spec)["result_storage"] == "local"
    assert "drive" not in campaigns.create(spec)["spec"]["backend"]
