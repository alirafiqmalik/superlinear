"""Managed storage on other clusters: no scratch lease, one quota, and assets that clusters with one file system share.

The clusters are temporary directories (see test_runner_contract). delta and deltaai see the same files.
"""
import hashlib
import json
import sys

import pytest

import worker_pass
from controller import asset_store, campaign_store as store, campaigns, clusters, managed_storage, result_archive
from controller.campaign_contract import CampaignError, Conflict
from test_clusters import DELTA, on
from test_runner_contract import IMAGE, cluster, pin, plan, submit  # noqa: F401

LOCATE = managed_storage._location
ANCHOR = "/work/hdd/example/operator"


def storage(name, **changes):
    place = {"quota_anchor": ANCHOR, "quota_pool": "ncsa-work", "headroom_bytes": 0, "eligible": True}
    return {"scratch": {**place, "path": f"{ANCHOR}/{name}-controller-workspace"},
            "pi": {**place, "path": ANCHOR + "/shared-assets"}, **changes}


@pytest.fixture
def ncsa(cluster, monkeypatch):  # noqa: F811
    """delta (x86_64) and deltaai (aarch64), next to the default cluster, with one shared file system."""
    default = managed_storage._location

    def locate(value, role):
        if not clusters.current():
            return default(value, role)
        location = LOCATE(value, role)
        found = {**location, **{key: str(cluster.root) + location[key] for key in ("path", "quota_anchor")}}
        (cluster.root / location["path"][1:]).mkdir(parents=True, exist_ok=True)
        return found
    monkeypatch.setattr(managed_storage, "_location", locate)
    cluster.configure()
    for name, cpu_type in (("delta", "x86_64"), ("deltaai", "aarch64")):
        campaigns.configure({**DELTA, "remote_root": f"{ANCHOR}/{name}-controller-workspace", "manual_login": False,
                             "cpu_partitions": ["cpu"], "retry_backoff_seconds": 1, "managed_storage": storage(name)}, name)
        campaigns.paths.write_json(campaigns.paths.controller_dir() / "clusters" / name / "backend-catalog.json",
                                   {"nodes": [
                                       {"name": "n1", "cpu_type": cpu_type, "partitions": ["cpu"]},
                                       {"name": "service", "cpu_type": "x86_64", "partitions": [""]}]})
    cluster.source = cluster.root / "data.sqsh"
    cluster.source.write_bytes(b"shared weights")
    cluster.shared = cluster.root / ANCHOR[1:] / "shared-assets/asset-cache"
    return cluster


def register_image(ncsa, name):
    file = ncsa.catalog[IMAGE]["path"]
    return on(name, asset_store.register, IMAGE, "image", file)


def run(name, identity):
    for _ in range(6):
        on(name, worker_pass.tick, identity)
        on(name, result_archive.process, campaigns.slurm_adapter)
        if store.read(identity)["state"] in ("completed", "failed"):
            break
    return store.read(identity)


@pytest.mark.parametrize("changes, message", [
    ({"home": storage("delta")["pi"]}, "takes scratch, pi, and optional assets"),
    ({"drive": {"retention_seconds": 0}}, "takes scratch, pi, and optional assets"),
    ({"scratch": {**storage("delta")["scratch"], "expires_at": 9, "margin_seconds": 1}}, "invalid managed_storage.scratch fields"),
    ({"scratch": storage("deltaai")["scratch"]}, "must be in a directory with the name delta-controller-workspace"),
    ({"pi": {**storage("delta")["pi"], "quota_pool": "other"}}, "independent quota pools"),
    ({"pi": {**storage("delta")["pi"], "headroom_bytes": 5}}, "same quota_anchor and headroom_bytes, and separate paths"),
    ({"pi": storage("delta")["scratch"]}, "separate paths"),
    ({"pi": {**storage("delta")["pi"], "path": storage("delta")["scratch"]["path"] + "/assets"}}, "separate paths"),
])
def test_wrong_storage_settings_change_nothing(ncsa, changes, message):
    before = on("delta", campaigns.settings)
    with pytest.raises(CampaignError, match=message):
        campaigns.configure({"managed_storage": storage("delta", **changes)}, "delta")
    assert on("delta", campaigns.settings) == before


def test_a_container_campaign_runs_with_shared_assets_and_without_a_lease(ncsa):
    register_image(ncsa, "delta")
    data, = on("delta", asset_store.register, "DATA", "dataset", str(ncsa.source), format="squashfs")
    assert data["location"] == "pi"
    request = ncsa.declaration("prepare", cluster="delta")
    request["assets"].append("DATA")
    request["asset_sha256"]["DATA"] = data["sha256"]
    status, planned = plan(request)
    assert status == 200 and planned["result_storage"] == "local" and len(planned["assets"]) == 2, planned
    status, body = submit(request)
    assert status == 202, body
    policy = body["campaign"]["spec"]["backend"]["managed_storage"]
    assert "expires_at" not in policy["scratch"] and policy["results"]["path"].endswith("/shared-assets")
    done = run("delta", request["campaign_id"])
    assert done["state"] == "completed", done
    call, = ncsa.apptainer()
    assert f"{ncsa.shared / data['sha256']}:/hpc-assets/DATA:image-src=/" in call
    record, = done["result_archives"]
    assert record["state"] == "local_verified" and {item["cluster"] for item in record["manifest"]} == {"delta"}
    script = next((ncsa.root / ANCHOR[1:] / "delta-controller-workspace/campaigns" / request["campaign_id"] / "jobs").glob("*.sh")).read_text()
    assert "test -O" in script and "date +%s" not in script


def test_the_second_cluster_uses_the_file_of_the_first_one(ncsa):
    first, = on("delta", asset_store.register, "DATA", "dataset", str(ncsa.source))
    file = ncsa.shared / first["sha256"]

    def identity():
        info = file.stat()
        return info.st_ino, info.st_mtime_ns, info.st_ctime_ns
    before = identity()
    assert [c for c in ncsa.shell.commands if "/shared-assets copy '" in c]
    ncsa.shell.commands.clear()
    second, = on("deltaai", asset_store.register, "WEIGHTS", "dataset", str(ncsa.source))
    assert second["sha256"] == first["sha256"] and identity() == before
    assert not [c for c in ncsa.shell.commands if "/shared-assets copy '" in c or "/shared-assets upload '" in c]
    file.chmod(0o600)
    file.write_bytes(b"changed weight")
    file.chmod(0o400)
    with pytest.raises(RuntimeError, match="verification failed"):
        on("deltaai", asset_store.publish, ["WEIGHTS"])


def test_a_program_for_another_cpu_type_is_refused(ncsa):
    image = ncsa.root / "arm.sif"
    image.write_bytes(b"#!/usr/bin/env run-singularity\n".ljust(32, b"\0") + b"SIF_MAGIC\x0001\x0004\x00" + b"content")
    with pytest.raises(CampaignError, match="ARM is for aarch64 CPUs, and this cluster has x86_64"):
        on("delta", asset_store.register, "ARM", "image", str(image))
    on("deltaai", asset_store.register, "ARM", "image", str(image))
    on("delta", asset_store.register, "TOOLS", "runtime", str(ncsa.source))
    with pytest.raises(Conflict, match="TOOLS is a program for x86_64 CPUs on cluster 'delta'"):
        on("deltaai", asset_store.register, "TOOLS", "runtime", str(ncsa.source))
    on("deltaai", asset_store.register, "TOOLS", "dataset", str(ncsa.source))


def test_the_plan_refuses_a_program_for_another_cpu_type(ncsa):
    register_image(ncsa, "delta")
    entry = on("delta", campaigns.settings)["managed_storage"]["assets"][IMAGE]
    assert entry["cpu_type"] == "x86_64"
    campaigns.configure({"managed_storage": storage("deltaai", assets={IMAGE: entry})}, "deltaai")
    for step in (plan, submit):
        status, reply = step(ncsa.declaration("prepare", cluster="deltaai"))
        assert status == 400 and "is for x86_64 CPUs, and this cluster has aarch64" in reply["error"]
    assert plan(ncsa.declaration("prepare", cluster="delta"))[0] == 200


def test_one_quota_is_counted_once_for_both_clusters(ncsa):
    for name in ("delta", "deltaai"):
        ncsa.catalog[IMAGE]["path"] = str(ncsa.root / f"{name}.sif")
        (ncsa.root / f"{name}.sif").write_bytes(name.encode())
        register_image(ncsa, name)

    def request(name):
        value = ncsa.declaration("prepare", cluster=name, campaign_id="on-" + name)
        value["asset_sha256"][IMAGE] = hashlib.sha256(name.encode()).hexdigest()
        return value
    first = request("delta")
    each = first["storage_bytes"] + first["result_bytes"]
    ncsa.quota["scratch"] = ncsa.quota["pi"] = (each * 4, 0, each - 1)
    status, reply = submit(first)
    assert status == 503 and "insufficient quota" in reply["error"], "the run files and the results use one quota"
    ncsa.quota["scratch"] = ncsa.quota["pi"] = (each * 4, 0, each * 2 - 1)
    assert submit(first)[0] == 202
    status, reply = submit(request("deltaai"))
    assert status == 503 and "insufficient quota" in reply["error"], "the campaign on delta reserved a part"
    ncsa.quota["scratch"] = ncsa.quota["pi"] = (each * 4, 0, each * 2)
    assert submit(request("deltaai"))[0] == 202
    assert store.storage_reservations()["ncsa-work"] == each * 2


def test_the_command_line_names_the_cluster(ncsa, monkeypatch, capsys):
    monkeypatch.setattr(sys, "argv", ["asset_store", "DATA", "--cluster", "delta", "--from-cluster", str(ncsa.source), "--kind", "dataset"])
    asset_store.main()
    assert json.loads(capsys.readouterr().out)["verified"][0]["name"] == "DATA"
    assert "DATA" in on("delta", campaigns.settings)["managed_storage"]["assets"]
    assert "DATA" not in campaigns.settings()["managed_storage"]["assets"]
