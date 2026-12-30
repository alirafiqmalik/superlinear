"""Managed storage on other clusters: no scratch lease, one quota, and assets that clusters with one file system share.

The clusters are temporary directories (see test_runner_contract). delta and deltaai see the same files.
"""
import contextlib
import hashlib
import json
import os
import sqlite3
import subprocess
import sys
import threading
import time
from pathlib import Path

import pytest

import worker_pass
from controller import (asset_store, campaign_store as store, campaigns, cluster_access, clusters, drive_layout, managed_storage,
                        mcp_tools, result_archive, storage_index, storage_placement)
from controller.campaign_contract import CampaignError, Conflict
from test_clusters import DELTA, http, on
from test_drive_layout import ROOT, FakeDrive
from test_runner_contract import IMAGE, cluster, pin, plan, submit  # noqa: F401

LOCATE = managed_storage._location
QUOTA = managed_storage._quota
DELIVER = drive_layout.deliver
ANCHOR = "/work/hdd/example/operator"


def sif(cpu_type, content=b"content"):
    """An Apptainer image for one CPU type."""
    code = {"x86_64": b"02", "aarch64": b"04"}[cpu_type]
    return b"#!/usr/bin/env run-singularity\n".ljust(32, b"\0") + b"SIF_MAGIC\x0001\x00" + code + b"\x00" + content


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
    image = cluster.root / "image.sif"
    image.write_bytes(sif("x86_64", Path(cluster.catalog[IMAGE]["path"]).read_bytes()))
    cluster.catalog[IMAGE] = {**cluster.catalog[IMAGE], "path": str(image), "sha256": hashlib.sha256(image.read_bytes()).hexdigest(),
                              "size_bytes": image.stat().st_size}
    declaration = cluster.declaration

    def pinned(name, **changes):
        value = declaration(name, **changes)
        if "asset_sha256" not in changes:
            value["asset_sha256"] = {**value["asset_sha256"], IMAGE: cluster.catalog[IMAGE]["sha256"]}
        return value
    cluster.declaration = pinned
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


def test_managed_results_of_another_cluster_go_to_the_shared_drive(ncsa, monkeypatch):
    drive = FakeDrive()
    monkeypatch.setattr(drive_layout, "deliver", DELIVER)  # The fixture stops it, because no other test here has a Drive.
    monkeypatch.setattr(drive_layout, "_run", drive.run)
    monkeypatch.setattr(drive_layout._Drive, "sha256", lambda remote, *args: drive.sha256(remote, *args))
    campaigns.configure({"managed_storage": {**campaigns.settings()["managed_storage"],
                                             "drive": {"folder_id": ROOT, "direct": False, "rclone_remote": "fixture"}}})
    drive.migrate()
    register_image(ncsa, "delta")
    request = {**ncsa.declaration("prepare", cluster="delta"), "project_id": "thesis"}
    status, planned = plan(request)
    assert status == 200 and planned["result_storage"] == "gdrive", planned
    status, body = submit(request)
    assert status == 202, body
    assert run("delta", request["campaign_id"])["state"] == "completed"
    on("delta", result_archive.process, lambda campaign: None, upload=True)
    record, = store.read(request["campaign_id"])["result_archives"]
    assert record["state"] == "verified" and record["error"] is None, record
    manifest = json.loads(drive.content[record["manifest"][0]["drive_manifest_id"]])
    assert manifest["cluster"] == "delta" and manifest["project_id"] == "thesis"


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
    image.write_bytes(sif("aarch64"))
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


def test_one_quota_is_counted_once_for_both_clusters(ncsa, monkeypatch):
    images = {"delta": sif("x86_64", b"delta"), "deltaai": sif("aarch64", b"deltaai")}
    for name, content in images.items():
        ncsa.catalog[IMAGE]["path"] = str(ncsa.root / f"{name}.sif")
        (ncsa.root / f"{name}.sif").write_bytes(content)
        register_image(ncsa, name)

    def request(name):
        value = ncsa.declaration("prepare", cluster=name, campaign_id="on-" + name)
        value["asset_sha256"][IMAGE] = hashlib.sha256(images[name]).hexdigest()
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
    for name in ("delta", "deltaai"):
        campaigns.configure({"manual_login": True}, name)
    monkeypatch.setattr(cluster_access, "login_closed", lambda: True)
    monkeypatch.setattr(campaigns, "slurm_adapter", lambda **kw: pytest.fail("a closed login cannot probe quota"))
    status, text = mcp_tools.call("unity_storage", {"action": "status", "pool": "ncsa-work"})
    assert status == 200
    pools = json.loads(text)["quota_pools"]
    assert set(pools) == {"ncsa-work"}
    shared = pools["ncsa-work"]
    assert shared["clusters"] == ["delta", "deltaai"]
    assert (shared["total"], shared["used"], shared["reserved"], shared["free"]) == (each * 4, 0, each * 2, 0)
    assert 0 <= time.time() - shared["at"] < 60
    assert "Manual login closed for delta, deltaai" in shared["note"]
    assert "last known" in shared["note"]


def test_the_command_line_names_the_cluster(ncsa, monkeypatch, capsys):
    monkeypatch.setattr(sys, "argv", ["asset_store", "DATA", "--cluster", "delta", "--from-cluster", str(ncsa.source), "--kind", "dataset"])
    asset_store.main()
    assert json.loads(capsys.readouterr().out)["verified"][0]["name"] == "DATA"
    assert "DATA" in on("delta", campaigns.settings)["managed_storage"]["assets"]
    assert "DATA" not in campaigns.settings()["managed_storage"]["assets"]


LFS = """#!/bin/sh
case "$*" in
    "project -d "*) echo "7 P $3" ;;
    "getstripe -d --pool "*) printf 'hdd\\n\\n' ;;
    "quota -q -p 7 --pool hdd "*) echo "/x 100 1000 1100 - 1 0 0 -" ;;
    "quota -q -p 7 "*) echo "/x 100 2000 2200 - 1 0 0 -" ;;
    "quota "*) echo "/x 0 0 0 - 0 0 0 -" ;;
    *) exit 1 ;;
esac
"""


def test_storage_status_reads_one_lustre_quota_without_a_scan(ncsa, monkeypatch):
    anchor = ncsa.root / "roots/pi"
    ncsa.configure(managed_storage={}, storage_index={"roots": [str(anchor / "controller")], "quota_path": str(anchor)})
    campaigns.configure({"manual_login": True}, "delta")
    monkeypatch.setattr(cluster_access, "login_closed", lambda: clusters.current() == "delta")
    monkeypatch.setattr(managed_storage, "_quota", QUOTA)
    monkeypatch.setattr(storage_index, "transport_factory", lambda: ncsa.shell)
    indexed = storage_index.read_quotas()["pi"]
    ncsa.shell.commands.clear()
    (ncsa.bin / "lfs").write_text(LFS)
    (ncsa.bin / "lfs").chmod(0o700)
    device = ncsa.root.stat().st_dev
    mountinfo = ncsa.root / "mountinfo"
    mountinfo.write_text(f"1 2 {os.major(device)}:{os.minor(device)} / /work rw - lustre fs rw\n")
    monkeypatch.setattr(storage_placement, "_PROBE", storage_placement._PROBE.replace("/proc/self/mountinfo", str(mountinfo)))
    monkeypatch.setattr(storage_index, "start_scan", lambda *a: pytest.fail("status cannot start a scan"))
    status, report = http("GET", "/api/v1/storage")
    assert status == 200
    pools = report["quota_pools"]
    assert set(pools) == {"pi", "ncsa-work"}
    assert pools["pi"]["clusters"] == ["unity"] and report["quota"]["at"] == indexed["at"]
    shared = pools["ncsa-work"]
    assert shared["clusters"] == ["delta", "deltaai"]
    assert (shared["total"], shared["used"], shared["reserved"], shared["free"]) == (1000 * 1024, 100 * 1024, 0, 900 * 1024)
    assert 0 <= time.time() - shared["at"] < 60
    assert shared["note"] == "Manual login closed for delta."
    assert report["scan"]["running"] is None
    assert len(ncsa.shell.commands) == 1 and "deltaai-controller-workspace" in ncsa.shell.commands[0]


def test_storage_status_with_closed_login_and_no_measurement(ncsa, monkeypatch):
    for name in ("delta", "deltaai"):
        campaigns.configure({"manual_login": True}, name)
    monkeypatch.setattr(cluster_access, "login_closed", lambda: True)
    monkeypatch.setattr(campaigns, "slurm_adapter", lambda **kw: pytest.fail("a closed login cannot probe quota"))
    status, report = http("GET", "/api/v1/storage", pool="ncsa-work")
    assert status == 200
    shared = report["quota_pools"]["ncsa-work"]
    assert all(shared[key] is None for key in ("at", "total", "used", "free"))
    assert shared["reserved"] == 0 and "No quota measurement available" in shared["note"]


def test_busy_quota_cache_does_not_delay_admission(ncsa):
    location = on("delta", campaigns.settings)["managed_storage"]["scratch"]
    storage_index.status(pool="ncsa-work")
    database = campaigns.paths.controller_dir() / "storage-index.db"
    with contextlib.closing(sqlite3.connect(database)) as writer:
        writer.execute("BEGIN IMMEDIATE")
        started = time.monotonic()
        checks = []
        assert on("delta", managed_storage._fit, "scratch", location, 1, {}, None, checks) == ""
        assert time.monotonic() - started < 0.5
        assert len(checks) == 1 and checks[0]({}) == ""


def test_storage_status_bounds_a_silent_probe_and_backs_off(ncsa, monkeypatch):
    ncsa.configure(managed_storage={})
    campaigns.configure({"manual_login": True}, "deltaai")
    monkeypatch.setattr(cluster_access, "login_closed", lambda: True)
    _, initial = http("GET", "/api/v1/storage")
    last = initial["quota_pools"]["ncsa-work"]
    assert last["at"]
    monkeypatch.setattr(storage_index, "QUOTA_EVERY_S", 0)
    monkeypatch.setattr(storage_index, "QUOTA_WAIT_S", 0.1)
    release = threading.Event()
    calls = []

    def silent(*args):
        calls.append(clusters.current())
        assert release.wait(5)
        return None

    monkeypatch.setattr(managed_storage, "_quota", silent)
    try:
        started = time.monotonic()
        status, report = http("GET", "/api/v1/storage")
        assert status == 200 and time.monotonic() - started < 0.5
        shared = report["quota_pools"]["ncsa-work"]
        assert "scan" in report and "timed out" in shared["note"]
        assert (shared["total"], shared["at"]) == (last["total"], last["at"])
        monkeypatch.setattr(storage_index, "QUOTA_WAIT_S", 2)
        started = time.monotonic()
        status, report = http("GET", "/api/v1/storage")
        assert status == 200 and time.monotonic() - started < 0.5
        assert "still running" in report["quota_pools"]["ncsa-work"]["note"]
        assert calls == ["delta"]
    finally:
        release.set()
    with storage_index._quota_lock:
        job = storage_index._quota_jobs[campaigns.paths.controller_dir(), "ncsa-work"]
    job.result(timeout=2)
    status, report = http("GET", "/api/v1/storage")
    assert status == 200 and "refresh unavailable" in report["quota_pools"]["ncsa-work"]["note"]
    assert calls == ["delta"]


@pytest.mark.parametrize("failure_at", ["settings", "command"])
def test_storage_status_preserves_the_cached_quota_when_a_probe_raises(ncsa, monkeypatch, failure_at):
    ncsa.configure(managed_storage={})
    campaigns.configure({"manual_login": True}, "deltaai")
    monkeypatch.setattr(cluster_access, "login_closed", lambda: True)
    _, initial = http("GET", "/api/v1/storage")
    last = initial["quota_pools"]["ncsa-work"]
    assert last["at"]
    monkeypatch.setattr(storage_index, "QUOTA_EVERY_S", 0)
    calls = []

    def failed():
        calls.append(clusters.current())
        raise OSError("unavailable")

    if failure_at == "settings":
        campaigns.configure({"manual_login": True}, "delta")
        settings = campaigns.settings

        def read_settings():
            if clusters.current() == "delta" and threading.current_thread() is not threading.main_thread():
                failed()
            return settings()

        monkeypatch.setattr(cluster_access, "login_closed", lambda: campaigns.settings()["manual_login"])
        monkeypatch.setattr(campaigns, "settings", read_settings)
    else:
        monkeypatch.setattr(managed_storage, "_quota", lambda *args: failed())

    for _ in range(2):
        status, report = http("GET", "/api/v1/storage")
        assert status == 200 and "scan" in report
        shared = report["quota_pools"]["ncsa-work"]
        assert (shared["total"], shared["at"]) == (last["total"], last["at"])
        assert "refresh unavailable" in shared["note"]
    assert calls == ["delta"]


def test_storage_status_keeps_the_default_report_when_cluster_settings_disappear(ncsa, monkeypatch):
    ncsa.configure(managed_storage={})
    settings = campaigns.settings

    def read_settings():
        if clusters.current() == "delta":
            raise OSError("unavailable")
        return settings()

    monkeypatch.setattr(campaigns, "settings", read_settings)
    status, report = http("GET", "/api/v1/storage")
    assert status == 200 and "scan" in report
    assert "Quota settings unavailable for delta." in report["summary"]


def lustre_probe(tmp_path, lfs, kind="pi"):
    """Run the quota probe in tmp_path as if tmp_path were on Lustre, with lfs as the lfs command."""
    (tmp_path / "bin").mkdir()
    (tmp_path / "bin/lfs").write_text(lfs)
    (tmp_path / "bin/lfs").chmod(0o700)
    device = tmp_path.stat().st_dev
    (tmp_path / "mountinfo").write_text(f"1 2 {os.major(device)}:{os.minor(device)} / {tmp_path} rw - lustre fs rw\n")
    program = storage_placement._PROBE.replace("/proc/self/mountinfo", str(tmp_path / "mountinfo"))
    return subprocess.run(["python3", "-I", "-c", program, str(tmp_path), str(tmp_path / "pool"), *([kind] if kind else [])],
                          capture_output=True, text=True, env={"PATH": f"{tmp_path}/bin:/usr/bin:/bin"}, timeout=10)


def test_the_probe_reads_the_lustre_quota_of_the_pool_of_the_directory(tmp_path):
    """The file system query gives the project limit of all pools together, which is two times the limit of one pool."""
    result = lustre_probe(tmp_path, LFS)
    assert result.returncode == 0, result.stderr
    assert result.stdout.split() == [str(1000 * 1024), str(100 * 1024), str(900 * 1024)]


def test_the_probe_uses_the_hard_lustre_limit_without_a_soft_limit(tmp_path):
    result = lustre_probe(tmp_path, LFS.replace("100 1000 1100", "100 0 1100"), kind=None)
    assert result.returncode == 0, result.stderr
    assert result.stdout.split() == [str(1000 * 1024)]


@pytest.mark.parametrize("lfs", [LFS.replace('"quota "*)', '"quota -q -u"*) exit 1 ;;\n    "quota "*)'),
                                 LFS.replace('echo "7 P $3"', "echo"), "#!/bin/sh\nexit 127\n"],
                         ids=["user quota fails", "unknown project", "no lfs"])
def test_the_probe_refuses_a_lustre_directory_whose_quota_it_cannot_read(tmp_path, lfs):
    result = lustre_probe(tmp_path, lfs)
    assert result.returncode and "the Lustre quota of the directory could not be read" in result.stderr


@pytest.mark.parametrize("other", [False, True], ids=["alone", "with another campaign"])
def test_staging_counts_the_written_run_files_once_in_a_shared_pool(ncsa, other):
    """The run files on scratch are in the used bytes. Their reservation must not be counted again."""
    register_image(ncsa, "delta")
    request = ncsa.declaration("prepare", cluster="delta")
    assert submit(request)[0] == 202
    if other:
        assert submit({**request, "campaign_id": "other"})[0] == 202
    ncsa.quota["scratch"] = ncsa.quota["pi"] = (10**12, 10**12 - request["result_bytes"], request["result_bytes"])
    record = run("delta", request["campaign_id"])["result_archives"][0]
    assert all(item.get("recovery", False) is other for item in record["manifest"]), "blocked staging keeps a recovery copy"


def test_an_asset_import_on_one_cluster_reserves_the_shared_quota_on_the_other(ncsa):
    register_image(ncsa, "delta")
    request = ncsa.declaration("prepare", cluster="delta")
    need = request["storage_bytes"] + request["result_bytes"]
    with clusters.lane("deltaai"), result_archive._exclusive(asset_store._LOCK) as held:
        assert held
        campaigns.paths.write_json(asset_store._claim_path(), {"ncsa-work": 11})
        assert on("delta", asset_store.reservations)["ncsa-work"] == 11
        ncsa.quota["scratch"] = ncsa.quota["pi"] = (need * 4, 0, need + 10)
        status, reply = submit(request)
        assert status == 503 and "insufficient quota" in reply["error"], reply
        ncsa.quota["pi"] = (need * 4, 0, ncsa.source.stat().st_size + 10)
        with pytest.raises(CampaignError, match="pi has insufficient quota"):
            on("delta", asset_store.register, "DATA", "dataset", str(ncsa.source))
    ncsa.quota["scratch"] = ncsa.quota["pi"] = (need * 4, 0, need + 10)
    assert submit(request)[0] == 202, "the claim of an import that ended counts no more"


def test_a_program_without_a_known_cpu_type_is_refused(ncsa):
    plain = ncsa.root / "plain.img"
    plain.write_bytes(b"no header")
    with pytest.raises(CampaignError, match="PLAIN is no Apptainer SIF image that names its CPU type"):
        on("delta", asset_store.register, "PLAIN", "image", str(plain))
    campaigns.paths.write_json(campaigns.paths.controller_dir() / "clusters/delta/backend-catalog.json", {"nodes": []})
    with pytest.raises(CampaignError, match=r"backend/probe\?cluster=delta"):
        on("delta", asset_store.register, "TOOLS", "runtime", str(ncsa.source))
    assert "TOOLS" not in on("delta", campaigns.settings)["managed_storage"].get("assets", {})
    on("delta", asset_store.register, "DATA", "dataset", str(ncsa.source))


@pytest.mark.parametrize("missing", [False, True], ids=["quota", "asset"])
def test_a_closed_login_names_the_login_and_starts_no_drive_restore(ncsa, monkeypatch, missing):
    register_image(ncsa, "delta")
    request = ncsa.declaration("prepare", cluster="delta")

    def closed(*args, **kwargs):
        raise cluster_access.LoginClosed("delta")
    monkeypatch.setattr(asset_store, "restore", lambda *args: pytest.fail("a closed login is no missing asset"))
    monkeypatch.setattr(*((asset_store.managed_assets, "verified_cache") if missing else (managed_storage, "_quota")), closed)
    status, reply = submit(request)
    assert status == 503 and reply["error"] == "The SSH login to delta is closed. Run: ssh delta", reply


@pytest.mark.parametrize("answer, missing", [((1, "", "PermissionError: [Errno 13] Permission denied"), False),
                                             ((0, "HPC_ASSET_UNREADABLE x Disk quota exceeded\n", ""), False),
                                             ((0, "", ""), True)], ids=["permission", "quota", "missing"])
def test_only_a_missing_asset_starts_a_drive_restore(answer, missing):
    def command(probe, timeout):
        return subprocess.CompletedProcess([], *answer)
    asset = {"name": "DATA", "sha256": "a" * 64, "size_bytes": 1, "unity_root": "/work/example/shared-assets"}
    error = asset_store.managed_assets.MissingUnity if missing else asset_store.managed_assets.Unavailable
    with pytest.raises(error) as raised:
        asset_store.managed_assets.require_unity(command, [asset])
    assert isinstance(raised.value, asset_store.managed_assets.MissingUnity) is missing


def test_an_asset_cache_that_does_not_exist_has_no_asset(tmp_path):
    command = asset_store.managed_assets._cache_command(str(tmp_path), "admit", {"a" * 64: 1})
    result = subprocess.run(["bash", "-c", command], capture_output=True, text=True, timeout=10)
    assert result.returncode == 0 and result.stdout == "", result.stderr


def test_a_login_that_closes_during_result_staging_costs_nothing(ncsa, monkeypatch):
    register_image(ncsa, "delta")
    request = ncsa.declaration("prepare", cluster="delta")
    assert submit(request)[0] == 202
    real = result_archive._remote

    def closing(adapter, action, *args, **kwargs):
        if action == "inspect":
            raise cluster_access.LoginClosed("delta")
        return real(adapter, action, *args, **kwargs)
    with monkeypatch.context() as patch:
        patch.setattr(result_archive, "_remote", closing)
        for _ in range(3):
            on("delta", worker_pass.tick, request["campaign_id"])
            on("delta", result_archive.process, campaigns.slurm_adapter)
    record, = store.read(request["campaign_id"])["result_archives"]
    assert record["state"] == "pending" and record["error"] is None and record["failures"] == 0, record
    assert run("delta", request["campaign_id"])["state"] == "completed"


def test_two_clusters_cannot_give_one_pool_name_two_anchors_at_once(ncsa, monkeypatch):
    check = campaigns._check_quota_pools

    def slow(*args):
        check(*args)
        time.sleep(0.3)
    monkeypatch.setattr(campaigns, "_check_quota_pools", slow)
    results = {}

    def change(name, anchor):
        place = {"quota_anchor": anchor, "quota_pool": "moved", "headroom_bytes": 0, "eligible": True}
        policy = {"scratch": {**place, "path": f"{anchor}/{name}-controller-workspace"}, "pi": {**place, "path": anchor + "/shared-assets"}}
        try:
            on(name, campaigns.configure, {"managed_storage": policy, "remote_root": f"{anchor}/{name}-controller-workspace"}, name)
            results[name] = "saved"
        except CampaignError as error:
            results[name] = str(error)
    threads = [threading.Thread(target=change, args=(name, f"/work/hdd/example/{name}")) for name in ("delta", "deltaai")]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert sorted(value == "saved" for value in results.values()) == [False, True], results


def test_two_clusters_that_accept_at_once_cannot_both_take_the_last_free_bytes(ncsa, monkeypatch):
    images = {"delta": sif("x86_64", b"delta"), "deltaai": sif("aarch64", b"deltaai")}
    requests = {}
    for name, content in images.items():
        ncsa.catalog[IMAGE]["path"] = str(ncsa.root / f"{name}.sif")
        (ncsa.root / f"{name}.sif").write_bytes(content)
        register_image(ncsa, name)
        requests[name] = ncsa.declaration("prepare", cluster=name, campaign_id="on-" + name)
        requests[name]["asset_sha256"][IMAGE] = hashlib.sha256(content).hexdigest()
    each = requests["delta"]["storage_bytes"] + requests["delta"]["result_bytes"]
    ncsa.quota["scratch"] = ncsa.quota["pi"] = (each * 4, 0, each * 2 - 1)
    select = managed_storage.select

    def slow(*args, **kwargs):
        placement = select(*args, **kwargs)
        time.sleep(0.3)  # Both clusters measure the same free bytes before either one accepts.
        return placement
    monkeypatch.setattr(managed_storage, "select", slow)
    statuses = {}
    threads = [threading.Thread(target=lambda name=name: statuses.update({name: submit(requests[name])[0]})) for name in requests]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert sorted(statuses.values()) == [202, 503], statuses


def test_another_cluster_cannot_use_an_asset_directory_of_the_default_cluster(ncsa):
    default = campaigns.settings()["managed_storage"]["pi"]
    anchor = default["quota_anchor"]
    place = {"quota_anchor": anchor, "quota_pool": default["quota_pool"], "headroom_bytes": default["headroom_bytes"], "eligible": True}
    policy = {"scratch": {**place, "path": anchor + "/deltaai-controller-workspace"}, "pi": {**place, "path": default["path"]}}
    with pytest.raises(CampaignError, match="asset directory of the default cluster"):
        campaigns.configure({"managed_storage": policy, "remote_root": anchor + "/deltaai-controller-workspace"}, "deltaai")
    assert on("deltaai", campaigns.settings)["managed_storage"]["pi"]["path"] == ANCHOR + "/shared-assets"


def test_staging_counts_an_asset_import_of_another_cluster(ncsa):
    register_image(ncsa, "delta")
    request = ncsa.declaration("prepare", cluster="delta")
    assert submit(request)[0] == 202
    ncsa.quota["scratch"] = ncsa.quota["pi"] = (10**12, 10**12 - request["result_bytes"] - 10, request["result_bytes"] + 10)
    with clusters.lane("deltaai"), result_archive._exclusive(asset_store._LOCK):
        campaigns.paths.write_json(asset_store._claim_path(), {"ncsa-work": 11})
        record = run("delta", request["campaign_id"])["result_archives"][0]
    assert all(item.get("recovery") for item in record["manifest"]), "the import holds 11 of the free bytes"


def test_a_program_must_suit_the_partitions_of_its_task(ncsa):
    register_image(ncsa, "delta")
    catalog = campaigns.paths.controller_dir() / "clusters/delta/backend-catalog.json"
    nodes = json.loads(catalog.read_text())["nodes"] + [{"name": "a1", "cpu_type": "aarch64", "partitions": ["arm"]}]
    campaigns.paths.write_json(catalog, {"nodes": nodes})
    campaigns.configure({"cpu_partitions": ["cpu", "arm"]}, "delta")
    request = ncsa.declaration("prepare", cluster="delta")
    status, reply = plan(request)
    assert status == 400 and "CPU types aarch64, x86_64. Name partitions of one CPU type" in reply["error"], reply
    request["tasks"][0]["resources"]["partitions"] = ["arm"]
    status, reply = plan(request)
    assert status == 400 and "is for x86_64 CPUs, and this cluster has aarch64" in reply["error"], reply
    request["tasks"][0]["resources"]["partitions"] = ["cpu"]
    assert plan(request)[0] == 200


def test_a_program_without_a_cpu_type_is_refused_on_another_cluster(ncsa):
    register_image(ncsa, "delta")
    assets = on("delta", campaigns.settings)["managed_storage"]["assets"]
    assets[IMAGE].pop("cpu_type")
    campaigns.configure({"managed_storage": storage("delta", assets=assets)}, "delta")
    status, reply = plan(ncsa.declaration("prepare", cluster="delta"))
    assert status == 400 and f"{IMAGE} has no CPU type. Register it again" in reply["error"], reply


def test_two_registrations_at_once_cannot_give_one_runtime_two_cpu_types(ncsa, monkeypatch):
    store_copy = asset_store._store

    def slow(*args, **kwargs):
        time.sleep(0.3)  # Both registrations pass the first check before either one saves.
        return store_copy(*args, **kwargs)
    monkeypatch.setattr(asset_store, "_store", slow)
    monkeypatch.setattr(asset_store, "_exclusive", lambda name, wait=2: contextlib.nullcontext())
    results = {}

    def register(name):
        try:
            on(name, asset_store.register, "TOOLS", "runtime", str(ncsa.source))
            results[name] = "saved"
        except Conflict as error:
            results[name] = str(error)
    threads = [threading.Thread(target=register, args=(name,)) for name in ("delta", "deltaai")]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert sorted(value == "saved" for value in results.values()) == [False, True], results


def test_only_the_default_cluster_asks_the_site_quota_command(ncsa):
    assert storage_placement.quota_probe("/a", "/a/b", "scratch").endswith(" site scratch")
    assert not on("delta", storage_placement.quota_probe, "/a", "/a/b", "scratch").endswith(" site scratch")


def test_an_import_waits_for_a_short_reader_of_its_claim(ncsa):
    held = threading.Event()

    def reader():
        with result_archive._exclusive(asset_store._LOCK):
            held.set()
            time.sleep(0.3)
    thread = threading.Thread(target=reader)
    thread.start()
    held.wait(5)
    with asset_store._exclusive(asset_store._LOCK):
        pass
    thread.join()



def test_an_asset_import_sees_an_acceptance_of_another_cluster(ncsa, monkeypatch):
    images = {"delta": sif("x86_64", b"delta"), "deltaai": sif("aarch64", b"deltaai")}
    for name, content in images.items():
        ncsa.catalog[IMAGE]["path"] = str(ncsa.root / f"{name}.sif")
        (ncsa.root / f"{name}.sif").write_bytes(content)
        register_image(ncsa, name)
    request = ncsa.declaration("prepare", cluster="deltaai", campaign_id="on-deltaai")
    request["asset_sha256"][IMAGE] = hashlib.sha256(images["deltaai"]).hexdigest()
    need = request["storage_bytes"] + request["result_bytes"]
    ncsa.quota["scratch"] = ncsa.quota["pi"] = (need * 4, 0, need + 10)
    fit = managed_storage._fit

    def accept_meanwhile(kind, *args, **kwargs):
        failure = fit(kind, *args, **kwargs)
        if clusters.current() == "delta" and not failure:
            assert submit(request)[0] == 202  # Another cluster accepts between the measurement and the claim.
        return failure
    monkeypatch.setattr(managed_storage, "_fit", accept_meanwhile)
    with pytest.raises(asset_store.contract.Unavailable, match="no persistent location fits the asset"):
        on("delta", asset_store.register, "DATA", "dataset", str(ncsa.source))


def test_a_large_scratch_is_the_rule_of_the_default_cluster_only(ncsa):
    def command(probe, timeout):
        return subprocess.CompletedProcess([], 0, f"{20 * 10**12} 0 {10**12}", "")
    location = {"quota_anchor": "/a", "path": "/a/b"}
    assert QUOTA(command, location, "scratch") is None
    assert on("delta", QUOTA, command, location, "scratch") == (20 * 10**12, 0, 10**12)


def test_a_replaced_asset_sees_a_reservation_of_another_cluster_during_the_measurement(ncsa, monkeypatch):
    scratch = on("delta", lambda: managed_storage.parse(campaigns.settings()["managed_storage"])["scratch"])
    ncsa.quota["scratch"] = (10**9, 0, 21)
    asset = {"sha256": "b" * 64, "size_bytes": 11}
    fit = managed_storage._fit
    with contextlib.ExitStack() as other:
        def claim_meanwhile(*args, **kwargs):
            failure = fit(*args, **kwargs)
            with clusters.lane("deltaai"):  # Another cluster reserves 11 of the 21 free bytes during the measurement.
                other.enter_context(result_archive._exclusive(asset_store._LOCK))
                campaigns.paths.write_json(asset_store._claim_path(), {"ncsa-work": 11})
            return failure
        monkeypatch.setattr(managed_storage, "_fit", claim_meanwhile)
        with pytest.raises(CampaignError, match="insufficient quota"):
            on("delta", managed_storage.reserve_asset_replacement, "missing", scratch, asset, "fence", None)


def test_a_replaced_asset_counts_an_asset_import_of_another_cluster(ncsa):
    scratch = on("delta", lambda: managed_storage.parse(campaigns.settings()["managed_storage"])["scratch"])
    ncsa.quota["scratch"] = (10**9, 0, 15)
    asset = {"sha256": "b" * 64, "size_bytes": 10}
    with clusters.lane("deltaai"), result_archive._exclusive(asset_store._LOCK):
        campaigns.paths.write_json(asset_store._claim_path(), {"ncsa-work": 11})
        with pytest.raises(CampaignError, match="insufficient quota"):
            on("delta", managed_storage.reserve_asset_replacement, "missing", scratch, asset, "fence", None)
