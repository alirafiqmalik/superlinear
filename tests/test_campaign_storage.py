import hashlib
import json
import os
import shutil
import sqlite3
import subprocess
import threading
import urllib.request
from pathlib import Path

import pytest

import legacy_archive
from controller import bundle_storage, campaign_contract as contract, campaign_lifecycle as lifecycle
from controller import campaign_store as store, campaigns, storage_cli, serve, telemetry
from controller.campaign_slurm import SlurmAdapter
from controller.cluster_access import LocalShell
from controller.http import Request, handle


def declaration(source, identity):
    return {"schema_version": 1, "campaign_id": identity, "bundle": {"path": str(source)},
            "tasks": [{"task_id": "evaluate", "argv": ["true"], "outputs": ["result.json"]}]}


def seed_legacy(raw):
    spec = contract.validate(raw)
    identity = spec["campaign_id"]
    inventory = contract.inventory(spec["bundle"])
    request_hash = contract.digest({"spec": spec, "source_sha256": inventory["sha256"]})
    archive, recorded = storage_cli.legacy_paths(identity)
    legacy_archive.snapshot(spec["bundle"], inventory, archive)
    spec.update(bundle_manifest=inventory, backend=campaigns.settings())
    recorded.write_text(json.dumps(spec))
    store.accept(identity, spec, request_hash, [], {"source_sha256": inventory["sha256"], "task_count": 1})
    return archive, recorded


def complete_legacy(identity):
    store.record_intent(identity, "evaluate", lifecycle.intent(1, "legacy-job"))
    submission = {"outcome": "accepted", "job_id": "17"}
    store.record_submission(identity, "evaluate", 1, submission, lifecycle.submitted(submission, now=0, retry_backoff_seconds=1))
    artifact = store.root(identity) / "results" / "evaluate" / "result.json"
    artifact.parent.mkdir(parents=True)
    contents = b'{"verified":true}\n'
    artifact.write_bytes(contents)
    receipt = {"path": artifact.name, "sha256": hashlib.sha256(contents).hexdigest(), "size_bytes": len(contents)}
    store.record_transition(identity, "evaluate", "completed", artifacts={"files": [receipt], "complete": True})
    assert store.roll_up(identity) == "completed"
    return artifact


def test_new_campaigns_share_objects_and_stage_the_frozen_source(tmp_data_dir, tmp_path):
    source = tmp_path / "source"
    source.mkdir()
    common = b"the same immutable benchmark data"
    (source / "data").write_bytes(common)
    selection = source / "selection"
    selection.write_text("first")
    remote = tmp_path / "remote"
    campaigns.configure({"account": "pi_test", "remote_root": str(remote)})
    one = campaigns.create(declaration(source, "one"))
    selection.write_text("second")
    two = campaigns.create(declaration(source, "two"))
    assert one["spec"]["bundle_manifest"]["sha256"] != two["spec"]["bundle_manifest"]["sha256"]
    assert not (store.root("one") / "bundle.tar.gz").exists()
    shared = hashlib.sha256(common).hexdigest()
    for campaign in (one, two):
        files = store.bundle_files(campaign["spec"]["bundle_manifest"]["sha256"])
        assert [item["sha256"] for item in files if item["path"] == "data"] == [shared]
    assert len(list(bundle_storage.object_dir().glob("*/*"))) == 3
    assert "files" not in store.worker_read("one")["spec"]["bundle_manifest"]
    adapter = SlurmAdapter({"remote_root": str(remote)}, transport=LocalShell())
    with campaigns.lock():
        first = adapter.stage(store.worker_read("one"))
        second = adapter.stage(store.worker_read("two"))
        warm = adapter.stage(store.worker_read("one"))
    assert warm["cache_hit"]
    assert (Path(first["source_path"]) / "selection").read_text() == "first"
    assert (Path(second["source_path"]) / "selection").read_text() == "second"


def test_import_retirement_and_restore_preserve_results(tmp_data_dir, tmp_path, monkeypatch):
    source = tmp_path / "source"
    source.mkdir()
    (source / "test").write_text("scientific input")
    campaigns.configure({"account": "pi_test", "remote_root": str(tmp_path / "remote")})
    raw = declaration(source, "past")
    archive, declaration_copy = seed_legacy(raw)
    artifact = complete_legacy("past")
    before, events = store.read("past", include_files=True), store.results("past", after=0, limit=100)
    assert storage_cli.retire_preview("past")["outcome"] == "held"
    assert storage_cli.import_campaign("past", 0)["outcome"] == "registered"
    assert storage_cli.import_campaign("past", 0)["outcome"] == "already_registered"
    assert storage_cli.retire_preview("past")["outcome"] == "candidate"
    assert archive.is_file() and declaration_copy.is_file()
    assert store.read("past", include_files=True) == before and store.results("past", after=0, limit=100) == events
    assert storage_cli.retire_campaign("past")["outcome"] == "retired"
    assert storage_cli.retire_campaign("past")["outcome"] == "already_absent"
    assert storage_cli.retire_preview("past")["outcome"] == "already_absent"
    assert not archive.exists() and not declaration_copy.exists() and artifact.is_file()
    assert campaigns.create(raw) == {**store.read("past"), "idempotent": True}
    restore = tmp_path / "restore"
    shutil.copytree(tmp_data_dir, restore)
    monkeypatch.setenv("UNITY_HPC_DATA", str(restore))
    restored = store.read("past", include_files=True)
    assert restored == before and store.results("past", after=0, limit=100) == events
    with campaigns.lock(), bundle_storage.staging_archive(restored["spec"]["bundle_manifest"]["files"]) as rebuilt:
        contract_bytes = bundle_storage.import_archive(rebuilt, restored["spec"]["bundle_manifest"])
        assert len(contract_bytes) == 64
    response = handle(Request("GET", "/api/v1/campaigns/past/artifacts", {"task_id": ["evaluate"], "path": ["result.json"]}))
    assert response.status == 200 and response.file_path.read_bytes() == artifact.read_bytes()


def test_cleanup_preserves_archive_when_replacement_is_missing(tmp_data_dir, tmp_path):
    source = tmp_path / "source"
    source.mkdir()
    (source / "test").write_text("unique scientific input")
    archive, reported = seed_legacy(declaration(source, "past"))
    complete_legacy("past")
    storage_cli.import_campaign("past", 0)
    manifest = store.read("past", include_files=True)["spec"]["bundle_manifest"]
    bundle_storage.object_path(manifest["files"][0]["sha256"]).unlink()
    with pytest.raises(FileNotFoundError):
        storage_cli.retire_campaign("past")
    assert archive.exists() and reported.exists()


@pytest.mark.parametrize("changed", ["archive", "declaration"])
def test_retirement_holds_changed_legacy_files(tmp_data_dir, tmp_path, changed):
    source = tmp_path / "source"
    source.mkdir()
    (source / "test").write_text("scientific input")
    archive, reported = seed_legacy(declaration(source, "past"))
    complete_legacy("past")
    storage_cli.import_campaign("past", 0)
    if changed == "archive":
        with archive.open("ab") as stream:
            stream.write(b"additional bytes")
    else:
        reported.write_text("{}\n")
    assert storage_cli.retire_preview("past")["outcome"] == "candidate"
    with pytest.raises(contract.Conflict, match="(archive changed|declaration differs)"):
        storage_cli.retire_campaign("past")
    assert archive.exists() and reported.exists()


def test_cleanup_rechecks_references_after_interrupted_acceptance(tmp_data_dir, tmp_path, monkeypatch):
    source = tmp_path / "source"
    source.mkdir()
    (source / "test").write_text("shared scientific input")
    campaigns.configure({"account": "pi_test", "remote_root": str(tmp_path / "remote")})
    raw = declaration(source, "study")
    with monkeypatch.context() as replace:
        def interrupted(*args, **kwargs):
            raise OSError("write interrupted")
        replace.setattr(store, "accept", interrupted)
        with pytest.raises(OSError, match="interrupted"):
            campaigns.create(raw)
    preview = storage_cli.sweep_orphans(10)
    assert len(preview["objects"]) == 1
    campaigns.create(raw)
    assert storage_cli.sweep_orphans(10, apply=True)["objects"] == []
    assert store.read("study", include_files=True)["spec"]["bundle_manifest"]["files"][0]["sha256"] == preview["objects"][0]


def test_retire_preserves_active_and_untracked_archives(tmp_data_dir, tmp_path):
    source = tmp_path / "source"
    source.mkdir()
    (source / "test").write_text("scientific input")
    archive, _ = seed_legacy(declaration(source, "active"))
    storage_cli.import_campaign("active", 0)
    orphan, _ = storage_cli.legacy_paths("untracked")
    orphan.parent.mkdir()
    orphan.write_bytes(b"untracked user evidence")
    with pytest.raises(contract.Conflict, match="terminal"):
        storage_cli.retire_campaign("active")
    with pytest.raises(FileNotFoundError):
        storage_cli.retire_campaign("untracked")
    assert archive.is_file() and orphan.read_bytes() == b"untracked user evidence"


def test_storage_operator_journey(tmp_data_dir, tmp_path, monkeypatch):
    """Drive one isolated controller through HTTP, both CLI clients, and the local staging adapter."""
    repo = Path(__file__).resolve().parents[1]
    source = tmp_path / "source"
    source.mkdir()
    (source / "data").write_text("benchmark data")
    remote = tmp_path / "remote"
    campaigns.configure({"account": "pi_test", "remote_root": str(remote)})
    monkeypatch.setattr(telemetry, "ssh_status", lambda: {})
    with serve.ThreadingHTTPServer(("127.0.0.1", 0), serve.Handler) as server:
        listener = threading.Thread(target=server.serve_forever)
        listener.start()
        url = f"http://127.0.0.1:{server.server_port}"

        def http_get(route):
            with urllib.request.urlopen(url + route, timeout=10) as response:
                if response.headers.get_content_type() == "application/json":
                    return json.load(response)
                return response.read()

        def cli(tool, *args):
            result = subprocess.run([str(repo / "scripts" / tool), *map(str, args)],
                                    capture_output=True, text=True, check=True, timeout=20)
            return json.loads(result.stdout)

        try:
            assert http_get("/api/v1/health")["ok"]
            request_file = tmp_path / "campaign.json"
            for identity in ("first", "second"):
                request_file.write_text(json.dumps(declaration(source, identity)))
                accepted = cli("hpc-campaign", "--url", url, "submit", request_file)["campaign"]
                assert accepted["id"] == identity and not accepted["idempotent"]
            first = cli("hpc-campaign", "--url", url, "list", "--limit", "1", "--task-state", "waiting")
            second = cli("hpc-campaign", "--url", url, "list", "--limit", "1", "--task-state", "waiting",
                         "--after", first["next_cursor"])
            assert [first["campaigns"][0]["id"], second["campaigns"][0]["id"]] == ["second", "first"]
            assert second["next_cursor"] is None and "spec" not in first["campaigns"][0]
            assert len(cli("hpc-campaign", "--url", url, "list", "--state", "accepted")["campaigns"]) == 2
            assert http_get("/api/v1/campaigns/first/state")["campaign"]["state"] == "accepted"
            adapter = SlurmAdapter({"remote_root": str(remote)}, transport=LocalShell())
            with campaigns.lock():
                cold = adapter.stage(store.worker_read("first"))
                warm = adapter.stage(store.worker_read("second"))
            assert not cold["cache_hit"] and warm["cache_hit"]
            assert cold["cache_path"] == warm["cache_path"]
            assert (Path(warm["source_path"]) / "data").read_text() == "benchmark data"

            archive, _ = seed_legacy(declaration(source, "legacy"))
            output = complete_legacy("legacy").read_bytes()
            base = "/api/v1/campaigns/legacy"
            before = http_get(base)
            events = http_get(base + "/results")
            assert events["next_cursor"] == before["campaign"]["result_cursor"]
            storage = ["--data-dir", tmp_data_dir]
            assert cli("hpc-campaign-storage", *storage, "plan")["campaigns"]
            assert cli("hpc-campaign-storage", *storage, "import", "legacy")["campaigns"][0]["outcome"] == "registered"
            preview = cli("hpc-campaign-storage", *storage, "retire", "legacy")["campaigns"][0]
            assert preview["outcome"] == "candidate" and archive.is_file()
            removed = cli("hpc-campaign-storage", *storage, "retire", "--apply", "legacy")["campaigns"][0]
            assert removed["outcome"] == "retired" and not archive.exists()
            assert http_get(base) == before and http_get(base + "/results") == events
            assert http_get(base + "/results?after=" + str(events["next_cursor"]))["events"] == []
            result = http_get(base + "/artifacts?task_id=evaluate&path=result.json")
            assert result == output
            assert http_get("/api/v1/health")["ok"]
            if destination := os.environ.get("CAMPAIGN_STORAGE_EVIDENCE"):
                Path(destination).write_text(json.dumps({
                    "campaign_pages": [first, second], "cold_staging": cold, "warm_staging": warm,
                    "retirement": removed, "unchanged_result_cursor": events["next_cursor"],
                    "artifact_sha256": hashlib.sha256(result).hexdigest(),
                }, indent=2) + "\n")
        finally:
            server.shutdown()
            listener.join()


def test_retirement_waits_for_an_upload_claim(tmp_data_dir, tmp_path):
    """An upload can still read the legacy archive after its campaign ended."""
    source = tmp_path / "source"
    source.mkdir()
    (source / "test").write_text("scientific input")
    campaigns.configure({"account": "pi_test", "remote_root": str(tmp_path / "remote")})
    archive, _ = seed_legacy(declaration(source, "past"))
    assert store.claim_staging("past", 0, 1.0)
    complete_legacy("past")
    assert storage_cli.import_campaign("past", 0)["outcome"] == "registered"
    with pytest.raises(contract.Conflict, match="upload in progress"):
        storage_cli.retire_campaign("past")
    assert archive.is_file()
    store.release_staging("past")
    assert storage_cli.retire_campaign("past")["outcome"] == "retired"


def test_a_retirement_preview_does_not_migrate_the_journal(tmp_data_dir, tmp_path):
    source = tmp_path / "source"
    source.mkdir()
    (source / "test").write_text("scientific input")
    seed_legacy(declaration(source, "past"))
    journal = tmp_data_dir / "controller" / "campaigns.db"
    with sqlite3.connect(journal) as con:
        con.execute("DROP TABLE campaign_bundles")

    script = Path(__file__).resolve().parents[1] / "scripts" / "hpc-campaign-storage"
    preview = subprocess.run([str(script), "--data-dir", str(tmp_data_dir), "retire", "past"],
                             capture_output=True, text=True, timeout=20)
    assert json.loads(preview.stdout)["campaigns"][0]["outcome"] == "held"
    with sqlite3.connect(journal) as con:
        assert not con.execute("SELECT 1 FROM sqlite_master WHERE name='campaign_bundles'").fetchone()
