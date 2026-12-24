"""Storage index: scan, history, status, and reclamation (ADR 0014).

The cluster side runs for real through the local-shell transport: the
detached scanner, the quota reading, and the snapshot removal."""

import fcntl
import json
import os
import shutil
import threading
import time
from pathlib import Path

import pytest

from controller import campaigns, storage_index as storage, storage_scan
from controller.campaign_contract import CampaignError
from controller.cluster_access import LocalShell

SHA = [c * 64 for c in "abcdef"]


@pytest.fixture
def owned(tmp_path, tmp_data_dir, monkeypatch):
    """Two owned roots; the first holds the controller's remote root."""
    one, two = tmp_path / "work" / "one", tmp_path / "work" / "two"
    remote = one / "controller-root"
    (remote / "campaigns" / "done-1" / "outputs").mkdir(parents=True)
    (remote / "campaigns" / "done-1" / "outputs" / "r.json").write_bytes(b"x" * 5000)
    (remote / "campaigns" / "live-1").mkdir(parents=True)
    cache = remote / "source-cache"
    for digest in SHA[:4]:
        (cache / digest / "source" / "pkg").mkdir(parents=True)
        (cache / digest / "source" / "pkg" / "m.py").write_bytes(b"y" * 20000)
    (two / "models" / "hub").mkdir(parents=True)
    (two / "models" / "hub" / "w.bin").write_bytes(b"z" * 300000)
    os.link(two / "models" / "hub" / "w.bin", two / "models" / "hub" / "w-link.bin")
    (two / "models" / "loop").symlink_to(two)
    (two / "adhoc-tmp").mkdir()
    (two / "adhoc-tmp" / "t.txt").write_bytes(b"t" * 4000)
    old = time.time() - 5 * 86400
    for digest in SHA[:3]:
        os.utime(cache / digest, (old, old))
    backend = {"ssh_host": "unity", "remote_root": str(remote)}
    cfg = storage.parse({"roots": [str(one), str(two)], "quota_path": str(tmp_path), "depth": 3, "threads": 4,
                         "classes": {str(two / "models"): "model-cache"}, "headroom_bytes": 1})
    monkeypatch.setattr(storage, "_config", lambda: (backend, cfg))
    monkeypatch.setattr(storage, "transport_factory", LocalShell)
    monkeypatch.setattr(storage, "_references", lambda: ({"done-1": "completed", "live-1": "running"}, {SHA[0]}))
    return {"one": one, "two": two, "remote": remote, "cache": cache, "cfg": cfg}


def _wait(step, seconds=60):
    deadline = time.time() + seconds
    while time.time() < deadline:
        value = step()
        if value:
            return value
        time.sleep(0.2)
    raise AssertionError("timed out")


def test_scanner_counts_hard_links_once_and_never_follows_symlinks(owned, monkeypatch):
    monkeypatch.setattr(storage_scan, "LARGE_FILE", 100000)
    totals, largest, counters = storage_scan.scan([str(owned["two"])], 1, 4)
    models = totals[str(owned["two"] / "models")]
    assert models[2] == 1, "the second hard link is not a second file"
    assert models[1] == 300000
    assert len(largest) == 1 and counters["errors"] == 0


def test_rows_below_depth_report_into_their_ancestor(owned):
    totals, _, _ = storage_scan.scan([str(owned["one"])], 2, 4)
    snapshots = totals[str(owned["cache"])]
    assert snapshots[2] == 4 and snapshots[1] == 80000
    assert str(owned["cache"] / SHA[0]) not in totals


def test_settings_are_validated_and_stay_out_of_frozen_campaigns(tmp_data_dir):
    with pytest.raises(ValueError):
        storage.parse({"roots": ["relative"]})
    with pytest.raises(ValueError):
        storage.parse({"classes": {"/work/x": "precious"}})
    with pytest.raises(ValueError):
        storage.parse({"surprise": 1})
    with pytest.raises(CampaignError):
        campaigns.configure({"storage_index": {"depth": 0}})
    saved = campaigns.configure({"storage_index": {"roots": ["/work/lab/me"], "quota_path": "/work/lab"}})
    assert saved["storage_index"]["roots"] == ["/work/lab/me"]


def test_scan_runs_detached_and_feeds_status(owned):
    assert all(reading["total"] > 0 for reading in storage.read_quotas().values())
    started = storage.start_scan("test")
    assert started["started"] is True
    again = storage.start_scan("test")
    assert again["started"] is False, "one scan at a time"
    finished = _wait(storage.poll_scan)
    assert finished["status"] == "finished" and finished["files"] >= 7
    report = storage.status()
    assert report["owned"]["allocated"] > 0
    assert report["other_users"]["allocated"] >= 0
    kinds = {item["path"]: item["class"] for item in report["items"]}
    assert kinds[str(owned["remote"])] == "controller"
    assert kinds[str(owned["two"] / "models")] == "model-cache"
    assert kinds[str(owned["two"] / "adhoc-tmp")] == "unclaimed"
    removable = report["removable"]
    assert removable["unused_source_snapshots"]["count"] == 3, "the snapshot of an unfinished campaign stays"
    assert removable["terminal_campaign_folders"]["count"] == 1
    assert report["summary"][0].startswith("PI work quota")
    drill = storage.status(str(owned["remote"]))
    assert {Path(child["path"]).name for child in drill["children"]} == {"campaigns", "source-cache", "storage-index"}


def test_growth_compares_with_the_previous_scan(owned):
    base = {"format": 1, "roots": owned["cfg"]["roots"], "depth": 3, "seconds": 1.0, "errors": 0, "dirs": 1, "largest_files": []}
    item = str(owned["two"] / "adhoc-tmp")
    storage.ingest("old", {**base, "started": time.time() - 8 * 86400, "rows": [{"path": item, "allocated": 100, "apparent": 100, "files": 1, "dirs": 1, "newest_mtime": 0}]})
    storage.ingest("new", {**base, "started": time.time() - 60, "rows": [{"path": item, "allocated": 900, "apparent": 900, "files": 2, "dirs": 1, "newest_mtime": 0}]})
    report = storage.status()
    assert report["largest_growth"][0] == {**report["largest_growth"][0], "path": item, "growth": 800}


def test_reclaim_removes_only_unpinned_old_snapshots_under_the_lock(owned):
    for digest in SHA[:4]:
        os.chmod(owned["cache"] / digest / "source" / "pkg", 0o555)
    plan = storage.reclaim(apply=False)
    assert plan["applied"] is False and plan["count"] == 2
    assert set(plan["snapshots"]) == {SHA[1], SHA[2]}
    assert all((owned["cache"] / d).exists() for d in SHA[:4]), "a plan removes nothing"
    started = storage.reclaim(apply=True)
    assert started["applied"] is True
    done = _wait(storage.poll_reclaim)
    assert done["removed"] == 2
    assert {p.name for p in owned["cache"].iterdir() if p.name != "locks"} == {SHA[0], SHA[3]}


def test_a_removal_that_ends_during_the_poll_is_counted(owned, tmp_path, monkeypatch):
    """The count is final only when it is read after the end marker."""
    tools = tmp_path / "bin"
    tools.mkdir()
    slow = tools / "grep"
    slow.write_text("""#!/bin/bash
/usr/bin/env -i PATH=/usr/bin:/bin grep "$@"; code=$?
[ "$1" = -c ] && for i in $(seq 100); do [ "$(tail -n 1 "$3")" = HPC_RECLAIM_DONE ] && break; sleep 0.1; done
exit $code
""")
    slow.chmod(0o755)
    monkeypatch.setattr(storage, "transport_factory", lambda: LocalShell(path=[tools]))
    (owned["cache"] / "locks").mkdir()
    with (owned["cache"] / "locks" / f"{SHA[1]}.lock").open("w") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        assert storage.reclaim(apply=True)["count"] == 2
        release = threading.Timer(0.5, fcntl.flock, (lock, fcntl.LOCK_UN))
        release.start()
        first = storage.poll_reclaim()
        release.join()
    assert (first or _wait(storage.poll_reclaim))["removed"] == 2


@pytest.mark.parametrize("pool", ["pi", "removed-pool"])
def test_a_removal_whose_process_died_does_not_run_forever(owned, pool):
    """A running row holds the scratch lease, so it must end without a marker from the cluster."""
    def running(hours):
        with storage._db() as con:
            con.execute("INSERT OR REPLACE INTO reclaims(id,started_at,status,count,bytes,pool) VALUES('lost',?,'running',1,1,?)",
                        (time.time() - hours * 3600, pool))
        storage.poll_reclaim()
        return storage.busy()
    assert running(hours=4)
    assert not running(hours=6)


def test_zero_grace_reclaims_fresh_snapshots_without_waiting_for_the_filesystem_clock(owned):
    cfg = owned["cfg"]
    assert cfg["reclaim_grace_hours"] == 48
    with pytest.raises(ValueError, match="reclaim_grace_hours"):
        storage.parse({"reclaim_grace_hours": -1})
    cfg.update(storage.parse({**cfg, "reclaim_grace_hours": 0}))
    cache = owned["cache"]
    fresh = cache / SHA[3]
    ahead = time.time() + 30
    os.utime(fresh, (ahead, ahead))
    (cache / SHA[4]).symlink_to(cache / SHA[0])

    plan = storage.reclaim()
    assert plan["grace_hours"] == 0
    assert set(plan["snapshots"]) == set(SHA[1:4])
    assert fresh.exists()
    assert storage.reclaim(apply=True)["applied"]
    assert _wait(storage.poll_reclaim)["removed"] == 3
    assert not fresh.exists()
    assert (cache / SHA[0]).is_dir()
    assert (cache / SHA[4]).is_symlink()


def test_zero_grace_preserves_a_snapshot_reused_while_reclaim_waits_for_staging(owned):
    owned["cfg"]["reclaim_grace_hours"] = 0
    cache = owned["cache"]
    (cache / "locks").mkdir()
    with (cache / "locks" / f"{SHA[1]}.lock").open("w") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        assert storage.reclaim(apply=True)["count"] == 3
        os.utime(cache / SHA[1])
    assert _wait(storage.poll_reclaim)["removed"] == 2
    assert (cache / SHA[1]).is_dir()


@pytest.mark.parametrize("hours", [0, 48])
def test_managed_reclaim_requires_matching_source_markers(owned, hours):
    owned["cfg"].update(managed_storage=True, reclaim_grace_hours=hours)
    cache = owned["cache"]
    marker = ".controller-source-manifest-sha256"
    (cache / SHA[1] / marker).write_text(SHA[1] + "\n")
    (cache / SHA[2] / marker).write_text(SHA[1] + "\n")
    for digest in SHA[1:4]:
        os.utime(cache / digest, (1, 1))
    storage.start_scan()
    _wait(storage.poll_scan)
    assert storage.reclaim(apply=True)["applied"]
    assert _wait(storage.poll_reclaim)["removed"] == 1
    assert not (cache / SHA[1]).exists()
    assert (cache / SHA[2]).is_dir()
    assert (cache / SHA[3]).is_dir()


def test_a_scan_that_ends_during_the_poll_is_not_a_failed_scan(owned, monkeypatch, tmp_path):
    scan = storage.start_scan()["running"]["id"]
    index = next(owned["remote"].rglob("scan.id")).parent
    result, held = index / f"scan-{scan}.json.gz", tmp_path / "held"
    _wait(result.exists)
    _wait(lambda: not Path(f"/proc/{(index / 'scan.pid').read_text().strip()}").exists())
    result.rename(held)
    shim = tmp_path / "bin" / "cat"
    shim.parent.mkdir()
    shim.write_text(f"#!/bin/sh\ntest -f {held} && mv {held} {result}\nexec {shutil.which('cat')} \"$@\"\n")
    shim.chmod(0o755)
    monkeypatch.setenv("PATH", f"{shim.parent}:{os.environ['PATH']}")
    assert storage.poll_scan()["status"] == "finished"


def test_signal_warns_under_headroom(owned, monkeypatch):
    cfg = {**owned["cfg"], "headroom_bytes": 1 << 60}
    monkeypatch.setattr(storage, "_config", lambda: ({"ssh_host": "unity", "remote_root": str(owned["remote"])}, cfg))
    storage.read_quotas()
    assert "under the headroom" in storage.signal()["warning"]


def test_scheduler_tick_reads_quota_and_starts_then_ingests_a_scan(owned):
    storage.tick()
    _wait(lambda: storage.poll_scan() or None)
    assert storage.status()["scan"]["latest"] is not None


def test_growth_counts_added_and_removed_items_and_their_classes(owned):
    """A folder new since the previous scan grows from zero; a folder gone from it shrinks to zero."""
    base = {"format": 1, "roots": owned["cfg"]["roots"], "depth": 3, "seconds": 1.0, "errors": 0, "dirs": 1, "largest_files": []}
    kept, added, gone = (str(owned["two"] / name) for name in ("adhoc-tmp", "acl2027", "scratch-old"))
    models = str(owned["two"] / "models")

    def row(path, size):
        return {"path": path, "allocated": size, "apparent": size, "files": 1, "dirs": 1, "newest_mtime": 0}

    storage.ingest("old", {**base, "started": time.time() - 8 * 86400,
                           "rows": [row(kept, 100), row(gone, 300), row(models, 50)]})
    storage.ingest("new", {**base, "started": time.time() - 60, "rows": [row(kept, 150), row(added, 700)]})
    report = storage.status()
    items = {e["path"]: e for e in report["items"]}
    assert items[added]["growth"] == 700 and items[added]["change"] == "added"
    assert items[kept]["growth"] == 50 and "change" not in items[kept]
    assert report["removed"] == [{"path": gone, "class": "unclaimed", "allocated": 300},
                                 {"path": models, "class": "model-cache", "allocated": 50}]
    classes = {c["class"]: c for c in report["classes"]}
    assert classes["unclaimed"] == {"class": "unclaimed", "allocated": 850, "growth": 450, "items": 2}
    assert classes["model-cache"] == {"class": "model-cache", "allocated": 0, "growth": -50, "items": 0}
    assert report["largest_growth"][0]["path"] == added
    assert any("removed since" in line for line in report["summary"])

    drill = storage.status(str(owned["two"]))
    children = {c["path"]: c for c in drill["children"]}
    assert children[added]["growth"] == 700 and children[added]["change"] == "added"
    assert drill["removed"] == [{"path": gone, "allocated": 300}, {"path": models, "allocated": 50}]


def test_growth_is_unknown_without_a_previous_scan(owned):
    base = {"format": 1, "roots": owned["cfg"]["roots"], "depth": 3, "seconds": 1.0, "errors": 0, "dirs": 1, "largest_files": []}
    item = str(owned["two"] / "acl2027")
    storage.ingest("only", {**base, "started": time.time() - 60,
                            "rows": [{"path": item, "allocated": 10, "apparent": 10, "files": 1, "dirs": 1, "newest_mtime": 0}]})
    report = storage.status()
    assert report["items"][0]["growth"] is None and "change" not in report["items"][0]
    assert report["classes"][0]["growth"] is None and report["removed"] == []


def test_reclaim_tool_counts_protected_snapshots_without_listing_them(owned, monkeypatch):
    from controller import mcp_tools

    pinned = {SHA[0]} | {f"{i:064x}" for i in range(1000)}
    monkeypatch.setattr(storage, "_references", lambda: ({}, pinned))
    status, text = mcp_tools.call("unity_storage", {"action": "reclaim"})
    assert status == 200 and len(text.encode()) < 16 * 1024
    plan = json.loads(text)
    assert plan["kept_for_unfinished_campaigns_count"] == len(pinned)
    assert "kept_for_unfinished_campaigns" not in plan
    assert plan["snapshots"] == SHA[1:3] and not plan["applied"]
    assert storage.reclaim()["kept_for_unfinished_campaigns"] == sorted(pinned)


def test_a_failing_quota_reading_does_not_stop_the_scheduled_scan(owned):
    owned["cfg"]["quota_path"] = str(owned["one"] / "missing")
    with pytest.raises(RuntimeError):
        storage.tick()
    assert _wait(storage.poll_scan)["status"] == "finished"


def test_a_fault_in_one_step_does_not_end_the_storage_index_thread(tmp_data_dir, monkeypatch):
    again = threading.Event()
    steps = []

    def tick():
        steps.append(1)
        if len(steps) == 1:
            raise OSError("cluster is away")
        again.set()

    monkeypatch.setattr(storage, "tick", tick)
    monkeypatch.setattr(storage, "TICK_S", 0.01)
    storage.start()
    try:
        assert again.wait(5)
    finally:
        storage.stop()
