"""Storage index with several quota pools: collection, history, status, warnings, scans, CLI, and reclaim.

Everything runs offline on fixtures through the local-shell transport. No test reads a secret: the
credential files below hold placeholder bytes and exist to prove that the scanner leaves them out."""

import gzip
import json
import os
import sqlite3
import time
from pathlib import Path

import pytest

from controller import storage_index as storage, storage_index_cli, storage_scan
from controller.cluster_access import LocalShell

SHA = [c * 64 for c in "abcdef"]


def _pools_setting(base, **extra):
    return {"pools": {
        "pi": {"roots": [str(base / "work" / "pi" / "a"), str(base / "work" / "pi" / "b")], "quota_path": str(base / "work" / "pi"),
               "remote_root": str(base / "work" / "pi" / "a" / "controller-root"), "headroom_bytes": 1},
        "personal": {"roots": [str(base / "home" / "u" / "unity-controller-workspace")], "quota_path": str(base / "home" / "u"),
                     "remote_root": str(base / "home" / "u" / "unity-controller-workspace" / "root"), "kind": "personal",
                     "headroom_bytes": 1}},
        "depth": 3, "threads": 4, **extra}


def _cache(remote, digests, size, age_days=5):
    for digest in digests:
        (remote / "source-cache" / digest / "source").mkdir(parents=True)
        (remote / "source-cache" / digest / "source" / "m.py").write_bytes(b"y" * size)
        (remote / "source-cache" / digest / ".controller-source-manifest-sha256").write_text(digest + "\n")
        old = time.time() - age_days * 86400
        os.utime(remote / "source-cache" / digest, (old, old))


@pytest.fixture
def pooled(tmp_path, tmp_data_dir, monkeypatch):
    base = tmp_path
    pi_remote = base / "work" / "pi" / "a" / "controller-root"
    home = base / "home" / "u" / "unity-controller-workspace"
    home_remote = home / "root"
    (pi_remote / "campaigns" / "done-1" / "outputs").mkdir(parents=True)
    (pi_remote / "campaigns" / "done-1" / "outputs" / "r.json").write_bytes(b"x" * 5000)
    (base / "work" / "pi" / "b" / "models").mkdir(parents=True)
    (base / "work" / "pi" / "b" / "models" / "w.bin").write_bytes(b"z" * 200000)
    (home_remote / "campaigns" / "mine-1" / "outputs").mkdir(parents=True)
    (home_remote / "campaigns" / "mine-1" / "outputs" / "r.json").write_bytes(b"p" * 3000)
    _cache(pi_remote, SHA[:3], 20000)
    _cache(home_remote, SHA[3:5], 7000)
    (base / "home" / "u" / "stray.bin").write_bytes(b"s" * 90000)  # in the home quota, outside the indexed root
    backend = {"ssh_host": "unity", "remote_root": str(pi_remote)}
    cfg = storage.parse(_pools_setting(base))
    monkeypatch.setattr(storage, "_config", lambda: (backend, cfg))
    monkeypatch.setattr(storage, "transport_factory", LocalShell)
    monkeypatch.setattr(storage, "_references", lambda: ({"done-1": "completed"}, {SHA[0]}))
    return {"base": base, "backend": backend, "cfg": cfg, "pi_remote": pi_remote, "home": home, "home_remote": home_remote}


def _wait(step, seconds=60):
    deadline = time.time() + seconds
    while time.time() < deadline:
        value = step()
        if value:
            return value
        time.sleep(0.2)
    raise AssertionError("timed out")


def _scan(fx):
    storage.read_quotas()
    assert storage.start_scan("test")["started"] is True
    return _wait(storage.poll_scan)


# ---------------------------------------------------------------- settings

def test_legacy_roots_form_one_pi_pool_with_the_backend_remote_root(tmp_data_dir):
    cfg = storage.parse({"roots": ["/work/lab/ali", "/work/lab/ahm"], "quota_path": "/work/lab", "headroom_bytes": 7})
    pools = storage._pools({"remote_root": "/work/lab/ali/ctl/"}, cfg)
    assert list(pools) == ["pi"]
    assert pools["pi"]["roots"] == ["/work/lab/ali", "/work/lab/ahm"]
    assert pools["pi"]["remote_root"] == "/work/lab/ali/ctl" and pools["pi"]["headroom_bytes"] == 7
    assert storage._pools({}, storage.parse({})) == {}


def test_pool_settings_resolve_defaults_and_adopt_the_backend_root(tmp_path, tmp_data_dir):
    setting = _pools_setting(tmp_path)
    del setting["pools"]["pi"]["remote_root"]
    del setting["pools"]["personal"]["headroom_bytes"]
    pools = storage._pools({"remote_root": str(tmp_path / "work" / "pi" / "b" / "ctl")}, storage.parse(setting))
    assert pools["pi"]["remote_root"].endswith("/pi/b/ctl") and pools["personal"]["remote_root"].endswith("/root")
    assert pools["personal"]["headroom_bytes"] == storage.DEFAULTS["headroom_bytes"] and pools["personal"]["kind"] == "personal"
    outside = storage._pools({"remote_root": "/elsewhere/dir/ctl"}, storage.parse(setting))
    assert outside["pi"]["remote_root"] == "", "a controller root outside every approved root is not adopted"


@pytest.mark.parametrize("bad", [
    {"roots": ["/home/someone"]},                                           # a whole home folder
    {"roots": ["/work/lab"]},                                               # a whole allocation
    {"roots": ["/home/someone/.secrets"]},                                  # credential folder
    {"roots": ["/home/someone/work/.secrets/clouds"]},
    {"roots": ["/home/someone/work/../.ssh"]},
    {"pools": {"p": {"roots": ["/home/someone"]}}},
    {"pools": {"p": {"roots": ["/home/someone/.aws/x"]}}},
    {"pools": {"p": {"roots": []}}},
    {"pools": {"p": {"roots": ["/work/lab/me"], "surprise": 1}}},
    {"pools": {"bad name": {"roots": ["/work/lab/me"]}}},
    {"pools": {"p": {"roots": ["/work/lab/me"], "kind": "other"}}},
    {"pools": {"p": {"roots": ["/work/lab/me"], "quota_path": "/work/other"}}},      # quota not above the roots
    {"pools": {"p": {"roots": ["/work/lab/me"], "remote_root": "/work/lab/you/ctl"}}},
    {"pools": {"p": {"roots": ["/work/lab/me"], "remote_root": "/home/someone/.secrets/ctl"}}},
    {"pools": {"p": {"roots": ["/work/lab/me", "/work/lab/me"]}}},
    {"pools": {"p": {"roots": ["/work/lab/me"]}, "q": {"roots": ["/work/lab/me/sub"]}}},   # overlap
    {"pools": {"p": {"roots": ["/work/lab/me"], "quota_path": "/work/lab"}, "q": {"roots": ["/work/lab/you"], "quota_path": "/work/lab"}}},
    {"pools": {"p": {"roots": ["/work/lab/me"]}}, "roots": ["/work/lab/old"]},        # both forms
    {"pools": {"p": {"roots": ["/work/lab/me"]}}, "quota_path": "/work/lab"},
    {"pools": ["p"]},
    {"managed_storage": True, "auto_reclaim": True},
    {"managed_storage": "yes"},
])
def test_unsafe_or_ambiguous_pool_settings_are_refused(bad, tmp_data_dir):
    with pytest.raises(ValueError):
        storage.parse(bad)


def test_pool_settings_are_accepted_through_the_backend_setting(tmp_data_dir):
    from controller import campaigns
    campaigns.configure({"storage_index": {"pools": {"pi": {"roots": ["/work/lab/me"], "quota_path": "/work/lab"},
                                                      "home": {"roots": ["/home/u/space"], "quota_path": "/home/u", "kind": "personal"}},
                                           "managed_storage": True}})
    with pytest.raises(Exception):
        campaigns.configure({"storage_index": {"pools": {"home": {"roots": ["/home/u"]}}}})


# ---------------------------------------------------------------- scanner

def test_scanner_rejects_unsafe_roots_and_leaves_credentials_out(tmp_path, monkeypatch):
    monkeypatch.setattr(storage_scan, "LARGE_FILE", 1000)
    root = tmp_path / "space" / "project"
    (root / "data").mkdir(parents=True)
    (root / "data" / "keep.bin").write_bytes(b"k" * 5000)
    for name in ("token.json", "client_secret_1.json", "service-account.json", "id_ed25519", "creds.pem", ".env"):
        (root / "data" / name).write_bytes(b"c" * 9000)
    (root / ".secrets" / "clouds").mkdir(parents=True)
    (root / ".secrets" / "clouds" / "x.bin").write_bytes(b"c" * 9000)
    outside = tmp_path / "elsewhere" / "private"
    outside.mkdir(parents=True)
    (outside / "big.bin").write_bytes(b"o" * 50000)
    (root / "escape").symlink_to(outside)                      # a link out of the root
    (root / "data" / "alias.bin").symlink_to(root / "data" / "keep.bin")
    link_root = tmp_path / "space" / "link-root"
    link_root.symlink_to(root)
    through = tmp_path / "space" / "link-dir"
    through.symlink_to(root.parent)

    totals, largest, counters = storage_scan.scan(
        [str(root), str(link_root), str(through / "project"), "/home/someone", "/work/lab", str(root / ".secrets")], 3, 4)
    reasons = {r["root"]: r["reason"] for r in counters["rejected"]}
    assert set(reasons) == {str(link_root), str(through / "project"), "/home/someone", "/work/lab", str(root / ".secrets")}
    assert "symlink" in reasons[str(link_root)] and "symlink" in reasons[str(through / "project")]
    assert "too broad" in reasons["/home/someone"] and "credential" in reasons[str(root / ".secrets")]
    assert counters["excluded"] == 7, "six credential files and one credential folder, counted and never named"
    counted = sum(v[2] for v in totals.values())
    assert counted == 1, "only keep.bin: no credential file, no link target, nothing behind the escape link"
    assert [path for _, path, _ in largest] == [str(root / "data" / "keep.bin")]
    assert not any(".secrets" in path or "private" in path for path in totals)


def test_scanner_command_line_refuses_when_no_root_is_approved(tmp_path):
    import subprocess
    import sys
    done = subprocess.run([sys.executable, "-I", str(storage_scan.__file__), str(tmp_path / "o.json.gz"), "2", "2", "/home/someone"],
                          capture_output=True, text=True)
    assert done.returncode != 0 and "no approved root" in done.stderr and not (tmp_path / "o.json.gz").exists()


def test_credential_names_and_denied_paths():
    assert all(storage_scan.is_credential_name(n) for n in ("token.json", "Client_Secret_x.json", "id_rsa", "id_rsa.pub", "a.PEM", ".env.local"))
    assert not any(storage_scan.is_credential_name(n) for n in ("tokenizer.json", "model.safetensors", "env.py", "secrets.md"))
    assert storage_scan.denied_path("/h/u/.secrets/clouds/gdrive") and storage_scan.denied_path("/w/x/token.json")
    assert not storage_scan.denied_path("/w/x/tokenizer.json")


# ---------------------------------------------------------------- collection, history, status

def test_scan_and_status_keep_every_pool_apart(pooled):
    quotas = storage.read_quotas()
    assert set(quotas) == {"pi", "personal"} and quotas["pi"]["pool"] == "pi"
    assert storage.read_quota("personal")["path"].endswith("/home/u")
    with pytest.raises(ValueError):
        storage.read_quota()
    first = storage.start_scan("test")
    assert first["started"] is True and storage.start_scan("test")["started"] is False
    done = _wait(storage.poll_scan)
    assert done["status"] == "finished" and done["dropped"] == 0

    report = storage.status()
    pi, mine = report["pools"]["pi"], report["pools"]["personal"]
    assert [i["path"] for i in pi["items"] if i["path"].startswith(str(pooled["base"] / "home"))] == []
    assert all(i["path"].startswith(str(pooled["base"] / "work")) for i in pi["items"])
    assert all(i["path"].startswith(str(pooled["home"])) for i in mine["items"])
    assert pi["owned"]["allocated"] > 0 and mine["owned"]["allocated"] > 0
    assert "other_users" in pi and "outside_roots" in mine and "other_users" not in mine
    assert pi["other_users"]["allocated"] == max(0, pi["quota"]["used"] - pi["owned"]["allocated"])
    assert mine["outside_roots"]["allocated"] == max(0, mine["quota"]["used"] - mine["owned"]["allocated"])
    assert mine["quota"]["path"].endswith("/home/u") and pi["quota"]["path"].endswith("/work/pi")
    classes = {i["path"]: i["class"] for i in pi["items"] + mine["items"]}
    assert classes[str(pooled["pi_remote"])] == "controller" and classes[str(pooled["home_remote"])] == "controller"
    # No figure adds quotas or owned bytes across pools at the top level; lists merge with a pool tag.
    assert not {"quota", "owned", "other_users", "outside_roots", "removable"} & report.keys()
    assert {i["pool"] for i in report["items"]} == {"pi", "personal"}
    assert {c["pool"] for c in report["classes"]} == {"pi", "personal"}
    assert pi["removable"]["unused_source_snapshots"]["count"] == 2 and mine["removable"]["unused_source_snapshots"]["count"] == 2
    assert pi["removable"]["terminal_campaign_folders"]["count"] == 1 and mine["removable"]["terminal_campaign_folders"]["count"] == 0
    text = "\n".join(report["summary"])
    assert "PI work quota" in text and "personal quota" in text and "outside roots" in text

    only = storage.status(pool="personal")
    assert only["owned"] == mine["owned"] and list(only["pools"]) == ["personal"] and "pool" not in only["items"][0]
    with pytest.raises(ValueError):
        storage.status(pool="nope")
    row = storage._db().execute("SELECT pools, index_dir FROM scans").fetchone()
    assert set(json.loads(row[0])) == {"pi", "personal"} and row[1].endswith("controller-root/storage-index")


def test_scan_never_indexes_credentials_or_unapproved_places(pooled):
    (pooled["home"] / "data").mkdir()
    (pooled["home"] / "data" / "token.json").write_bytes(b"c" * 70000)
    (pooled["home"] / ".secrets").mkdir()
    (pooled["home"] / ".secrets" / "key.bin").write_bytes(b"c" * 70000)
    (pooled["base"] / "home" / "u" / ".secrets").mkdir()
    (pooled["base"] / "home" / "u" / ".secrets" / "key.bin").write_bytes(b"c" * 70000)
    _scan(pooled)
    with storage._db() as con:
        paths = [r[0] for r in con.execute("SELECT path FROM items")]
        excluded = con.execute("SELECT excluded FROM scans").fetchone()[0]
    assert excluded == 2 and not any(".secrets" in p for p in paths)
    assert not any(p == str(pooled["base"] / "home" / "u") for p in paths), "the quota anchor is read with df, never scanned"
    drill = storage.status(str(pooled["home"] / ".secrets"))
    assert drill["children"] == [] and "credential folder" in drill["note"]
    assert storage.status(str(pooled["base"] / "home" / "u"))["children"] == []
    assert storage.status(str(pooled["base"] / "home" / "u" / "stray.bin"))["children"] == []


def test_drill_down_names_its_pool_and_refuses_other_places(pooled):
    _scan(pooled)
    inside = storage.status(str(pooled["pi_remote"]))
    assert inside["pool"] == "pi" and {Path(c["path"]).name for c in inside["children"]} == {"campaigns", "source-cache", "storage-index"}
    assert storage.status(str(pooled["home_remote"]))["pool"] == "personal"
    assert "outside the approved roots" in storage.status(str(pooled["pi_remote"]) + "/../x")["note"]
    assert "outside the approved roots" in storage.status("/home")["note"]
    assert "outside the approved roots of pool personal" in storage.status(str(pooled["pi_remote"]), pool="personal")["note"]


def test_ingest_drops_rows_outside_the_approved_roots(pooled):
    def row(path, size=10):
        return {"path": path, "allocated": size, "apparent": size, "files": 1, "dirs": 1, "newest_mtime": 0}

    report = {"format": 2, "roots": [], "depth": 3, "seconds": 1.0, "errors": 0, "dirs": 1, "started": time.time() - 5,
              "largest_files": [{"allocated": 9, "path": str(pooled["home"] / "x" / "token.json"), "mtime": 0},
                                {"allocated": 8, "path": str(pooled["home"] / "x" / "ok.bin"), "mtime": 0}],
              "rows": [row(str(pooled["home"] / "a")), row(str(pooled["base"] / "home" / "u")), row("/etc"),
                       row(str(pooled["home"] / ".secrets" / "z")), row(str(pooled["base"] / "work" / "pi" / "a" / "b"), 30)]}
    done = storage.ingest("s1", report)
    assert done["dropped"] == 3 and done["files"] == 2 and done["allocated"] == 40
    with storage._db() as con:
        assert con.execute("SELECT pool, COUNT(*) FROM items GROUP BY pool ORDER BY pool").fetchall() == [("personal", 1), ("pi", 1)]
        assert [r[0] for r in con.execute("SELECT path FROM largest")] == [str(pooled["home"] / "x" / "ok.bin")]


def test_rejected_roots_become_a_warning(pooled):
    report = {"format": 2, "roots": [str(pooled["home"])], "depth": 3, "seconds": 1.0, "errors": 0, "dirs": 1, "started": time.time() - 5,
              "largest_files": [], "rows": [], "rejected_roots": [{"root": str(pooled["base"] / "work" / "pi" / "a"), "reason": "is a symlink"}]}
    storage.ingest("s1", report)
    assert any("rejected 1 configured root" in w and "is a symlink" in w for w in storage.signal()["warnings"])


def test_growth_is_per_pool_and_unknown_for_a_pool_added_later(pooled, monkeypatch):
    base = {"format": 2, "depth": 3, "seconds": 1.0, "errors": 0, "dirs": 1, "largest_files": []}
    pi_item, home_item = str(pooled["base"] / "work" / "pi" / "b" / "models"), str(pooled["home"] / "data")

    def row(path, size):
        return {"path": path, "allocated": size, "apparent": size, "files": 1, "dirs": 1, "newest_mtime": 0}

    only_pi = {"pi": pooled["cfg"]["pools"]["pi"]["roots"]}
    storage.ingest("old", {**base, "roots": only_pi["pi"], "started": time.time() - 8 * 86400, "rows": [row(pi_item, 100)]}, pools=only_pi)
    storage.ingest("new", {**base, "roots": [], "started": time.time() - 60, "rows": [row(pi_item, 400), row(home_item, 900)]})
    report = storage.status()
    assert report["pools"]["pi"]["items"][0]["growth"] == 300
    assert report["pools"]["personal"]["items"][0]["growth"] is None, "no earlier scan held this pool"
    assert report["pools"]["personal"]["classes"][0]["growth"] is None
    assert [i["growth"] for i in report["items"] if i["pool"] == "personal"] == [None]


def test_warnings_judge_each_pool_by_its_own_quota_and_growth(pooled, monkeypatch):
    storage.read_quotas()
    assert storage.signal()["warnings"] == [] or all("No storage scan" in w for w in storage.signal()["warnings"])
    cfg = storage.parse(_pools_setting(pooled["base"]))
    cfg["pools"]["personal"]["headroom_bytes"] = 1 << 60
    cfg["pools"]["pi"]["growth_limit_bytes"] = 10
    monkeypatch.setattr(storage, "_config", lambda: (pooled["backend"], cfg))
    base = {"format": 2, "depth": 3, "seconds": 1.0, "errors": 0, "dirs": 1, "largest_files": [], "roots": []}

    def row(path, size):
        return {"path": path, "allocated": size, "apparent": size, "files": 1, "dirs": 1, "newest_mtime": 0}

    pi_item, home_item = str(pooled["base"] / "work" / "pi" / "b" / "m"), str(pooled["home"] / "d")
    storage.ingest("old", {**base, "started": time.time() - 2 * 86400, "rows": [row(pi_item, 100), row(home_item, 100)]})
    storage.ingest("new", {**base, "started": time.time() - 60, "rows": [row(pi_item, 5000), row(home_item, 5000)]})
    signal = storage.signal()
    assert signal["pools"]["personal"]["warnings"] == [signal["pools"]["personal"]["warnings"][0]]
    assert "personal quota" in signal["pools"]["personal"]["warnings"][0] and "under the headroom" in signal["pools"]["personal"]["warnings"][0]
    assert len(signal["pools"]["pi"]["warnings"]) == 1 and "grew" in signal["pools"]["pi"]["warnings"][0]
    assert "PI work pool" in signal["pools"]["pi"]["warnings"][0]
    assert signal["free"] is None and "under the headroom" in signal["warning"] and "grew" in signal["warning"]
    assert storage.status()["pools"]["personal"]["warnings"] == signal["pools"]["personal"]["warnings"]


def test_a_failing_quota_reading_does_not_hide_other_pools(pooled, monkeypatch):
    cfg = storage.parse(_pools_setting(pooled["base"]))
    cfg["pools"]["personal"]["quota_path"] = str(pooled["base"] / "home" / "missing")
    monkeypatch.setattr(storage, "_config", lambda: (pooled["backend"], cfg))
    with pytest.raises(RuntimeError, match="pool personal") as caught:
        storage.read_quotas()
    assert set(caught.value.readings) == {"pi"}
    assert storage.status()["pools"]["pi"]["quota"]["total"] > 0


def test_database_from_before_pools_is_kept_as_the_pi_pool(tmp_path, tmp_data_dir, monkeypatch):
    path = tmp_data_dir / "controller" / "storage-index.db"
    path.parent.mkdir(parents=True)
    old = sqlite3.connect(path)
    old.executescript("""
        CREATE TABLE scans(id TEXT PRIMARY KEY, started_at REAL, finished_at REAL, status TEXT NOT NULL, seconds REAL, roots TEXT,
            dirs INTEGER, files INTEGER, errors INTEGER, allocated INTEGER, error TEXT);
        CREATE TABLE items(scan_id TEXT, path TEXT, allocated INTEGER, apparent INTEGER, files INTEGER, dirs INTEGER,
            newest_mtime INTEGER, PRIMARY KEY(scan_id, path));
        CREATE TABLE largest(scan_id TEXT, path TEXT, allocated INTEGER, mtime INTEGER);
        CREATE TABLE quota(at REAL PRIMARY KEY, path TEXT, total INTEGER, used INTEGER, free INTEGER);
        CREATE TABLE reclaims(id TEXT PRIMARY KEY, started_at REAL, finished_at REAL, status TEXT, count INTEGER, bytes INTEGER,
            removed INTEGER, error TEXT);
    """)
    root = str(tmp_path / "work" / "me")
    now = time.time()
    old.execute("INSERT INTO scans VALUES('s1', ?, ?, 'finished', 1, ?, 1, 1, 0, 400, NULL)", (now - 100, now - 60, json.dumps([root])))
    old.execute("INSERT INTO items VALUES('s1', ?, 400, 400, 1, 1, 0)", (root + "/data",))
    old.execute("INSERT INTO quota VALUES(?, ?, 1000, 600, 400)", (now - 30, str(tmp_path)))
    old.commit()
    old.close()
    cfg = storage.parse({"roots": [root], "quota_path": str(tmp_path), "headroom_bytes": 1})
    monkeypatch.setattr(storage, "_config", lambda: ({"ssh_host": "unity"}, cfg))
    report = storage.status()
    assert report["owned"]["allocated"] == 400 and report["quota"]["used"] == 600 and report["other_users"]["allocated"] == 200
    assert list(report["pools"]) == ["pi"] and "pool" not in report["items"][0]
    assert report["summary"][0].startswith("PI work quota")


# ---------------------------------------------------------------- reclamation

def test_reclaim_plans_and_removes_each_pool_only_in_its_own_cache(pooled):
    plan = storage.reclaim()
    assert plan["pool"] is None and plan["count"] == 4 and plan["applied"] is False and "cache" not in plan
    assert set(plan["caches"]) == {"pi", "personal"} and plan["kept_for_unfinished_campaigns"] == [SHA[0]]
    assert set(plan["snapshots"]) == {f"pi/{SHA[1]}", f"pi/{SHA[2]}", f"personal/{SHA[3]}", f"personal/{SHA[4]}"}
    assert plan["pools"]["pi"]["count"] == 2 and "kept_for_unfinished_campaigns" not in plan["pools"]["pi"]
    assert all(p.exists() for p in (pooled["pi_remote"] / "source-cache").iterdir())

    scoped = storage.reclaim(pool="personal")
    assert scoped["pool"] == "personal" and scoped["count"] == 2 and scoped["cache"].endswith("/root/source-cache")
    assert scoped["snapshots"] == SHA[3:5]
    started = storage.reclaim(apply=True, pool="personal")
    assert started["applied"] is True and set(started["reclaim_ids"]) == {"personal"}
    done = _wait(storage.poll_reclaim)
    assert done["removed"] == 2 and done["reclaims"][0]["pool"] == "personal"
    left = {p.name for p in (pooled["home_remote"] / "source-cache").iterdir() if p.name != "locks"}
    assert left == set(), "both personal snapshots went"
    assert {p.name for p in (pooled["pi_remote"] / "source-cache").iterdir()} == set(SHA[:3]), "the other pool is untouched"
    assert (pooled["home_remote"] / "campaigns" / "mine-1" / "outputs" / "r.json").exists(), "results are never reclaimed"
    assert (pooled["pi_remote"] / "campaigns" / "done-1" / "outputs" / "r.json").exists()
    with pytest.raises(ValueError):
        storage.reclaim(pool="nope")


def test_reclaim_rechecks_references_right_before_removal(pooled, monkeypatch):
    answers = iter([({}, {SHA[0]}), ({}, {SHA[0], SHA[1]})] + [({}, {SHA[0], SHA[1]})] * 5)
    monkeypatch.setattr(storage, "_references", lambda: next(answers))
    started = storage.reclaim(apply=True, pool="pi")
    assert started["pools"]["pi"]["count"] == 1, "a campaign accepted after the plan pinned SHA[1]"
    _wait(storage.poll_reclaim)
    assert {p.name for p in (pooled["pi_remote"] / "source-cache").iterdir() if p.name != "locks"} == {SHA[0], SHA[1]}


def test_reclaim_refuses_a_cache_outside_the_approved_roots(pooled, monkeypatch):
    cfg = storage.parse(_pools_setting(pooled["base"]))
    cfg["pools"]["pi"]["remote_root"] = str(pooled["base"] / "work" / "pi" / "elsewhere")
    monkeypatch.setattr(storage, "_config", lambda: (pooled["backend"], cfg))
    with pytest.raises(ValueError, match="outside the approved roots"):
        storage.reclaim(apply=True, pool="pi")
    legacy = storage.parse({"roots": [str(pooled["base"] / "work" / "pi" / "b")], "headroom_bytes": 1})
    monkeypatch.setattr(storage, "_config", lambda: (pooled["backend"], legacy))
    with pytest.raises(ValueError, match="outside the approved roots of pool pi"):
        storage.reclaim()  # the legacy backend root lies outside the one approved root
    bare = storage.parse({"roots": [str(pooled["base"] / "work" / "pi" / "b")], "headroom_bytes": 1})
    monkeypatch.setattr(storage, "_config", lambda: ({"ssh_host": "unity"}, bare))
    with pytest.raises(ValueError, match="remote_root inside a configured pool"):
        storage.reclaim()


def test_reclaim_refuses_a_symlinked_cache(pooled):
    cache = pooled["home_remote"] / "source-cache"
    target = pooled["base"] / "elsewhere"
    target.mkdir()
    (target / SHA[5]).mkdir()
    os.utime(target / SHA[5], (1, 1))
    for child in cache.iterdir():
        import shutil
        shutil.rmtree(child)
    cache.rmdir()
    cache.symlink_to(target)
    with pytest.raises(RuntimeError, match="snapshot listing failed"):
        storage.reclaim(apply=True, pool="personal")
    assert (target / SHA[5]).exists()


def test_managed_storage_reclaims_only_indexed_caches(pooled, monkeypatch):
    cfg = storage.parse(_pools_setting(pooled["base"], managed_storage=True))
    monkeypatch.setattr(storage, "_config", lambda: (pooled["backend"], cfg))
    with pytest.raises(ValueError, match="no finished scan"):
        storage.reclaim(apply=True, pool="pi")
    _scan(pooled)
    plan = storage.reclaim(pool="pi")
    assert plan["managed_storage"] is True and plan["count"] == 2 and plan["pools"]["pi"]["bytes"] > 0
    assert "never removes on its own" in storage.status()["pools"]["pi"]["removable"]["unused_source_snapshots"]["how"]
    storage.reclaim(apply=True, pool="pi")
    _wait(storage.poll_reclaim)
    assert {p.name for p in (pooled["pi_remote"] / "source-cache").iterdir() if p.name != "locks"} == {SHA[0]}
    assert (pooled["pi_remote"] / "campaigns" / "done-1" / "outputs" / "r.json").exists()


def test_managed_storage_refuses_a_cache_reached_through_a_link(pooled, monkeypatch):
    cfg = storage.parse(_pools_setting(pooled["base"], managed_storage=True))
    monkeypatch.setattr(storage, "_config", lambda: (pooled["backend"], cfg))
    _scan(pooled)
    real = pooled["home"] / "real-root"
    pooled["home_remote"].rename(real)
    pooled["home_remote"].symlink_to(real)
    with pytest.raises(RuntimeError, match="snapshot listing failed"):
        storage.reclaim(apply=True, pool="personal")
    assert len(list((real / "source-cache").iterdir())) >= 2


@pytest.mark.parametrize("managed_in, expected", [("none", True), ("setting", False), ("backend", False)])
def test_scheduler_never_reclaims_on_its_own_under_managed_storage(pooled, monkeypatch, managed_in, expected):
    extra = {"auto_reclaim": True} if managed_in != "setting" else {"managed_storage": True}
    cfg = storage.parse(_pools_setting(pooled["base"], **extra))
    backend = {**pooled["backend"], **({"managed_storage": True} if managed_in == "backend" else {})}
    monkeypatch.setattr(storage, "_config", lambda: (backend, cfg))
    with storage._db() as con:
        con.execute("INSERT INTO scans(id, started_at, status, roots) VALUES('run', ?, 'running', '[]')", (time.time(),))
    called = []
    monkeypatch.setattr(storage, "read_quotas", lambda names=None: {})
    monkeypatch.setattr(storage, "poll_scan", lambda: {"id": "run", "status": "finished"})
    monkeypatch.setattr(storage, "poll_reclaim", lambda: None)
    monkeypatch.setattr(storage, "reclaim", lambda apply=False, pool=None: called.append(apply))
    storage.tick()
    assert bool(called) is expected


def test_reclaim_removes_no_result_even_when_every_campaign_is_finished(pooled, monkeypatch):
    monkeypatch.setattr(storage, "_references", lambda: ({"done-1": "completed", "mine-1": "completed"}, set()))
    storage.reclaim(apply=True)
    _wait(storage.poll_reclaim)
    assert (pooled["pi_remote"] / "campaigns" / "done-1" / "outputs" / "r.json").read_bytes() == b"x" * 5000
    assert (pooled["home_remote"] / "campaigns" / "mine-1" / "outputs" / "r.json").read_bytes() == b"p" * 3000
    assert not [p for p in (pooled["pi_remote"] / "source-cache").iterdir() if p.name != "locks"]


# ---------------------------------------------------------------- command line

class _Recorder:
    def __init__(self, answers):
        self.answers, self.calls = answers, []

    def __call__(self, url, path, method="GET", body=None):
        self.calls.append((method, path, body))
        return self.answers(method, path, body)


def test_cli_status_shows_one_pool_and_reports_an_unknown_one(monkeypatch, capsys):
    answer = {"pools": {"pi": {"summary": ["PI work quota 1 GiB"]}, "personal": {"summary": ["personal quota 2 GiB"]}}, "summary": ["both"]}
    monkeypatch.setattr(storage_index_cli, "request", _Recorder(lambda *a: answer))
    assert storage_index_cli.main(["--pool", "personal", "status"]) == 0
    assert capsys.readouterr().out.strip() == "personal quota 2 GiB"
    assert storage_index_cli.main(["--pool", "nope", "status"]) == 1 and "no storage pool named nope" in capsys.readouterr().err
    assert storage_index_cli.main([]) == 0 and capsys.readouterr().out.strip() == "both"


def test_cli_refuses_a_pool_reclaim_that_the_controller_cannot_scope(monkeypatch, capsys):
    old = _Recorder(lambda method, path, body: {"count": 3, "applied": bool(body["apply"]), "summary": ["x"]})
    monkeypatch.setattr(storage_index_cli, "request", old)
    assert storage_index_cli.main(["--pool", "pi", "reclaim", "--apply"]) == 1
    assert "nothing was removed" in capsys.readouterr().err
    assert [call[2]["apply"] for call in old.calls] == [False], "only the plan ran"

    scoped = _Recorder(lambda method, path, body: {"pool": body.get("pool"), "applied": bool(body["apply"]), "summary": ["ok"]})
    monkeypatch.setattr(storage_index_cli, "request", scoped)
    assert storage_index_cli.main(["--pool", "pi", "reclaim", "--apply"]) == 0
    assert [call[2] for call in scoped.calls] == [{"apply": False, "pool": "pi"}, {"apply": True, "pool": "pi"}]
    assert storage_index_cli.main(["reclaim"]) == 0 and scoped.calls[-1][2] == {"apply": False}


def test_cli_ls_checks_the_pool_of_the_path(monkeypatch, capsys):
    monkeypatch.setattr(storage_index_cli, "request", _Recorder(lambda *a: {"pool": "pi", "children": [], "summary": ["rows"]}))
    assert storage_index_cli.main(["--pool", "pi", "ls", "/work/lab/me"]) == 0
    assert storage_index_cli.main(["--pool", "personal", "ls", "/work/lab/me"]) == 1
    assert "not in storage pool personal" in capsys.readouterr().err


def test_single_endpoint_scopes_status_and_reclaim(pooled):
    from controller import mcp_tools
    status, text = mcp_tools.call("unity_storage", {"action": "status", "pool": "personal"})
    assert status == 200 and set(json.loads(text)["pools"]) == {"personal"}
    status, text = mcp_tools.call("unity_storage", {"action": "reclaim", "pool": "pi"})
    plan = json.loads(text)
    assert status == 200 and plan["pool"] == "pi" and set(plan["pools"]) == {"pi"}
    assert not plan["applied"]
    status, _ = mcp_tools.call("unity_storage", {"action": "reclaim", "pool": "pi", "apply": "false"})
    assert status == 400
