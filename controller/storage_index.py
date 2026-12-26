"""Storage index: measured, attributed storage under the operator's approved roots. ADR 0014.

The controller reads each quota pool's quota with one `df`, starts a detached
parallel scan of the approved roots on the login node once a day, pulls the
compressed result, and keeps the history in `storage-index.db`. Status, growth,
and removable bytes come from that history, so a question about space needs
no live walk of millions of small files.

A **pool** is one quota: the roots that draw on it, the path whose `df` reports
it, an optional controller `remote_root`, and its own headroom. Pools are keyed
by a stable quota_pool name. Quota readings, scan rows, growth, warnings, and
reclamation never mix pools: personal bytes are never subtracted from a shared
allocation, and a shared allocation's bytes are never added to personal usage.
The old `roots` and `quota_path` settings form one pool named `pi`.

Only approved roots are indexed. A root must lie at least three levels deep,
outside any credential folder; credential files are never counted or listed;
links are never followed.

Every item has one Storage class: `controller` (a pool's remote root and the
index), a class that the operator names in settings (`runtime`, `model-cache`,
`dataset`, `scratch`), or `unclaimed`. Reclamation removes only controller
source snapshots that no unfinished campaign needs and that did not change for
the grace period, under each snapshot's staging lock. It never removes a
result, and with `managed_storage` it never runs on its own.
"""

from __future__ import annotations

import copy
import fnmatch
import gzip
import json
import posixpath
import re
import shlex
import sqlite3
import tempfile
import threading
import time
from concurrent.futures import Future, wait
from contextlib import closing
from pathlib import Path

from lib import paths
from controller import cluster_access, clusters, events, managed_storage, storage_scan

GIB = 1024 ** 3
CLASSES = ("controller", "runtime", "model-cache", "dataset", "scratch")
LEGACY_POOL = "pi"
KINDS = ("shared", "personal")
POOL_KEYS = {"roots", "quota_path", "remote_root", "headroom_bytes", "growth_limit_bytes", "kind"}
DEFAULTS = {"roots": [], "quota_path": "", "headroom_bytes": 150 * GIB, "growth_limit_bytes": 50 * GIB,
            "scan_hours": 24, "depth": 3, "threads": 16, "classes": {}, "reclaim_grace_hours": 48, "auto_reclaim": False,
            "pools": {}, "managed_storage": False}
QUOTA_EVERY_S = 1800
QUOTA_WAIT_S = 2
QUOTA_RETRY_S = 300
_QUOTA_TABLE = """CREATE TABLE IF NOT EXISTS quota_readings(
    cluster TEXT NOT NULL, pool TEXT NOT NULL, anchor TEXT NOT NULL, at REAL NOT NULL,
    total TEXT NOT NULL, used TEXT NOT NULL, free TEXT NOT NULL, PRIMARY KEY(cluster, pool))"""
_quota_slots = threading.BoundedSemaphore(8)
_quota_lock = threading.Lock()
_quota_jobs = {}
_quota_retry_at = {}
TICK_S = 300
KEEP_SCANS = 60
_SHA = re.compile(r"[a-f0-9]{64}")
_POOL_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,47}")
_SCANNER = Path(__file__).with_name("storage_scan.py")

_lock = threading.RLock()
RECLAIM_SECONDS = 5 * 3600  # past the `timeout 4h` of the remote removal, which then runs on no login node
_stop = threading.Event()
_thread: threading.Thread | None = None
transport_factory = None


def _absolute(value, label):
    if not isinstance(value, str) or not re.fullmatch(r"(?:/[A-Za-z0-9_.-]+)+", value) or ".." in value.split("/"):
        raise ValueError(f"{label} must be an absolute path without whitespace or parent traversal")
    if any(part in storage_scan.DENIED_PARTS for part in value.split("/")):
        raise ValueError(f"{label} must not lie in a credential folder")
    return value


def _approved_root(value, label):
    """An absolute root that the index may scan: deep enough, outside credential folders."""
    _absolute(value, label)
    problem = storage_scan.root_problem(value)
    if problem:
        raise ValueError(f"{label} {value} is {problem}")
    return value


def _within(path, base):
    base = base.rstrip("/")
    return path == base or path.startswith(base + "/")


def _int(value, key, low, high, label="storage_index"):
    if type(value) is not int or not low <= value <= high:
        raise ValueError(f"{label}.{key} must be an integer from {low} to {high}")
    return value


def _parse_pool(name, entry):
    label = f"storage_index.pools.{name}"
    if not isinstance(name, str) or not _POOL_NAME.fullmatch(name):
        raise ValueError("storage_index.pools names contain letters, digits, '.', '_', or '-'")
    if not isinstance(entry, dict) or entry.keys() - POOL_KEYS:
        raise ValueError(f"{label} accepts only: " + ", ".join(sorted(POOL_KEYS)))
    roots = entry.get("roots")
    if not isinstance(roots, list) or not roots:
        raise ValueError(f"{label}.roots must list at least one approved directory")
    roots = [_approved_root(root, f"{label}.roots") for root in roots]
    if len(set(roots)) != len(roots):
        raise ValueError(f"{label}.roots repeats a directory")
    pool = {"roots": roots, "kind": entry.get("kind", "shared")}
    if pool["kind"] not in KINDS:
        raise ValueError(f"{label}.kind must be one of: " + ", ".join(KINDS))
    quota = entry.get("quota_path", "")
    if quota:
        _absolute(quota, f"{label}.quota_path")
        if not all(_within(root, quota) for root in roots):
            raise ValueError(f"{label}.quota_path must be at or above every root, so one reading covers the pool")
    pool["quota_path"] = quota or ""
    remote = entry.get("remote_root", "")
    if remote:
        _absolute(remote, f"{label}.remote_root")
        if not any(_within(remote, root) for root in roots):
            raise ValueError(f"{label}.remote_root must lie inside one of the pool's approved roots")
    pool["remote_root"] = remote.rstrip("/") if remote else ""
    for key, high in (("headroom_bytes", 1 << 60), ("growth_limit_bytes", 1 << 60)):
        if entry.get(key) is not None:
            pool[key] = _int(entry[key], key, 0, high, label)
    return pool


def _check_pools(pools):
    seen_roots, seen_quota, seen_remote = [], {}, {}
    for name, pool in pools.items():
        for root in pool["roots"]:
            clash = next((other for other in seen_roots if _within(root, other[1]) or _within(other[1], root)), None)
            if clash:
                raise ValueError(f"storage_index.pools: roots of {name} and {clash[0]} overlap ({root}, {clash[1]}); "
                                 "one directory belongs to one quota pool")
            seen_roots.append((name, root))
        for key, seen in (("quota_path", seen_quota), ("remote_root", seen_remote)):
            if pool[key] and seen.setdefault(pool[key], name) != name:
                raise ValueError(f"storage_index.pools: {name} and {seen[pool[key]]} share {key} {pool[key]}; "
                                 "use one pool per quota")


def parse(raw) -> dict:
    """Validate the `storage_index` backend setting; return it with defaults."""
    if raw in (None, {}):
        return copy.deepcopy(DEFAULTS)
    if not isinstance(raw, dict) or raw.keys() - DEFAULTS.keys():
        raise ValueError("storage_index accepts only: " + ", ".join(sorted(DEFAULTS)))
    value = {**copy.deepcopy(DEFAULTS), **copy.deepcopy(raw)}
    if not isinstance(value["roots"], list):
        raise ValueError("storage_index.roots must be a list of owned directories")
    value["roots"] = [_approved_root(root, "storage_index.roots") for root in value["roots"]]
    if value["quota_path"]:
        _absolute(value["quota_path"], "storage_index.quota_path")
    for key, low, high in (("headroom_bytes", 0, 1 << 60), ("growth_limit_bytes", 0, 1 << 60), ("scan_hours", 1, 24 * 30),
                           ("depth", 1, 6), ("threads", 1, 64), ("reclaim_grace_hours", 0, 24 * 90)):
        _int(value[key], key, low, high)
    for key in ("auto_reclaim", "managed_storage"):
        if type(value[key]) is not bool:
            raise ValueError(f"storage_index.{key} must be boolean")
    if value["managed_storage"] and value["auto_reclaim"]:
        raise ValueError("storage_index.auto_reclaim must stay off while managed_storage is on; "
                         "reclaim runs only on an explicit request")
    if not isinstance(value["pools"], dict):
        raise ValueError("storage_index.pools maps a quota_pool name to its roots and quota")
    if value["pools"] and (value["roots"] or value["quota_path"]):
        raise ValueError("storage_index.pools replaces storage_index.roots and quota_path; do not set both")
    value["pools"] = {name: _parse_pool(name, entry) for name, entry in value["pools"].items()}
    _check_pools(value["pools"])
    if not isinstance(value["classes"], dict) or any(c not in CLASSES[1:] for c in value["classes"].values()):
        raise ValueError("storage_index.classes maps an absolute path or glob to one of: " + ", ".join(CLASSES[1:]))
    for pattern in value["classes"]:
        if not isinstance(pattern, str) or not pattern.startswith("/"):
            raise ValueError("storage_index.classes keys must be absolute paths or globs")
    return value


def _config():
    from controller import campaigns
    backend = campaigns.settings()
    return backend, parse(backend.get("storage_index"))


def _managed(backend, cfg) -> bool:
    return bool(cfg.get("managed_storage") or backend.get("managed_storage"))


def _pools(backend, cfg) -> dict:
    """The configured quota pools in order, each fully resolved. Legacy roots form one pool, `pi`."""
    def build(name, entry, remote):
        return {"name": name, "title": "PI work" if name == LEGACY_POOL else name, "kind": entry.get("kind", "shared"),
                "roots": list(entry["roots"]), "quota_path": entry.get("quota_path", ""), "remote_root": remote,
                "headroom_bytes": entry.get("headroom_bytes", cfg["headroom_bytes"]),
                "growth_limit_bytes": entry.get("growth_limit_bytes", cfg["growth_limit_bytes"])}

    backend_root = (backend.get("remote_root") or "").rstrip("/")
    if cfg["pools"]:
        claimed = {entry["remote_root"] for entry in cfg["pools"].values() if entry["remote_root"]}
        out = {}
        for name, entry in cfg["pools"].items():
            remote = entry["remote_root"]
            if not remote and backend_root and backend_root not in claimed and any(_within(backend_root, r) for r in entry["roots"]):
                remote = backend_root
                claimed.add(backend_root)
            out[name] = build(name, entry, remote)
        if backend.get("automatic_scratch"):
            scratch = backend["managed_storage"]["scratch"]["quota_pool"]
            if scratch in out:
                persistent = {name: pool for name, pool in out.items() if name != scratch}
                out[scratch]["index_dir"] = _scan_index_dir(persistent)
        return out
    if cfg["roots"]:
        return {LEGACY_POOL: build(LEGACY_POOL, {"roots": cfg["roots"], "quota_path": cfg["quota_path"]}, backend_root)}
    return {}


def _pool_of(path, roots_by_pool):
    """The pool whose approved root holds `path`, or None."""
    best, owner = -1, None
    for name, roots in roots_by_pool.items():
        for root in roots:
            if _within(path, root) and len(root) > best:
                best, owner = len(root), name
    return owner


def _roots_by_pool(pools) -> dict:
    return {name: pool["roots"] for name, pool in pools.items()}


def _index_dir(pool) -> str:
    """Where one pool keeps scan files and reclaim logs: inside its approved root."""
    if "index_dir" in pool:
        return pool["index_dir"]
    if pool["remote_root"] and any(_within(pool["remote_root"], root) for root in pool["roots"]):
        return pool["remote_root"].rstrip("/") + "/storage-index"
    return pool["roots"][0].rstrip("/") + "/.storage-index"


def _scan_index_dir(pools) -> str:
    holder = next((p for p in pools.values() if p["remote_root"]), next(iter(pools.values())))
    return _index_dir(holder)


_PREPARE_INDEX = """\
python3 -I -B -S - "$I" <<'HPC_PREPARE_INDEX'
import os, sys
flags = os.O_PATH | os.O_DIRECTORY | os.O_NOFOLLOW
parent = os.open("/", flags)
parts = sys.argv[1].split("/")[1:]
for position, name in enumerate(parts):
    if position == len(parts) - 1:
        try:
            os.mkdir(name, 0o700, dir_fd=parent)
        except FileExistsError:
            pass
    child = os.open(name, flags, dir_fd=parent)
    os.close(parent)
    parent = child
info = os.fstat(parent)
if info.st_uid != os.getuid() or info.st_mode & 0o022:
    sys.exit("unsafe index directory")
HPC_PREPARE_INDEX"""


def _transport(backend):
    if transport_factory is not None:
        return transport_factory()
    from controller.cluster_access import Ssh
    return Ssh(backend["ssh_host"], backend.get("ssh_identity", ""))


_NEW_COLUMNS = (("scans", "pools", "TEXT"), ("scans", "index_dir", "TEXT"), ("scans", "excluded", "INTEGER"),
                ("items", "pool", f"TEXT DEFAULT '{LEGACY_POOL}'"), ("largest", "pool", f"TEXT DEFAULT '{LEGACY_POOL}'"),
                ("reclaims", "pool", f"TEXT DEFAULT '{LEGACY_POOL}'"))


def _db() -> sqlite3.Connection:
    path = paths.controller_dir() / "storage-index.db"
    path.parent.mkdir(parents=True, exist_ok=True)
    con = sqlite3.connect(path, timeout=30)
    con.execute("PRAGMA journal_mode=WAL")
    con.executescript("""
        CREATE TABLE IF NOT EXISTS scans(id TEXT PRIMARY KEY, started_at REAL, finished_at REAL, status TEXT NOT NULL,
            seconds REAL, roots TEXT, dirs INTEGER, files INTEGER, errors INTEGER, allocated INTEGER, error TEXT);
        CREATE TABLE IF NOT EXISTS items(scan_id TEXT, path TEXT, allocated INTEGER, apparent INTEGER, files INTEGER,
            dirs INTEGER, newest_mtime INTEGER, PRIMARY KEY(scan_id, path));
        CREATE TABLE IF NOT EXISTS largest(scan_id TEXT, path TEXT, allocated INTEGER, mtime INTEGER);
        CREATE TABLE IF NOT EXISTS pool_quota(pool TEXT NOT NULL, at REAL NOT NULL, path TEXT, total INTEGER, used INTEGER,
            free INTEGER, PRIMARY KEY(pool, at));
        CREATE TABLE IF NOT EXISTS reclaims(id TEXT PRIMARY KEY, started_at REAL, finished_at REAL, status TEXT,
            count INTEGER, bytes INTEGER, removed INTEGER, error TEXT);
    """)
    con.execute(_QUOTA_TABLE)
    with _lock:  # two threads must not both add a column
        for table, column, ddl in _NEW_COLUMNS:
            if column not in {row[1] for row in con.execute(f"PRAGMA table_info({table})")}:
                con.execute(f"ALTER TABLE {table} ADD COLUMN {column} {ddl}")
        if con.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='quota'").fetchone():
            with con:
                con.execute(f"INSERT OR IGNORE INTO pool_quota SELECT '{LEGACY_POOL}', at, path, total, used, free FROM quota")
                con.execute("DROP TABLE quota")
    return con


def _scan_pools(scan) -> dict:
    """The pool-to-roots map a scan was started with; a scan from before pools used the one `pi` pool."""
    if scan.get("pools"):
        return json.loads(scan["pools"])
    return {LEGACY_POOL: json.loads(scan.get("roots") or "[]")}


def _mapping_for_scan(con, scan_id, report) -> dict:
    row = con.execute("SELECT pools FROM scans WHERE id=?", (scan_id,)).fetchone()
    if row and row[0]:
        return json.loads(row[0])
    try:
        backend, cfg = _config()
        pools = _pools(backend, cfg)
    except Exception:
        pools = {}
    return _roots_by_pool(pools) if pools else {LEGACY_POOL: list(report.get("roots", []))}


def ingest(scan_id: str, report: dict, pools: dict | None = None) -> dict:
    """Store one scanner report. Rows outside the approved roots, in a credential folder, or of a credential file are dropped."""
    with _lock, _db() as con:
        mapping = pools or _mapping_for_scan(con, scan_id, report)
        kept, dropped = [], 0
        for row in report["rows"]:
            owner = _pool_of(row["path"], mapping)
            if owner is None or storage_scan.denied_path(row["path"]):
                dropped += 1
                continue
            kept.append((owner, row))
        big = [(_pool_of(f["path"], mapping), f) for f in report.get("largest_files", []) if not storage_scan.denied_path(f["path"])]
        files = sum(r["files"] for _, r in kept)
        allocated = sum(r["allocated"] for _, r in kept)
        rejected = report.get("rejected_roots") or []
        note = (f"The scanner rejected {len(rejected)} configured root(s) as unsafe: "
                + "; ".join(f"{r['root']} ({r['reason']})" for r in rejected[:5]) + ".") if rejected else None
        con.execute("DELETE FROM items WHERE scan_id=?", (scan_id,))
        con.execute("DELETE FROM largest WHERE scan_id=?", (scan_id,))
        con.executemany("INSERT INTO items(scan_id, path, allocated, apparent, files, dirs, newest_mtime, pool) VALUES(?,?,?,?,?,?,?,?)", [
            (scan_id, r["path"], r["allocated"], r["apparent"], r["files"], r["dirs"], r["newest_mtime"], owner) for owner, r in kept])
        con.executemany("INSERT INTO largest(scan_id, path, allocated, mtime, pool) VALUES(?,?,?,?,?)", [
            (scan_id, f["path"], f["allocated"], f["mtime"], owner) for owner, f in big if owner])
        con.execute("""INSERT INTO scans(id, started_at, finished_at, status, seconds, roots, dirs, files, errors, allocated, pools, excluded, error)
                       VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT(id) DO UPDATE SET finished_at=excluded.finished_at,
                       status=excluded.status, seconds=excluded.seconds, roots=excluded.roots, dirs=excluded.dirs,
                       files=excluded.files, errors=excluded.errors, allocated=excluded.allocated, excluded=excluded.excluded,
                       error=excluded.error, pools=COALESCE(scans.pools, excluded.pools)""",
                    (scan_id, report["started"], report["started"] + report["seconds"], "finished", report["seconds"],
                     json.dumps(report["roots"]), report["dirs"], files, report["errors"], allocated, json.dumps(mapping),
                     report.get("excluded", 0), note))
        old = [row[0] for row in con.execute(
            "SELECT id FROM scans WHERE status='finished' ORDER BY finished_at DESC LIMIT -1 OFFSET ?", (KEEP_SCANS,))]
        for identity in old:
            for table, column in (("items", "scan_id"), ("largest", "scan_id"), ("scans", "id")):
                con.execute(f"DELETE FROM {table} WHERE {column}=?", (identity,))
    return {"id": scan_id, "allocated": allocated, "files": files, "dirs": report["dirs"], "seconds": report["seconds"],
            "excluded": report.get("excluded", 0), "dropped": dropped}


def _previous(con, latest):
    """The scan to compare with: about a week older, else the one before."""
    week = _finished(con, before=latest["finished_at"] - 6 * 86400)
    return week or _finished(con, before=latest["finished_at"] - 1)


def _latest_quota(con, pool):
    row = con.execute("SELECT at, path, total, used, free FROM pool_quota WHERE pool=? ORDER BY at DESC LIMIT 1", (pool,)).fetchone()
    return dict(zip(("at", "path", "total", "used", "free"), row)) if row else None


def remember_quota(location, values):
    """Keep the latest placement reading even when the cluster login closes."""
    at = time.time()
    reading = dict(zip(("total", "used", "free"), values), at=at)
    try:
        database = paths.controller_dir() / "storage-index.db"
        database.parent.mkdir(parents=True, exist_ok=True)
        with closing(sqlite3.connect(database, timeout=0)) as con, con:
            con.execute(_QUOTA_TABLE)
            con.execute("""INSERT INTO quota_readings VALUES(?, ?, ?, ?, ?, ?, ?)
                           ON CONFLICT(cluster, pool) DO UPDATE SET anchor=excluded.anchor, at=excluded.at,
                           total=excluded.total, used=excluded.used, free=excluded.free
                           WHERE excluded.at >= quota_readings.at""",
                        (clusters.current() or "", location["quota_pool"], location["quota_anchor"], at, *map(str, values)))
    except (OSError, sqlite3.Error):
        pass  # A report cache failure must not change a placement decision.
    return reading


def _quota_members(backend, pools):
    from controller import campaigns
    group = {name: {None: (backend, None, None)} for name in pools}
    missing, unavailable = [], []
    for lane in (None, *clusters.others()):
        with clusters.lane(lane):
            try:
                settings = campaigns.settings() if lane else backend
                managed = settings.get("managed_storage") or {}
                if lane:
                    managed = managed_storage.parse(managed)
                locations = [(managed[role], role) for role in ("scratch", "home", "pi") if "quota_pool" in managed.get(role, {})]
                locations += [(location, "location") for location in settings.get("storage_locations", [])]
                configured = [(loc["quota_pool"], loc, kind) for loc, kind in locations]
                host = settings["ssh_host"]
            except Exception:
                if lane is None:
                    raise
                unavailable.append(lane)
                continue
        if not locations and (lane or not pools):
            missing.append(host)
        for name, location, kind in configured:
            members = group.setdefault(name, {})
            if lane not in members or (members[lane][1] is None and not pools[name]["quota_path"]):
                members[lane] = settings, location, kind
    return group, missing, unavailable


def _refresh_quota(root, members, stale, deadline):
    from controller import campaigns
    closed, unavailable, reading = [], False, None
    for lane, (settings, location, kind) in members.items():
        key = root, lane
        with _quota_lock:
            retry_at = _quota_retry_at.get(key, 0)
        if retry_at > time.monotonic():
            unavailable = True
            continue
        with clusters.lane(lane):
            try:
                if settings.get("manual_login") and cluster_access.login_closed():
                    closed.append(settings["ssh_host"])
                    continue
                if not stale or location is None or reading is not None:
                    continue
                if time.monotonic() >= deadline:
                    unavailable = True
                    continue
                command = campaigns.slurm_adapter(live=settings).command
                values = managed_storage._quota(command, location, kind)
                if values:
                    reading = remember_quota(location, values)
                    continue
            except cluster_access.LoginClosed:
                closed.append(settings["ssh_host"])
                continue
            except Exception:
                pass  # A settings or transport error belongs to the cluster being probed.
        with _quota_lock:
            _quota_retry_at[key] = time.monotonic() + QUOTA_RETRY_S
        unavailable = True
    return reading, closed, "Quota refresh unavailable." if unavailable else None


def _schedule_quota(root, name, members, stale, deadline):
    if not any(settings.get("manual_login") or (stale and location is not None)
               for settings, location, _ in members.values()):
        return None, False
    key = root, name
    with _quota_lock:
        job = _quota_jobs.get(key)
        if job and not job.done():
            return job, False
        job = Future()
        if not _quota_slots.acquire(blocking=False):
            job.set_result((None, [], "Quota refresh busy."))
            return job, False
        _quota_jobs[key] = job

        def run():
            try:
                job.set_result(_refresh_quota(root, members, stale, deadline))
            except BaseException as exc:
                job.set_exception(exc)
            finally:
                _quota_slots.release()

        try:
            threading.Thread(target=run, name="quota", daemon=True).start()
        except RuntimeError:
            _quota_slots.release()
            job.set_result((None, [], "Quota refresh unavailable."))
            return job, False
    return job, True


def _quota_report(name, members, reading, reserved, job, started, now):
    hosts = [settings["ssh_host"] for settings, _, _ in members.values()]
    fresh, closed, problem = None, [], None
    if job:
        if job.done():
            try:
                fresh, closed, problem = job.result()
            except Exception:
                with _quota_lock:
                    for lane in members:
                        _quota_retry_at[paths.controller_dir(), lane] = time.monotonic() + QUOTA_RETRY_S
                problem = "Quota refresh unavailable."
        else:
            problem = "Quota refresh timed out." if started else "Quota refresh still running."
            closed = [settings["ssh_host"] for settings, _, _ in members.values()
                      if settings.get("manual_login") and cluster_access.known_closed(settings["ssh_host"])]
    reading = fresh or reading
    stale = not reading or now - reading["at"] >= QUOTA_EVERY_S
    note = [problem] if problem else []
    if closed:
        note.append("Manual login closed for " + ", ".join(closed) + ".")
    if reading is None:
        note.append("No quota measurement available.")
    elif stale or (problem and not fresh) or (closed and len(closed) == len(hosts)):
        note.append("Showing the last known quota measurement.")
    free = max(0, reading["free"] - reserved) if reading else None
    report = {"clusters": hosts, "at": reading and reading["at"], "total": reading and reading["total"],
              "used": reading and reading["used"], "reserved": reserved, "free": free}
    if note:
        report["note"] = " ".join(note)
    prefix = f"{name} ({', '.join(hosts)})"
    if reading:
        at = time.strftime("%Y-%m-%d %H:%M:%S UTC", time.gmtime(reading["at"]))
        summary = f"{prefix}: {_gib(report['used'])} used of {_gib(report['total'])}, {_gib(reserved)} reserved, {_gib(free)} free before headroom [{at}]"
    else:
        summary = f"{prefix}: quota unknown, {_gib(reserved)} reserved."
    report["summary"] = [" ".join([summary, *note])]
    return report


_SCAN_KEYS = ("id", "finished_at", "seconds", "dirs", "files", "errors", "allocated", "roots", "pools", "error", "excluded")


def _finished(con, before=None):
    query = f"SELECT {', '.join(_SCAN_KEYS)} FROM scans WHERE status='finished'"
    args = ()
    if before is not None:
        query += " AND finished_at <= ?"
        args = (before,)
    row = con.execute(query + " ORDER BY finished_at DESC LIMIT 1", args).fetchone()
    return dict(zip(_SCAN_KEYS, row)) if row else None


def _read_one_quota(backend, pool) -> dict:
    path = pool["quota_path"]
    if re.match(r"^/scratch[0-9]*/", path):
        from controller.storage_placement import quota_probe
        command = quota_probe(path, path, "scratch")
    else:
        command = "df -B1 --output=size,used,avail " + shlex.quote(path) + " | tail -n 1"
    result = _transport(backend).run(command, timeout=60)
    words = result.stdout.split()
    if result.returncode or len(words) != 3 or not all(w.isdigit() for w in words):
        raise RuntimeError(f"quota reading failed for pool {pool['name']}: " + (result.stderr or result.stdout)[-500:])
    total, used, free = map(int, words)
    reading = {"at": time.time(), "pool": pool["name"], "path": pool["quota_path"], "total": total, "used": used, "free": free}
    with _lock, _db() as con:
        con.execute("INSERT OR REPLACE INTO pool_quota VALUES(:pool, :at, :path, :total, :used, :free)", reading)
        con.execute("DELETE FROM pool_quota WHERE pool=? AND at < ?", (pool["name"], time.time() - 90 * 86400))
    return reading


def read_quotas(names=None) -> dict:
    """Read each pool's quota on its own. One failing pool does not hide the others; the first failure is raised after all were tried."""
    backend, cfg = _config()
    pools = _pools(backend, cfg)
    readings, failure = {}, None
    for name, pool in pools.items():
        if (names is not None and name not in names) or not pool["quota_path"]:
            continue
        try:
            readings[name] = _read_one_quota(backend, pool)
        except RuntimeError as exc:
            failure = failure or exc
    if failure:
        failure.readings = readings
        raise failure
    return readings


def _running_scan(con):
    row = con.execute("SELECT id, started_at, index_dir FROM scans WHERE status='running' ORDER BY started_at DESC LIMIT 1").fetchone()
    return {"id": row[0], "started_at": row[1], "index_dir": row[2]} if row else None


def busy():
    with _lock, _db() as con:
        return bool(_running_scan(con) or con.execute("SELECT 1 FROM reclaims WHERE status='running'").fetchone())


def start_scan(reason="manual") -> dict:
    with _lock:
        return _start_scan(reason)


def _start_scan(reason) -> dict:
    """Start one detached scan of every pool's approved roots, unless one runs."""
    backend, cfg = _config()
    pools = _pools(backend, cfg)
    if not pools:
        raise ValueError("configure storage_index.pools (the approved quota pools) before scanning")
    with _lock:
        with _db() as con:
            running = _running_scan(con)
        if running:
            return {"started": False, "running": {k: running[k] for k in ("id", "started_at")}}
        roots = list(dict.fromkeys(root for pool in pools.values() for root in pool["roots"]))
        for root in roots:
            problem = storage_scan.root_problem(root)
            if problem:
                raise ValueError(f"root {root} is {problem}")
        index = _scan_index_dir(pools)
        scan_id = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
        q = shlex.quote
        script = "\n".join([
            "set -e", "umask 077", f"I={q(index)}", _PREPARE_INDEX,
            'if test -f "$I/scan.pid" && kill -0 "$(cat "$I/scan.pid")" 2>/dev/null; then echo "HPC_SCAN_RUNNING $(cat "$I/scan.id")"; exit 0; fi',
            "cat > \"$I/storage_scan.py\" <<'HPC_SCAN_EOF'", _SCANNER.read_text().rstrip("\n"), "HPC_SCAN_EOF",
            f"ID={q(scan_id)}",
            "nohup setsid nice -n 10 timeout 4h python3 -I \"$I/storage_scan.py\" \"$I/scan-$ID.json.gz\" "
            + f"{cfg['depth']} {cfg['threads']} " + " ".join(q(root) for root in roots)
            + ' > "$I/scan-$ID.log" 2>&1 < /dev/null &',
            'echo $! > "$I/scan.pid"', 'echo "$ID" > "$I/scan.id"',
            'ls -1t "$I"/scan-*.json.gz 2>/dev/null | tail -n +4 | xargs -r rm -f --',
            'ls -1t "$I"/scan-*.log 2>/dev/null | tail -n +4 | xargs -r rm -f --',
            'echo "HPC_SCAN_STARTED $ID"',
        ])
        result = _transport(backend).run_script(script, timeout=120)
        words = result.stdout.split()
        if result.returncode or len(words) < 2 or words[-2] not in ("HPC_SCAN_STARTED", "HPC_SCAN_RUNNING"):
            raise RuntimeError("scan start failed: " + (result.stderr or result.stdout)[-1000:])
        scan_id = words[-1]
        with _db() as con:
            con.execute("INSERT OR IGNORE INTO scans(id, started_at, status, roots, pools, index_dir) VALUES(?,?,?,?,?,?)",
                        (scan_id, time.time(), "running", json.dumps(roots), json.dumps(_roots_by_pool(pools)), index))
        events.record("storage-scan", f"started storage scan {scan_id} of {len(pools)} pool(s) ({reason})")
        return {"started": words[-2] == "HPC_SCAN_STARTED", "running": {"id": scan_id}}


def poll_scan() -> dict | None:
    """Ingest a finished scan. Returns the scan row when it finished or failed."""
    backend, cfg = _config()
    with _lock:
        with _db() as con:
            running = _running_scan(con)
        if not running:
            return None
        pools = _pools(backend, cfg)
        index = running["index_dir"] or (_scan_index_dir(pools) if pools else "")
        if not index or index not in {_index_dir(p) for p in pools.values()}:
            return None
        q = shlex.quote
        out = f"{index}/scan-{running['id']}.json.gz"
        transport = _transport(backend)
        result = transport.run(
            f"I={q(index)}; ID={q(running['id'])}; if test -f {q(out)}; then echo HPC_SCAN_DONE; "
            'elif test "$(cat "$I/scan.id" 2>/dev/null)" = "$ID" && kill -0 "$(cat "$I/scan.pid" 2>/dev/null)" 2>/dev/null; '
            f'then echo HPC_SCAN_RUNNING; elif test -f {q(out)}; then echo HPC_SCAN_DONE; else echo HPC_SCAN_GONE; tail -c 1500 "$I/scan-$ID.log" 2>/dev/null; fi', timeout=60)
        state = result.stdout.split("\n", 1)[0].strip()
        if state == "HPC_SCAN_RUNNING" or result.returncode:
            return None
        if state == "HPC_SCAN_GONE":
            with _db() as con:
                con.execute("UPDATE scans SET status='failed', finished_at=?, error=? WHERE id=?",
                            (time.time(), result.stdout[-1500:], running["id"]))
            events.record("storage-scan", f"storage scan {running['id']} stopped without a result", ok=False)
            return {"id": running["id"], "status": "failed"}
        with tempfile.TemporaryDirectory() as folder:
            pulled = transport.transfer(folder + "/", out, pull=True)
            if pulled.returncode:
                raise RuntimeError("scan pull failed: " + pulled.stderr[-500:])
            with gzip.open(Path(folder) / Path(out).name, "rt") as handle:
                report = json.load(handle)
        row = ingest(running["id"], report)
        events.record("storage-scan", f"storage scan {running['id']}: {row['allocated'] / GIB:.1f} GiB in "
                                      f"{row['files']} files, {row['seconds']:.0f} s")
        return {**row, "status": "finished"}


def _references():
    from controller import campaign_store
    return campaign_store.storage_references()


def _cache_of(name, pool, managed) -> str:
    """The pool's source cache, which must lie inside an approved root of that pool."""
    if not pool["remote_root"]:
        raise ValueError(f"pool {name} has no remote_root, so it has no source cache to reclaim")
    cache = pool["remote_root"].rstrip("/") + "/source-cache"
    if not any(_within(cache, root) for root in pool["roots"]) or storage_scan.denied_path(cache):
        raise ValueError(f"source cache {cache} is outside the approved roots of pool {name}; reclaim refuses it")
    if managed:
        with _db() as con:
            latest = _finished(con)
        if not latest or name not in _scan_pools(latest):
            raise ValueError(f"managed storage reclaims only indexed caches: pool {name} has no finished scan yet")
    return cache


def _plan_pool(name, pool, transport, pinned, cfg, managed) -> dict:
    cache = _cache_of(name, pool, managed)
    q = shlex.quote
    grace_minutes = cfg["reclaim_grace_hours"] * 60
    age_filter = f"-mmin +{grace_minutes} " if grace_minutes else ""
    guard = f"if test -L {q(cache)}; then echo 'source cache is a symlink' >&2; exit 4; fi; "
    guard += f'if test -d {q(cache)} && test "$(cd {q(cache)} && pwd -P)" != {q(cache)}; then echo \'source cache path crosses a link\' >&2; exit 4; fi; '
    listing = transport.run(
        guard + f"cd {q(cache)} 2>/dev/null || exit 0; LC_ALL=C find . -mindepth 1 -maxdepth 1 -type d -regextype posix-extended "
        f"-regex './[a-f0-9]{{64}}' -uid \"$(id -u)\" {age_filter}-printf '%f %i:%T@\\n'", timeout=300)
    if listing.returncode:
        raise RuntimeError(f"snapshot listing failed for pool {name}: " + listing.stderr[-500:])
    versions = {}
    for line in listing.stdout.splitlines():
        digest, _, version = line.partition(" ")
        if _SHA.fullmatch(digest) and digest not in pinned and re.fullmatch(r"[0-9]+:-?[0-9]+[.][0-9]+", version):
            versions[digest] = version
    candidates = sorted(versions)
    sizes = _snapshot_sizes(cache, name)
    known = [sizes.get(d) for d in candidates]
    return {"pool": name, "cache": cache, "count": len(candidates), "bytes": sum(s for s in known if s),
            "unsized": sum(1 for s in known if s is None), "kept_count": len(pinned),
            "grace_hours": cfg["reclaim_grace_hours"], "snapshots": candidates[:50], "_versions": versions, "applied": False}


_WORKER = "\n".join([
    'd="$1"',
    'case "$d" in *[!a-f0-9]*|"") echo "refused $d"; exit 0;; esac',
    'test "${#d}" -eq 64 || { echo "refused $d"; exit 0; }',
    'if test -L "$C"; then echo "refused cache"; exit 1; fi',
    'cd "$C" || exit 1',
    'if test "$(pwd -P)" != "$C"; then echo "refused cache"; exit 1; fi',
    'test ! -L locks && mkdir -p locks && test ! -L "locks/$d.lock" || exit 1',
    'exec 9>>"locks/$d.lock" || exit 1', "flock 9 || exit 1",
    'marker="$d/.controller-source-manifest-sha256"',
    'if test -d "$d" && test -O "$d" && ! test -L "$d" && test -n "$2" && '
    'test "$(LC_ALL=C find "$d" -maxdepth 0 -printf \'%i:%T@\')" = "$2" && '
    '{ test "$M" = 0 || { test -f "$marker" && ! test -L "$marker" && test -O "$marker" && test "$(cat "$marker")" = "$d"; }; }; then',
    '  chmod -R u+w -- "$d" 2>/dev/null',
    '  if rm -rf -- "$d"; then echo "removed $d"; else echo "failed $d"; fi',
    'else echo "kept $d"; fi'])


def reclaim(apply=False, pool=None) -> dict:
    with _lock:
        return _reclaim(apply, pool)


def _reclaim(apply, pool) -> dict:
    """Plan, or with apply=True start, removal of unused controller source snapshots.

    Only source snapshots in a configured pool's own cache are eligible; a campaign result never is.
    With managed_storage the cache must also be indexed. Nothing here runs automatically under managed_storage."""
    backend, cfg = _config()
    pools = _pools(backend, cfg)
    if pool is not None and pool not in pools:
        raise ValueError(f"unknown storage pool {pool!r}; configured: " + ", ".join(pools))
    targets = {n: p for n, p in pools.items() if (pool is None or n == pool) and p["remote_root"]}
    if not targets:
        raise ValueError("reclaim needs the controller remote_root inside a configured pool")
    managed = _managed(backend, cfg)
    with _lock:
        transport = _transport(backend)
        _states, pinned = _references()
        plans = {n: _plan_pool(n, p, transport, pinned, cfg, managed) for n, p in targets.items()}
        result = _merge_plans(plans, pinned, cfg, pool, managed)
        if not apply or not any(p["count"] for p in plans.values()):
            return _public(result)
        _states, pinned = _references()
        started = {}
        for name, plan in plans.items():
            names = sorted(d for d in plan["_versions"] if d not in pinned)
            if not names or _reclaim_running(name):
                continue
            started[name] = _start_reclaim(name, targets[name], plan, names, transport, managed)
        if not started:
            return _public({**result, "summary": ["Nothing to remove now: every candidate is pinned or a reclaim already runs."]})
        for name, info in started.items():
            plan = plans[name]
            plan.update(applied=True, reclaim_id=info["id"], count=info["count"], bytes=info["bytes"])
        result = _merge_plans(plans, pinned, cfg, pool, managed)
        ids = {n: i["id"] for n, i in started.items()}
        result.update(applied=True, reclaim_id=next(iter(ids.values())), reclaim_ids=ids,
                      summary=[f"Started reclamation checks for {sum(i['count'] for i in started.values())} snapshots on the cluster "
                               f"({', '.join(ids.values())}); status shows when it ends."])
        return _public(result)


def _reclaim_running(pool) -> bool:
    with _db() as con:
        return bool(con.execute("SELECT 1 FROM reclaims WHERE status='running' AND pool=?", (pool,)).fetchone())


def _public(result):
    result["pools"] = {n: {k: v for k, v in p.items() if k != "_versions"} for n, p in result["pools"].items()}
    return result


def _merge_plans(plans, pinned, cfg, pool, managed) -> dict:
    single = len(plans) == 1
    only = next(iter(plans.values()))
    snapshots = (list(only["snapshots"]) if single else
                 [f"{n}/{d}" for n, p in plans.items() for d in p["snapshots"]][:50])
    count, size = sum(p["count"] for p in plans.values()), sum(p["bytes"] for p in plans.values())
    merged = {"pool": pool, "managed_storage": managed, "pools": plans, "count": count, "bytes": size,
              "unsized": sum(p["unsized"] for p in plans.values()), "kept_for_unfinished_campaigns": sorted(pinned),
              "grace_hours": cfg["reclaim_grace_hours"], "snapshots": snapshots,
              "applied": any(p["applied"] for p in plans.values())}
    if single:
        merged["cache"] = only["cache"]
    else:
        merged["caches"] = {n: p["cache"] for n, p in plans.items()}
    age = f" older than {cfg['reclaim_grace_hours']} h" if cfg["reclaim_grace_hours"] else ""
    lines = [f"{p['count']} unused source snapshots{age} in pool {n}, "
             f"{_gib(p['bytes'])} by the latest index." for n, p in plans.items()]
    if single:
        lines = [f"{count} unused source snapshots{age}, "
                 f"{_gib(size)} by the latest index. Unfinished campaigns still use {len(pinned)} snapshots."]
    else:
        lines.append(f"Kept: {len(pinned)} used by unfinished campaigns.")
    lines.append("Remove them with unity_storage action reclaim apply=true (hpc-storage reclaim --apply)"
                 + ("; add --pool NAME for one pool." if not single else "."))
    merged["summary"] = lines
    return merged


def _start_reclaim(name, pool, plan, names, transport, managed) -> dict:
    q = shlex.quote
    cache = plan["cache"]
    index = _index_dir(pool)
    reclaim_id = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime()) + "-" + name
    entries = [f"{digest} {plan['_versions'][digest]}" for digest in names]
    script = "\n".join([
        "set -e", "umask 077", f"I={q(index)}", f"ID={q(reclaim_id)}", _PREPARE_INDEX,
        "cat > \"$I/reclaim-$ID.list\" <<'HPC_LIST_EOF'", *entries, "HPC_LIST_EOF",
        "cat > \"$I/reclaim-$ID.sh\" <<'HPC_WORKER_EOF'", _WORKER, "HPC_WORKER_EOF",
        f"export C={q(cache)} M={int(managed)}",
        "nohup setsid nice -n 10 timeout 4h bash -c 'xargs -a \"$1\" -P 8 -n 2 bash \"$2\"; echo HPC_RECLAIM_DONE' _ "
        '"$I/reclaim-$ID.list" "$I/reclaim-$ID.sh" > "$I/reclaim-$ID.log" 2>&1 < /dev/null &',
        'echo "HPC_RECLAIM_STARTED $ID"',
    ])
    result = transport.run_script(script, timeout=120)
    if result.returncode or "HPC_RECLAIM_STARTED" not in result.stdout:
        raise RuntimeError(f"reclaim start failed for pool {name}: " + (result.stderr or result.stdout)[-1000:])
    sizes = _snapshot_sizes(cache, name)
    size = sum(sizes.get(d, 0) for d in names)
    with _db() as con:
        con.execute("INSERT INTO reclaims(id, started_at, status, count, bytes, pool) VALUES(?,?,?,?,?,?)",
                    (reclaim_id, time.time(), "running", len(names), size, name))
    events.record("storage-reclaim", f"started removal of {len(names)} unused source snapshots in pool {name} ({size / GIB:.1f} GiB)")
    return {"id": reclaim_id, "count": len(names), "bytes": size}


def _reclaimed(pool, reclaim_id, backend):
    """How many snapshots a finished removal took away, or None while its end is not proved."""
    if not pool:
        return None
    log = shlex.quote(f"{_index_dir(pool)}/reclaim-{reclaim_id}.log")
    result = _transport(backend).run(f"tail -n 1 {log}; grep -c '^removed ' {log}", timeout=60)
    lines = result.stdout.split("\n")
    if result.returncode not in (0, 1) or len(lines) < 2 or lines[0].strip() != "HPC_RECLAIM_DONE":
        return None
    return int(lines[1]) if lines[1].strip().isdigit() else 0


def poll_reclaim() -> dict | None:
    backend, cfg = _config()
    pools = _pools(backend, cfg)
    done = []
    with _lock:
        with _db() as con:
            running = con.execute("SELECT id, pool, started_at FROM reclaims WHERE status='running' ORDER BY started_at").fetchall()
        for reclaim_id, name, started_at in running:
            removed = _reclaimed(pools.get(name), reclaim_id, backend)
            if removed is None:
                if time.time() - started_at > RECLAIM_SECONDS:
                    with _db() as con:
                        con.execute("UPDATE reclaims SET status='failed', finished_at=? WHERE id=?", (time.time(), reclaim_id))
                    events.record("storage-reclaim", f"removal in pool {name} stopped without a result", ok=False)
                continue
            with _db() as con:
                con.execute("UPDATE reclaims SET status='finished', finished_at=?, removed=? WHERE id=?", (time.time(), removed, reclaim_id))
            events.record("storage-reclaim", f"removed {removed} unused source snapshots in pool {name}")
            done.append({"id": reclaim_id, "pool": name, "removed": removed})
    if not done:
        return None
    return {"id": done[0]["id"], "removed": sum(d["removed"] for d in done), "reclaims": done}


def _snapshot_sizes(cache, pool=None) -> dict:
    with _db() as con:
        latest = _finished(con)
        if not latest:
            return {}
        prefix = cache.rstrip("/") + "/"
        query, args = "SELECT path, allocated FROM items WHERE scan_id=? AND path LIKE ?", [latest["id"], prefix + "%"]
        if pool:
            query, args = query + " AND pool=?", args + [pool]
        sizes = {}
        for path, allocated in con.execute(query, args):
            name = path[len(prefix):].split("/", 1)[0]
            if _SHA.fullmatch(name):
                sizes[name] = sizes.get(name, 0) + allocated
        return sizes


def classify(path: str, backend: dict, cfg: dict) -> str:
    remotes = [p["remote_root"] for p in _pools(backend, cfg).values() if p["remote_root"]]
    legacy = (backend.get("remote_root") or "").rstrip("/")
    if legacy and not cfg.get("pools"):
        remotes.append(legacy)
    managed = backend.get("managed_storage") or {}
    remotes += [managed[role]["path"] for role in ("home", "pi", "scratch") if role in managed]
    if any(_within(path, remote) and not _within(path, remote + "/projects") for remote in remotes):
        return "controller"
    if path.rstrip("/").endswith("/.storage-index"):
        return "controller"
    for pattern, kind in sorted(cfg["classes"].items(), key=lambda item: -len(item[0])):
        if path == pattern or path.startswith(pattern.rstrip("/") + "/") or fnmatch.fnmatchcase(path, pattern):
            return kind
    return "unclaimed"


def _subtree(rows: dict, roots: list[str], parent: str | None):
    """Sum index rows into the children of `parent`, or of each root when parent is None."""
    out = {}
    for path, row in rows.items():
        if parent is None:
            root = next((r for r in roots if path == r or path.startswith(r.rstrip("/") + "/")), None)
            if root is None:
                continue
            rest = path[len(root):].strip("/")
            key = root.rstrip("/") + "/" + rest.split("/", 1)[0] if rest else root
        else:
            if not path.startswith(parent.rstrip("/") + "/"):
                continue
            key = parent.rstrip("/") + "/" + path[len(parent.rstrip("/")) + 1:].split("/", 1)[0]
        total = out.setdefault(key, [0, 0, 0, 0])
        total[0] += row[0]
        total[1] += row[1]
        total[2] += row[2]
        total[3] = max(total[3], row[3])
    return out


def _rows(con, scan_id, pool):
    return {p: (a, f, d, m) for p, a, f, d, m in con.execute(
        "SELECT path, allocated, files, dirs, newest_mtime FROM items WHERE scan_id=? AND pool=?", (scan_id, pool))}


def _pool_total(con, scan_id, pool) -> int:
    return con.execute("SELECT COALESCE(SUM(allocated), 0) FROM items WHERE scan_id=? AND pool=?", (scan_id, pool)).fetchone()[0]


def _change(value, old, path, previous) -> dict:
    """Growth of one item against the previous scan; an item absent from it grew from zero."""
    if not previous:
        return {"growth": None}
    if path not in old:
        return {"growth": value[0], "change": "added"}
    return {"growth": value[0] - old[path][0]}


def _removed(current, old):
    """Items in the previous scan that the latest one no longer holds, largest first."""
    return sorted(((p, v) for p, v in old.items() if p not in current), key=lambda kv: -kv[1][0])


def _gib(value):
    return "–" if value is None else f"{value / GIB:,.1f} GiB"


def _day(stamp):
    return time.strftime("%Y-%m-%d", time.gmtime(stamp)) if stamp else "–"


def _pool_report(pool, *, backend, cfg, latest, previous, rows, old, quota, warnings, states, pinned, managed, now) -> dict:
    """One pool's report. It reads only that pool's rows and quota, so no pool's bytes enter another's."""
    name, title = pool["name"], pool["title"]
    out = {"pool": name, "title": title, "kind": pool["kind"], "roots": pool["roots"], "quota_path": pool["quota_path"] or None,
           "headroom_bytes": pool["headroom_bytes"], "warnings": warnings}
    if quota:
        out["quota"] = {**quota, "used_pct": round(100 * quota["used"] / quota["total"], 1) if quota["total"] else None,
                        "age_minutes": round((now - quota["at"]) / 60)}
    items = _subtree(rows, pool["roots"], None)
    before = _subtree(old, pool["roots"], None) if previous else {}
    owned = sum(v[0] for v in items.values())
    entries, classes = [], {}
    for item, v in sorted(items.items(), key=lambda kv: -kv[1][0]):
        kind = classify(item, backend, cfg)
        change = _change(v, before, item, previous)
        entries.append({"path": item, "class": kind, "allocated": v[0], "files": v[1], "dirs": v[2],
                        "newest_write": _day(v[3]), **change})
        bucket = classes.setdefault(kind, {"class": kind, "allocated": 0, "growth": 0 if previous else None, "items": 0})
        bucket["allocated"] += v[0]
        bucket["items"] += 1
        if previous:
            bucket["growth"] += change["growth"]
    removed = []
    for item, v in _removed(items, before):
        kind = classify(item, backend, cfg)
        removed.append({"path": item, "class": kind, "allocated": v[0]})
        bucket = classes.setdefault(kind, {"class": kind, "allocated": 0, "growth": 0, "items": 0})
        bucket["growth"] -= v[0]
    remote = pool["remote_root"]
    snapshots = _snapshot_sizes(remote + "/source-cache", name) if remote else {}
    unused = {d: s for d, s in snapshots.items() if d not in pinned}
    campaign_rows = _subtree(rows, pool["roots"], remote + "/campaigns") if remote else {}
    terminal = {p: v for p, v in campaign_rows.items() if states.get(p.rsplit("/", 1)[1]) in ("completed", "failed", "cancelled")}
    out.update({
        "scanned": True,
        "owned": {"allocated": owned, "scan_id": latest["id"]},
        "classes": sorted(classes.values(), key=lambda c: -c["allocated"]),
        "items": entries[:40],
        "removed": removed[:40],
        "growth_since": previous and previous["finished_at"],
        "removable": {"unused_source_snapshots": {"count": len(unused), "bytes": sum(unused.values()),
                                                  "how": ("explicit reclaim only: managed storage never removes on its own"
                                                          if managed else "unity_storage action reclaim (plan, applies the grace period), then apply=true")},
                      "terminal_campaign_folders": {"count": len(terminal), "bytes": sum(v[0] for v in terminal.values()),
                                                    "how": "back up unretrieved outputs first; results are never removed automatically"}},
        "largest_growth": sorted((e for e in entries if e["growth"]), key=lambda e: -e["growth"])[:5],
    })
    outside = {"allocated": max(0, quota["used"] - owned)} if quota else None
    if pool["kind"] == "personal":
        out["outside_roots"] = outside and {**outside, "note": "quota used minus the indexed roots; other files in this quota are not scanned"}
    else:
        out["other_users"] = outside and {**outside, "note": "quota used minus owned roots; other users' folders are not scanned by policy"}
    out["summary"] = _summary(out, latest)
    return out


def _unscanned(pool, quota, warnings, now) -> dict:
    out = {"pool": pool["name"], "title": pool["title"], "kind": pool["kind"], "roots": pool["roots"], "scanned": False,
           "quota_path": pool["quota_path"] or None, "headroom_bytes": pool["headroom_bytes"], "warnings": warnings}
    if quota:
        out["quota"] = {**quota, "used_pct": round(100 * quota["used"] / quota["total"], 1) if quota["total"] else None,
                        "age_minutes": round((now - quota["at"]) / 60)}
    out["summary"] = [f"{pool['title']}: no finished scan covers this pool yet. Start one with unity_storage action scan."] + \
        ["  WARNING: " + w for w in warnings]
    return out


def status(path: str | None = None, pool: str | None = None) -> dict:
    backend, cfg = _config()
    pools = _pools(backend, cfg)
    groups, missing, unavailable = _quota_members(backend, pools) if not path else (pools, [], [])
    if pool is not None and pool not in groups:
        raise ValueError(f"unknown storage pool {pool!r}; configured: " + ", ".join(groups))
    report = _index_status(path, pool, backend, cfg, pools)
    if path:
        return report
    from controller import campaign_store
    reserved = campaign_store.storage_reservations()
    with closing(_db()) as con:
        cached = {(lane, name, anchor): {"at": at, "total": int(total), "used": int(used), "free": int(free)}
                  for lane, name, anchor, at, total, used, free in con.execute("SELECT * FROM quota_readings")}
    now = time.time()
    root = paths.controller_dir()
    started = time.monotonic()
    deadline = started + QUOTA_WAIT_S
    with _quota_lock:
        for key in [key for key, job in _quota_jobs.items() if job.done()]:
            del _quota_jobs[key]
        for key in [key for key, retry_at in _quota_retry_at.items() if retry_at <= started]:
            del _quota_retry_at[key]
    pending = {}
    for name, members in groups.items():
        if pool not in (None, name):
            continue
        indexed = report["pools"].get(name, {}).get("quota")
        readings = [indexed] if indexed else []
        for lane, (_, location, _) in members.items():
            if location and (reading := cached.get((lane or "", name, location["quota_anchor"]))):
                readings.append(reading)
        reading = max(readings, key=lambda item: item["at"], default=None)
        stale = not reading or now - reading["at"] >= QUOTA_EVERY_S
        job, scheduled = _schedule_quota(root, name, members, stale, deadline)
        pending[name] = members, reading, job, scheduled
    wait([job for _, _, job, scheduled in pending.values() if scheduled], timeout=max(0, deadline - time.monotonic()))
    report["quota_pools"] = {
        name: _quota_report(name, members, reading, reserved.get(name, 0), job, scheduled, now)
        for name, (members, reading, job, scheduled) in pending.items()
    }
    if pool is None:
        report["clusters_without_quota"] = missing
    if pool is not None and pool not in pools:
        report["summary"] = []
    for entry in report["quota_pools"].values():
        report["summary"].extend(entry["summary"])
    if pool is None and missing:
        report["summary"].append("No quota pool configured for " + ", ".join(missing) + ".")
    if unavailable:
        report["summary"].append("Quota settings unavailable for " + ", ".join(unavailable) + ".")
    return report


def _index_status(path, pool, backend, cfg, pools):
    now = time.time()
    sig = signal()
    managed = _managed(backend, cfg)
    with _db() as con:
        latest = _finished(con)
        running = _running_scan(con)
        last_reclaim = con.execute("SELECT id, started_at, finished_at, status, count, bytes, removed, pool FROM reclaims "
                                   "ORDER BY started_at DESC LIMIT 1").fetchone()
        previous = _previous(con, latest) if latest else None
        scanned = set(_scan_pools(latest)) if latest else set()
        earlier = set(_scan_pools(previous)) if previous else set()
        quotas = {n: _latest_quota(con, n) for n in pools}
        rows = {n: _rows(con, latest["id"], n) for n in pools if n in scanned}
        before = {n: _rows(con, previous["id"], n) for n in pools if n in earlier and n in scanned}
    report = {"ok": True, "configured": bool(pools), "managed_storage": managed,
              "roots": [root for p in pools.values() for root in p["roots"]], "warnings": sig["warnings"],
              "scan": {"running": running and {k: running[k] for k in ("id", "started_at")},
                       "latest": latest and {k: latest[k] for k in ("id", "finished_at", "seconds", "dirs", "files", "errors", "excluded")},
                       "age_hours": latest and round((now - latest["finished_at"]) / 3600, 1)},
              "reclaim": last_reclaim and dict(zip(("id", "started_at", "finished_at", "status", "count", "bytes", "removed", "pool"), last_reclaim))}
    if not latest:
        report["pools"] = {n: _unscanned(p, quotas[n], sig["pools"][n]["warnings"], now) for n, p in pools.items() if pool in (None, n)}
        report["summary"] = ["No finished storage scan yet. Start one with unity_storage action scan (or hpc-storage scan)."]
        if len(report["pools"]) == 1:
            only = next(iter(report["pools"].values()))
            if only.get("quota"):
                report["quota"] = only["quota"]
        return report
    if path:
        return _drill(report, path, pool, pools, rows, before, previous, cfg)
    selected = {n: p for n, p in pools.items() if pool in (None, n)}
    states, pinned = _references()
    reports = {}
    for name, p in selected.items():
        if name not in rows:
            reports[name] = _unscanned(p, quotas[name], sig["pools"][name]["warnings"], now)
            continue
        reports[name] = _pool_report(p, backend=backend, cfg=cfg, latest=latest, previous=previous if name in before else None,
                                     rows=rows[name], old=before.get(name, {}), quota=quotas[name],
                                     warnings=sig["pools"][name]["warnings"], states=states, pinned=pinned, managed=managed, now=now)
    report["pools"] = reports
    scanned_reports = [r for r in reports.values() if r["scanned"]]
    if len(reports) == 1:
        only = next(iter(reports.values()))
        for key in ("quota", "owned", "other_users", "outside_roots", "classes", "items", "removed", "growth_since", "removable", "largest_growth"):
            if key in only:
                report[key] = only[key]
    else:
        def merged(key, order=None):
            rows_ = [{**row, "pool": r["pool"]} for r in scanned_reports for row in r[key]]
            return sorted(rows_, key=order) if order else rows_
        report["items"] = merged("items", lambda e: -e["allocated"])[:40]
        report["removed"] = merged("removed", lambda e: -e["allocated"])[:40]
        report["classes"] = merged("classes", lambda c: -c["allocated"])
        report["largest_growth"] = merged("largest_growth", lambda e: -e["growth"])[:5]
    lines = []
    for r in reports.values():
        lines += ([""] if lines else []) + r["summary"]
    report["summary"] = lines
    return report


def _drill(report, path, pool, pools, rows, before, previous, cfg) -> dict:
    parent = path.rstrip("/") or "/"
    owner = _pool_of(parent, _roots_by_pool(pools))
    report["path"] = parent
    if posixpath.normpath(parent) != parent or storage_scan.denied_path(parent) or owner is None or pool not in (None, owner):
        report.update(children=[], removed=[], direct_files=None,
                      note=f"{parent} is outside the approved roots{'' if pool is None else f' of pool {pool}'}, or inside a credential folder; the index holds nothing there")
        report["summary"] = [report["note"]]
        return report
    report["pool"] = owner
    if owner not in rows:
        report.update(children=[], removed=[], direct_files=None, note=f"pool {owner} is not in a finished scan yet")
        report["summary"] = [report["note"]]
        return report
    roots = pools[owner]["roots"]
    children = _subtree(rows[owner], roots, parent)
    old = _subtree(before.get(owner, {}), roots, parent)
    prior = previous if owner in before else None
    report["children"] = [{"path": p, "allocated": v[0], "files": v[1], "dirs": v[2], "newest_write": _day(v[3]),
                           **_change(v, old, p, prior)}
                          for p, v in sorted(children.items(), key=lambda kv: -kv[1][0])[:200]]
    report["removed"] = [{"path": p, "allocated": v[0]} for p, v in _removed(children, old)][:200]
    direct = rows[owner].get(parent)
    report["direct_files"] = direct and {"allocated": direct[0], "files": direct[1]}
    if not children and not direct:
        report["note"] = f"{parent} is not in the index, or lies deeper than depth {cfg['depth']}; start a scan with a larger depth"
    report["summary"] = [f"{c['path']}  {_gib(c['allocated'])}  growth {_gib(c['growth'])}  newest {c['newest_write']}"
                         for c in report["children"][:30]]
    return report


def _summary(report, latest) -> list[str]:
    lines = []
    quota, title = report.get("quota"), report["title"]
    if quota:
        lines.append(f"{title} quota {_gib(quota['used'])} of {_gib(quota['total'])} ({quota['used_pct']}%), "
                     f"free {_gib(quota['free'])}  [read {quota['age_minutes']} min ago]")
    else:
        lines.append(f"{title}: no quota reading")
    age = round((time.time() - latest["finished_at"]) / 3600, 1)
    lines.append(f"  owned roots   {_gib(report['owned']['allocated'])}  [scan {age} h old]")
    if report.get("other_users"):
        lines.append(f"  other users   {_gib(report['other_users']['allocated'])}  (not scanned: policy)")
    if report.get("outside_roots"):
        lines.append(f"  outside roots {_gib(report['outside_roots']['allocated'])}  (not scanned)")
    lines.append("")
    lines.append("  class         size          growth        items")
    for c in report["classes"]:
        lines.append(f"  {c['class']:<13} {_gib(c['allocated']):>12}  {_gib(c['growth']):>12}  {c['items']:>5}")
    lines.append("")
    lines.append("  largest items")
    for e in report["items"][:12]:
        lines.append(f"  {_gib(e['allocated']):>12}  {e['class']:<11} {e['newest_write']}  {e['path']}")
    removable = report["removable"]
    lines.append("")
    lines.append(f"  removable now: {removable['unused_source_snapshots']['count']} unused source snapshots, "
                 f"{_gib(removable['unused_source_snapshots']['bytes'])} (unity_storage reclaim)")
    lines.append(f"  review: {removable['terminal_campaign_folders']['count']} finished campaign folders, "
                 f"{_gib(removable['terminal_campaign_folders']['bytes'])}")
    if report.get("removed"):
        lines.append(f"  removed since the previous scan: {len(report['removed'])} items, "
                     f"{_gib(sum(r['allocated'] for r in report['removed']))}")
    if report.get("largest_growth"):
        lines.append("  largest growth: " + ", ".join(f"{e['path']} {_gib(e['growth'])}" for e in report["largest_growth"][:3]))
    for warning in report["warnings"]:
        lines.append("  WARNING: " + warning)
    return lines


def signal() -> dict:
    """The always-on warning that unity_doctor and the scheduler use. Each pool judges only its own quota and growth."""
    try:
        backend, cfg = _config()
        pools = _pools(backend, cfg)
    except Exception as exc:
        return {"warnings": [f"storage settings are invalid: {exc}"], "warning": f"Storage settings are invalid: {exc}.", "pools": {}}
    warnings, per_pool, free = [], {}, None
    with _db() as con:
        latest = _finished(con)
        day_ago = _finished(con, before=latest["finished_at"] - 20 * 3600) if latest else None
        quotas = {n: _latest_quota(con, n) for n in pools}
        if pools and not latest:
            warnings.append("No storage scan has finished yet.")
        if latest and time.time() - latest["finished_at"] > 3 * cfg["scan_hours"] * 3600:
            warnings.append(f"The storage index is {(time.time() - latest['finished_at']) / 86400:.0f} days old.")
        if latest and latest["error"]:
            warnings.append(latest["error"])
        for name, pool in pools.items():
            mine = []
            quota = quotas[name]
            if quota and quota["free"] < pool["headroom_bytes"]:
                mine.append(f"Free space in the {pool['title']} quota is {_gib(quota['free'])}, under the headroom of {_gib(pool['headroom_bytes'])}.")
            if latest and day_ago and name in _scan_pools(latest) and name in _scan_pools(day_ago):
                grew = _pool_total(con, latest["id"], name) - _pool_total(con, day_ago["id"], name)
                if grew > pool["growth_limit_bytes"]:
                    mine.append(f"Owned roots in the {pool['title']} pool grew {_gib(grew)} in one day.")
            per_pool[name] = {"warnings": mine, "free": quota and quota["free"]}
            warnings += mine
    if len(pools) == 1:
        free = next(iter(per_pool.values()))["free"]
    return {"warnings": warnings, "warning": " ".join(warnings) or None, "free": free, "pools": per_pool,
            "index_age_hours": latest and round((time.time() - latest["finished_at"]) / 3600, 1)}


def tick(now=None) -> None:
    """One scheduler step: quota readings, scan completion, a due scan, reclaim completion.

    Reclaim runs here only after a scan and only when auto_reclaim is on and managed_storage is off."""
    now = now or time.time()
    backend, cfg = _config()
    pools = _pools(backend, cfg)
    if not pools or not backend.get("ssh_host"):
        return
    before = signal()["warning"]
    with _db() as con:
        latest = _finished(con)
        running = _running_scan(con)
        due = {n for n, p in pools.items() if p["quota_path"] and
               (not (q := _latest_quota(con, n)) or now - q["at"] >= QUOTA_EVERY_S)}
    failure = None
    if due:
        try:
            read_quotas(due)
        except RuntimeError as exc:
            failure = exc
    if running:
        finished = poll_scan()
        if finished and finished.get("status") == "finished" and cfg["auto_reclaim"] and not _managed(backend, cfg):
            reclaim(apply=True)
    elif not latest or now - latest["finished_at"] >= cfg["scan_hours"] * 3600:
        start_scan("schedule")
    poll_reclaim()
    after = signal()["warning"]
    if after and after != before:
        events.record("storage-warning", after, ok=False)
    if failure:
        raise failure


def _loop():
    last_error = None
    while not _stop.is_set():
        try:
            tick()
            last_error = None
        except Exception as exc:
            message = str(exc)[:500]
            if message != last_error:
                events.record("storage-error", message, ok=False)
            last_error = message
        _stop.wait(TICK_S)


def start():
    global _thread
    if _thread and _thread.is_alive():
        return
    _stop.clear()
    _thread = threading.Thread(target=_loop, name="storage-index", daemon=True)
    _thread.start()


def stop():
    _stop.set()
    if _thread:
        _thread.join(timeout=3)
