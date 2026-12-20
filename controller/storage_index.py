"""Storage index: measured, attributed storage under the operator's owned roots. ADR 0014.

The controller reads the PI work quota with one `df`, starts a detached
parallel scan of the owned roots on the login node once a day, pulls the
compressed result, and keeps the history in `storage-index.db`. Status, growth,
and removable bytes come from that history, so a question about space needs
no live walk of millions of small files.

Every item has one Storage class: `controller` (the controller's remote root
and the index), a class that the operator names in settings (`runtime`,
`model-cache`, `dataset`, `scratch`), or `unclaimed`. Reclamation removes
only controller source snapshots that no unfinished campaign needs and that
did not change for the grace period, under each snapshot's staging lock.
"""

from __future__ import annotations

import fnmatch
import gzip
import json
import re
import shlex
import sqlite3
import tempfile
import threading
import time
from pathlib import Path, PurePosixPath

from lib import paths
from controller import events

GIB = 1024 ** 3
CLASSES = ("controller", "runtime", "model-cache", "dataset", "scratch")
DEFAULTS = {"roots": [], "quota_path": "", "headroom_bytes": 150 * GIB, "growth_limit_bytes": 50 * GIB,
            "scan_hours": 24, "depth": 3, "threads": 16, "classes": {}, "reclaim_grace_hours": 48, "auto_reclaim": False}
QUOTA_EVERY_S = 1800
TICK_S = 300
KEEP_SCANS = 60
_SHA = re.compile(r"[a-f0-9]{64}")
_SCANNER = Path(__file__).with_name("storage_scan.py")

_lock = threading.RLock()
_stop = threading.Event()
_thread: threading.Thread | None = None
#: Tests replace this with a factory that returns a LocalShell transport.
transport_factory = None


# ---------------------------------------------------------------- settings

def _absolute(value, label):
    if not isinstance(value, str) or not re.fullmatch(r"(?:/[A-Za-z0-9_.-]+)+", value) or ".." in value.split("/"):
        raise ValueError(f"{label} must be an absolute path without whitespace or parent traversal")
    return value


def parse(raw) -> dict:
    """Validate the `storage_index` backend setting; return it with defaults."""
    if raw in (None, {}):
        return dict(DEFAULTS)
    if not isinstance(raw, dict) or raw.keys() - DEFAULTS.keys():
        raise ValueError("storage_index accepts only: " + ", ".join(sorted(DEFAULTS)))
    value = {**DEFAULTS, **raw}
    if not isinstance(value["roots"], list):
        raise ValueError("storage_index.roots must be a list of owned directories")
    value["roots"] = [_absolute(root, "storage_index.roots") for root in value["roots"]]
    if value["quota_path"]:
        _absolute(value["quota_path"], "storage_index.quota_path")
    for key, low, high in (("headroom_bytes", 0, 1 << 60), ("growth_limit_bytes", 0, 1 << 60), ("scan_hours", 1, 24 * 30),
                           ("depth", 1, 6), ("threads", 1, 64), ("reclaim_grace_hours", 1, 24 * 90)):
        if type(value[key]) is not int or not low <= value[key] <= high:
            raise ValueError(f"storage_index.{key} must be an integer from {low} to {high}")
    if type(value["auto_reclaim"]) is not bool:
        raise ValueError("storage_index.auto_reclaim must be boolean")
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


def _index_dir(backend, cfg) -> str:
    if backend.get("remote_root"):
        return backend["remote_root"].rstrip("/") + "/storage-index"
    return cfg["roots"][0].rstrip("/") + "/.storage-index"


def _transport(backend):
    if transport_factory is not None:
        return transport_factory()
    from controller.cluster_access import Ssh
    return Ssh(backend["ssh_host"], backend.get("ssh_identity", ""))


# ---------------------------------------------------------------- local index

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
        CREATE TABLE IF NOT EXISTS quota(at REAL PRIMARY KEY, path TEXT, total INTEGER, used INTEGER, free INTEGER);
        CREATE TABLE IF NOT EXISTS reclaims(id TEXT PRIMARY KEY, started_at REAL, finished_at REAL, status TEXT,
            count INTEGER, bytes INTEGER, removed INTEGER, error TEXT);
    """)
    return con


def ingest(scan_id: str, report: dict) -> dict:
    """Store one scanner report. Returns the scan row."""
    rows = report["rows"]
    files = sum(r["files"] for r in rows)
    allocated = sum(r["allocated"] for r in rows)
    with _lock, _db() as con:
        con.execute("DELETE FROM items WHERE scan_id=?", (scan_id,))
        con.execute("DELETE FROM largest WHERE scan_id=?", (scan_id,))
        con.executemany("INSERT INTO items VALUES(?,?,?,?,?,?,?)", [
            (scan_id, r["path"], r["allocated"], r["apparent"], r["files"], r["dirs"], r["newest_mtime"]) for r in rows])
        con.executemany("INSERT INTO largest VALUES(?,?,?,?)", [
            (scan_id, f["path"], f["allocated"], f["mtime"]) for f in report.get("largest_files", [])])
        con.execute("""INSERT INTO scans(id, started_at, finished_at, status, seconds, roots, dirs, files, errors, allocated)
                       VALUES(?,?,?,?,?,?,?,?,?,?) ON CONFLICT(id) DO UPDATE SET finished_at=excluded.finished_at,
                       status=excluded.status, seconds=excluded.seconds, roots=excluded.roots, dirs=excluded.dirs,
                       files=excluded.files, errors=excluded.errors, allocated=excluded.allocated, error=NULL""",
                    (scan_id, report["started"], report["started"] + report["seconds"], "finished", report["seconds"],
                     json.dumps(report["roots"]), report["dirs"], files, report["errors"], allocated))
        old = [row[0] for row in con.execute(
            "SELECT id FROM scans WHERE status='finished' ORDER BY finished_at DESC LIMIT -1 OFFSET ?", (KEEP_SCANS,))]
        for identity in old:
            for table, column in (("items", "scan_id"), ("largest", "scan_id"), ("scans", "id")):
                con.execute(f"DELETE FROM {table} WHERE {column}=?", (identity,))
    return {"id": scan_id, "allocated": allocated, "files": files, "dirs": report["dirs"], "seconds": report["seconds"]}


def _previous(con, latest):
    """The scan to compare with: about a week older, else the one before."""
    week = _finished(con, before=latest["finished_at"] - 6 * 86400)
    return week or _finished(con, before=latest["finished_at"] - 1)


def _latest_quota(con):
    row = con.execute("SELECT at, path, total, used, free FROM quota ORDER BY at DESC LIMIT 1").fetchone()
    return dict(zip(("at", "path", "total", "used", "free"), row)) if row else None


def _finished(con, before=None):
    query = "SELECT id, finished_at, seconds, dirs, files, errors, allocated, roots FROM scans WHERE status='finished'"
    args = ()
    if before is not None:
        query += " AND finished_at <= ?"
        args = (before,)
    row = con.execute(query + " ORDER BY finished_at DESC LIMIT 1", args).fetchone()
    keys = ("id", "finished_at", "seconds", "dirs", "files", "errors", "allocated", "roots")
    return dict(zip(keys, row)) if row else None


# ---------------------------------------------------------------- cluster operations

def read_quota() -> dict | None:
    backend, cfg = _config()
    if not cfg["quota_path"]:
        return None
    result = _transport(backend).run("df -B1 --output=size,used,avail " + shlex.quote(cfg["quota_path"]) + " | tail -n 1", timeout=60)
    words = result.stdout.split()
    if result.returncode or len(words) != 3 or not all(w.isdigit() for w in words):
        raise RuntimeError("quota reading failed: " + (result.stderr or result.stdout)[-500:])
    total, used, free = map(int, words)
    reading = {"at": time.time(), "path": cfg["quota_path"], "total": total, "used": used, "free": free}
    with _lock, _db() as con:
        con.execute("INSERT OR REPLACE INTO quota VALUES(:at, :path, :total, :used, :free)", reading)
        con.execute("DELETE FROM quota WHERE at < ?", (time.time() - 90 * 86400,))
    return reading


def _running_scan(con):
    row = con.execute("SELECT id, started_at FROM scans WHERE status='running' ORDER BY started_at DESC LIMIT 1").fetchone()
    return {"id": row[0], "started_at": row[1]} if row else None


def start_scan(reason="manual") -> dict:
    """Start a detached scan of the owned roots, unless one runs."""
    backend, cfg = _config()
    if not cfg["roots"]:
        raise ValueError("configure storage_index.roots (the owned directories) before scanning")
    with _lock:
        with _db() as con:
            running = _running_scan(con)
        if running:
            return {"started": False, "running": running}
        index = _index_dir(backend, cfg)
        scan_id = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
        q = shlex.quote
        script = "\n".join([
            "set -e", "umask 077", f"I={q(index)}", 'mkdir -p "$I"',
            'if test -f "$I/scan.pid" && kill -0 "$(cat "$I/scan.pid")" 2>/dev/null; then echo "HPC_SCAN_RUNNING $(cat "$I/scan.id")"; exit 0; fi',
            "cat > \"$I/storage_scan.py\" <<'HPC_SCAN_EOF'", _SCANNER.read_text().rstrip("\n"), "HPC_SCAN_EOF",
            f"ID={q(scan_id)}",
            "nohup setsid nice -n 10 timeout 4h python3 -I \"$I/storage_scan.py\" \"$I/scan-$ID.json.gz\" "
            + f"{cfg['depth']} {cfg['threads']} " + " ".join(q(root) for root in cfg["roots"])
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
            con.execute("INSERT OR IGNORE INTO scans(id, started_at, status, roots) VALUES(?,?,?,?)",
                        (scan_id, time.time(), "running", json.dumps(cfg["roots"])))
        events.record("storage-scan", f"started storage scan {scan_id} ({reason})")
        return {"started": words[-2] == "HPC_SCAN_STARTED", "running": {"id": scan_id}}


def poll_scan() -> dict | None:
    """Ingest a finished scan. Returns the scan row when it finished or failed."""
    backend, cfg = _config()
    with _lock:
        with _db() as con:
            running = _running_scan(con)
        if not running:
            return None
        index, q = _index_dir(backend, cfg), shlex.quote
        out = f"{index}/scan-{running['id']}.json.gz"
        transport = _transport(backend)
        result = transport.run(
            f"I={q(index)}; ID={q(running['id'])}; if test -f {q(out)}; then echo HPC_SCAN_DONE; "
            'elif test "$(cat "$I/scan.id" 2>/dev/null)" = "$ID" && kill -0 "$(cat "$I/scan.pid" 2>/dev/null)" 2>/dev/null; '
            'then echo HPC_SCAN_RUNNING; else echo HPC_SCAN_GONE; tail -c 1500 "$I/scan-$ID.log" 2>/dev/null; fi', timeout=60)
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


# ---------------------------------------------------------------- reclamation

def _references():
    from controller import campaign_store
    return campaign_store.storage_references()


def reclaim(apply=False) -> dict:
    """Plan, or with apply=True start, removal of unused controller source snapshots."""
    backend, cfg = _config()
    if not backend.get("remote_root"):
        raise ValueError("reclaim needs the controller remote_root")
    cache = backend["remote_root"].rstrip("/") + "/source-cache"
    grace_minutes = cfg["reclaim_grace_hours"] * 60
    q = shlex.quote
    with _lock:
        transport = _transport(backend)
        listing = transport.run(
            f"cd {q(cache)} 2>/dev/null || exit 0; find . -mindepth 1 -maxdepth 1 -type d -regextype posix-extended "
            f"-regex './[a-f0-9]{{64}}' -mmin +{grace_minutes} -printf '%f\\n'", timeout=300)
        if listing.returncode:
            raise RuntimeError("snapshot listing failed: " + listing.stderr[-500:])
        _states, pinned = _references()
        candidates = sorted(d for d in listing.stdout.split() if _SHA.fullmatch(d) and d not in pinned)
        sizes = _snapshot_sizes(cache)
        known = [sizes.get(d) for d in candidates]
        plan = {"cache": cache, "count": len(candidates), "bytes": sum(s for s in known if s),
                "unsized": sum(1 for s in known if s is None), "kept_for_unfinished_campaigns": sorted(pinned),
                "grace_hours": cfg["reclaim_grace_hours"], "snapshots": candidates[:50], "applied": False}
        plan["summary"] = [f"{plan['count']} unused source snapshots older than {plan['grace_hours']} h, "
                           f"{_gib(plan['bytes'])} by the latest index; kept: {len(pinned)} used by unfinished campaigns.",
                           "Remove them with unity_storage action reclaim apply=true (hpc-storage reclaim --apply)."]
        if not apply or not candidates:
            return plan
        index = _index_dir(backend, cfg)
        reclaim_id = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
        worker = "\n".join([
            'd="$1"', 'cd "$C" || exit 1', "mkdir -p locks", 'exec 9>"locks/$d.lock"', "flock 9",
            'if test -d "$d" && test -n "$(find "$d" -maxdepth 0 -mmin +"$G")"; then',
            '  chmod -R u+w -- "$d" 2>/dev/null',
            '  if rm -rf -- "$d"; then echo "removed $d"; else echo "failed $d"; fi',
            'else echo "kept $d"; fi'])
        script = "\n".join([
            "set -e", "umask 077", f"I={q(index)}", f"ID={q(reclaim_id)}", 'mkdir -p "$I"',
            "cat > \"$I/reclaim-$ID.list\" <<'HPC_LIST_EOF'", *candidates, "HPC_LIST_EOF",
            "cat > \"$I/reclaim-$ID.sh\" <<'HPC_WORKER_EOF'", worker, "HPC_WORKER_EOF",
            f"export C={q(cache)} G={grace_minutes}",
            "nohup setsid nice -n 10 bash -c 'xargs -a \"$1\" -P 8 -n 1 bash \"$2\"; echo HPC_RECLAIM_DONE' _ "
            '"$I/reclaim-$ID.list" "$I/reclaim-$ID.sh" > "$I/reclaim-$ID.log" 2>&1 < /dev/null &',
            'echo "HPC_RECLAIM_STARTED $ID"',
        ])
        result = transport.run_script(script, timeout=120)
        if result.returncode or "HPC_RECLAIM_STARTED" not in result.stdout:
            raise RuntimeError("reclaim start failed: " + (result.stderr or result.stdout)[-1000:])
        with _db() as con:
            con.execute("INSERT INTO reclaims(id, started_at, status, count, bytes) VALUES(?,?,?,?,?)",
                        (reclaim_id, time.time(), "running", plan["count"], plan["bytes"]))
        events.record("storage-reclaim", f"started removal of {plan['count']} unused source snapshots ({plan['bytes'] / GIB:.1f} GiB)")
        return {**plan, "applied": True, "reclaim_id": reclaim_id,
                "summary": [f"Removing {plan['count']} snapshots on the cluster ({reclaim_id}); status shows when it ends."]}


def poll_reclaim() -> dict | None:
    backend, cfg = _config()
    with _lock:
        with _db() as con:
            row = con.execute("SELECT id FROM reclaims WHERE status='running' ORDER BY started_at DESC LIMIT 1").fetchone()
        if not row:
            return None
        log = shlex.quote(f"{_index_dir(backend, cfg)}/reclaim-{row[0]}.log")
        result = _transport(backend).run(f"grep -c '^removed ' {log}; tail -n 1 {log}", timeout=60)
        lines = result.stdout.split("\n")
        if result.returncode not in (0, 1) or len(lines) < 2 or lines[1].strip() != "HPC_RECLAIM_DONE":
            return None
        removed = int(lines[0]) if lines[0].strip().isdigit() else 0
        with _db() as con:
            con.execute("UPDATE reclaims SET status='finished', finished_at=?, removed=? WHERE id=?", (time.time(), removed, row[0]))
        events.record("storage-reclaim", f"removed {removed} unused source snapshots")
        return {"id": row[0], "removed": removed}


def _snapshot_sizes(cache) -> dict:
    with _db() as con:
        latest = _finished(con)
        if not latest:
            return {}
        prefix = cache.rstrip("/") + "/"
        sizes = {}
        for path, allocated in con.execute("SELECT path, allocated FROM items WHERE scan_id=? AND path LIKE ?",
                                           (latest["id"], prefix + "%")):
            name = path[len(prefix):].split("/", 1)[0]
            if _SHA.fullmatch(name):
                sizes[name] = sizes.get(name, 0) + allocated
        return sizes


# ---------------------------------------------------------------- status

def classify(path: str, backend: dict, cfg: dict) -> str:
    remote = backend.get("remote_root", "").rstrip("/")
    if remote and (path == remote or path.startswith(remote + "/")):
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


def _rows(con, scan_id):
    return {p: (a, f, d, m) for p, a, f, d, m in con.execute(
        "SELECT path, allocated, files, dirs, newest_mtime FROM items WHERE scan_id=?", (scan_id,))}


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


def status(path: str | None = None) -> dict:
    backend, cfg = _config()
    now = time.time()
    with _db() as con:
        quota = _latest_quota(con)
        latest = _finished(con)
        running = _running_scan(con)
        last_reclaim = con.execute("SELECT id, started_at, finished_at, status, count, bytes, removed FROM reclaims "
                                   "ORDER BY started_at DESC LIMIT 1").fetchone()
        rows = _rows(con, latest["id"]) if latest else {}
        previous = _previous(con, latest) if latest else None
        before = _rows(con, previous["id"]) if previous else {}
    report = {"ok": True, "configured": bool(cfg["roots"]), "roots": cfg["roots"], "warnings": signal()["warnings"],
              "scan": {"running": running, "latest": latest and {k: latest[k] for k in ("id", "finished_at", "seconds", "dirs", "files", "errors")},
                       "age_hours": latest and round((now - latest["finished_at"]) / 3600, 1)},
              "reclaim": last_reclaim and dict(zip(("id", "started_at", "finished_at", "status", "count", "bytes", "removed"), last_reclaim))}
    if quota:
        report["quota"] = {**quota, "used_pct": round(100 * quota["used"] / quota["total"], 1) if quota["total"] else None,
                           "age_minutes": round((now - quota["at"]) / 60)}
    if not latest:
        report["summary"] = ["No finished storage scan yet. Start one with unity_storage action scan (or hpc-storage scan)."]
        return report
    if path:
        parent = path.rstrip("/")
        children = _subtree(rows, cfg["roots"], parent)
        old = _subtree(before, cfg["roots"], parent)
        report["path"] = parent
        report["children"] = [{"path": p, "allocated": v[0], "files": v[1], "dirs": v[2], "newest_write": _day(v[3]),
                               **_change(v, old, p, previous)}
                              for p, v in sorted(children.items(), key=lambda kv: -kv[1][0])[:200]]
        report["removed"] = [{"path": p, "allocated": v[0]} for p, v in _removed(children, old)][:200]
        direct = rows.get(parent)
        report["direct_files"] = direct and {"allocated": direct[0], "files": direct[1]}
        if not children and not direct:
            report["note"] = f"{parent} is not in the index, or lies deeper than depth {cfg['depth']}; start a scan with a larger depth"
        report["summary"] = [f"{c['path']}  {_gib(c['allocated'])}  growth {_gib(c['growth'])}  newest {c['newest_write']}"
                             for c in report["children"][:30]]
        return report
    items = _subtree(rows, cfg["roots"], None)
    old = _subtree(before, cfg["roots"], None)
    owned = sum(v[0] for v in items.values())
    entries, classes = [], {}
    for item, v in sorted(items.items(), key=lambda kv: -kv[1][0]):
        kind = classify(item, backend, cfg)
        change = _change(v, old, item, previous)
        entries.append({"path": item, "class": kind, "allocated": v[0], "files": v[1], "dirs": v[2],
                        "newest_write": _day(v[3]), **change})
        bucket = classes.setdefault(kind, {"class": kind, "allocated": 0, "growth": 0 if previous else None, "items": 0})
        bucket["allocated"] += v[0]
        bucket["items"] += 1
        if previous:
            bucket["growth"] += change["growth"]
    removed = []
    for item, v in _removed(items, old):  # gone since the previous scan: its class shrank by all of it
        kind = classify(item, backend, cfg)
        removed.append({"path": item, "class": kind, "allocated": v[0]})
        bucket = classes.setdefault(kind, {"class": kind, "allocated": 0, "growth": 0, "items": 0})
        bucket["growth"] -= v[0]
    states, pinned = _references()
    remote = backend.get("remote_root", "").rstrip("/")
    snapshots = _snapshot_sizes(remote + "/source-cache") if remote else {}
    unused = {d: s for d, s in snapshots.items() if d not in pinned}  # reclaim also applies the grace period
    campaign_rows = _subtree(rows, cfg["roots"], remote + "/campaigns") if remote else {}
    terminal = {p: v for p, v in campaign_rows.items() if states.get(p.rsplit("/", 1)[1]) in ("completed", "failed", "cancelled")}
    report.update({
        "owned": {"allocated": owned, "scan_id": latest["id"]},
        "other_users": quota and {"allocated": max(0, quota["used"] - owned),
                                  "note": "quota used minus owned roots; other users' folders are not scanned by policy"},
        "classes": sorted(classes.values(), key=lambda c: -c["allocated"]),
        "items": entries[:40],
        "removed": removed[:40],
        "growth_since": previous and previous["finished_at"],
        "removable": {"unused_source_snapshots": {"count": len(unused), "bytes": sum(unused.values()),
                                                  "how": "unity_storage action reclaim (plan, applies the grace period), then apply=true"},
                      "terminal_campaign_folders": {"count": len(terminal), "bytes": sum(v[0] for v in terminal.values()),
                                                    "how": "back up unretrieved outputs first; not removed automatically"}},
        "largest_growth": sorted((e for e in entries if e["growth"]), key=lambda e: -e["growth"])[:5],
    })
    report["summary"] = _summary(report)
    return report


def _summary(report) -> list[str]:
    lines = []
    quota = report.get("quota")
    if quota:
        lines.append(f"PI work quota {_gib(quota['used'])} of {_gib(quota['total'])} ({quota['used_pct']}%), "
                     f"free {_gib(quota['free'])}  [read {quota['age_minutes']} min ago]")
    lines.append(f"  owned roots   {_gib(report['owned']['allocated'])}  [scan {report['scan']['age_hours']} h old]")
    if report.get("other_users"):
        lines.append(f"  other users   {_gib(report['other_users']['allocated'])}  (not scanned: policy)")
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
    """The always-on warning that unity_doctor and the scheduler use."""
    try:
        _backend, cfg = _config()
    except Exception as exc:
        return {"warnings": [f"storage settings are invalid: {exc}"], "warning": f"Storage settings are invalid: {exc}."}
    warnings = []
    with _db() as con:
        quota = _latest_quota(con)
        latest = _finished(con)
        day_ago = _finished(con, before=latest["finished_at"] - 20 * 3600) if latest else None
    if cfg["roots"] and not latest:
        warnings.append("No storage scan has finished yet.")
    if latest and time.time() - latest["finished_at"] > 3 * cfg["scan_hours"] * 3600:
        warnings.append(f"The storage index is {(time.time() - latest['finished_at']) / 86400:.0f} days old.")
    if quota and quota["free"] < cfg["headroom_bytes"]:
        warnings.append(f"Free space in the PI work quota is {_gib(quota['free'])}, under the headroom of {_gib(cfg['headroom_bytes'])}.")
    if latest and day_ago and latest["allocated"] - day_ago["allocated"] > cfg["growth_limit_bytes"]:
        warnings.append(f"Owned roots grew {_gib(latest['allocated'] - day_ago['allocated'])} in one day.")
    return {"warnings": warnings, "warning": " ".join(warnings) or None,
            "free": quota and quota["free"], "index_age_hours": latest and round((time.time() - latest["finished_at"]) / 3600, 1)}


# ---------------------------------------------------------------- schedule

def tick(now=None) -> None:
    """One scheduler step: quota reading, scan completion, a due scan, reclaim completion."""
    now = now or time.time()
    backend, cfg = _config()
    if not cfg["roots"] or not backend.get("ssh_host"):
        return
    before = signal()["warning"]
    with _db() as con:
        quota = _latest_quota(con)
        latest = _finished(con)
        running = _running_scan(con)
    if cfg["quota_path"] and (not quota or now - quota["at"] >= QUOTA_EVERY_S):
        read_quota()
    if running:
        finished = poll_scan()
        if finished and finished.get("status") == "finished" and cfg["auto_reclaim"]:
            reclaim(apply=True)
    elif not latest or now - latest["finished_at"] >= cfg["scan_hours"] * 3600:
        start_scan("schedule")
    poll_reclaim()
    after = signal()["warning"]
    if after and after != before:
        events.record("storage-warning", after, ok=False)


def _loop():
    last_error = None
    while not _stop.is_set():
        try:
            tick()
            last_error = None
        except Exception as exc:  # a cluster or settings fault must not end the thread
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
