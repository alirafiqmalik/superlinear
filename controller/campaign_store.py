"""Campaign journal: the only code that opens campaigns.db. One transaction for each operation; transactions precede remote effects.

All clusters share the journal. The queries that find work for a lane use _mine(), which also holds the rule for
campaigns without a lane. Reads by identity, pages, protection, and counting cover every campaign."""

from __future__ import annotations

import json
import sqlite3
import threading
import time
from collections import Counter
from contextlib import contextmanager
from datetime import datetime, timezone

from lib import paths
from controller import campaign_lifecycle as lifecycle, clusters, hardware_class
from controller.campaign_contract import Conflict, safe_id

SCHEMA = """
CREATE TABLE IF NOT EXISTS meta(key TEXT PRIMARY KEY,value TEXT);
CREATE TABLE IF NOT EXISTS campaigns(id TEXT PRIMARY KEY,spec TEXT NOT NULL,request_hash TEXT NOT NULL,state TEXT NOT NULL,created_at TEXT NOT NULL,staged INTEGER DEFAULT 0,error TEXT,stage_failures INTEGER NOT NULL DEFAULT 0,stage_retry_at REAL NOT NULL DEFAULT 0);
CREATE TABLE IF NOT EXISTS tasks(campaign_id TEXT,task_id TEXT,spec TEXT NOT NULL,state TEXT NOT NULL,attempt INTEGER DEFAULT 0,job_id TEXT,job_name TEXT,eligible_at REAL DEFAULT 0,error TEXT,observation TEXT,artifacts TEXT,PRIMARY KEY(campaign_id,task_id));
CREATE TABLE IF NOT EXISTS attempts(campaign_id TEXT,task_id TEXT,attempt INTEGER,job_name TEXT,job_id TEXT,state TEXT,created_at TEXT,receipt TEXT,observation TEXT,PRIMARY KEY(campaign_id,task_id,attempt));
CREATE TABLE IF NOT EXISTS result_archives(
    campaign_id TEXT, task_id TEXT, attempt INTEGER, state TEXT NOT NULL, manifest TEXT NOT NULL,
    staged_bytes INTEGER NOT NULL, error TEXT, updated REAL NOT NULL,
    failures INTEGER NOT NULL DEFAULT 0, retry_at REAL NOT NULL DEFAULT 0, extra_bytes INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY(campaign_id,task_id,attempt),
    FOREIGN KEY(campaign_id,task_id,attempt) REFERENCES attempts(campaign_id,task_id,attempt)
);
CREATE INDEX IF NOT EXISTS archive_queue ON result_archives(state,updated);
CREATE TABLE IF NOT EXISTS staging_claims(campaign_id TEXT PRIMARY KEY REFERENCES campaigns(id),slot INTEGER NOT NULL,started REAL NOT NULL,replaced TEXT NOT NULL DEFAULT '[]',processes TEXT NOT NULL DEFAULT '[]',fences TEXT NOT NULL DEFAULT '[]');
CREATE TABLE IF NOT EXISTS hardware_locks(model_class TEXT PRIMARY KEY,fingerprint TEXT NOT NULL,observed TEXT);
CREATE TABLE IF NOT EXISTS events(cursor INTEGER PRIMARY KEY AUTOINCREMENT,campaign_id TEXT,task_id TEXT,kind TEXT,payload TEXT,created_at TEXT);
CREATE TABLE IF NOT EXISTS bundle_inventories(digest TEXT PRIMARY KEY,files TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS campaign_bundles(
    campaign_id TEXT PRIMARY KEY REFERENCES campaigns(id),
    digest TEXT NOT NULL REFERENCES bundle_inventories(digest),
    legacy_archive_sha TEXT
);
CREATE INDEX IF NOT EXISTS events_campaign ON events(campaign_id,cursor);
CREATE INDEX IF NOT EXISTS campaigns_page ON campaigns(created_at DESC,id DESC,state,staged,error);
CREATE INDEX IF NOT EXISTS campaigns_page_anchor ON campaigns(id,created_at,state);
CREATE INDEX IF NOT EXISTS tasks_in_state ON tasks(state,campaign_id);
CREATE INDEX IF NOT EXISTS jobs_page ON tasks(campaign_id,task_id) WHERE job_id IS NOT NULL;
"""


def now():
    return datetime.now(timezone.utc).isoformat()


def root(identity):
    return paths.controller_dir() / "campaigns" / safe_id(identity, "campaign_id")


_prepared = set()
_prepare_lock = threading.Lock()


def _path():
    return paths.controller_dir() / "campaigns.db"


def _connect(path):
    connection = sqlite3.connect(path, timeout=30, isolation_level=None)
    connection.row_factory = sqlite3.Row
    connection.execute("PRAGMA foreign_keys=ON")
    connection.execute("PRAGMA synchronous=FULL")
    return connection


def _ready():
    """Create or migrate the journal once per process and database path."""
    path = _path()
    key = str(path)
    if key in _prepared and path.exists():
        return path
    with _prepare_lock:
        if key in _prepared and path.exists():
            return path
        path.parent.mkdir(parents=True, exist_ok=True)
        connection = _connect(path)
        try:
            if connection.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='meta'").fetchone():
                current = connection.execute("SELECT value FROM meta WHERE key='schema_version'").fetchone()
                if current and current[0] not in ("1", "2", "3"):
                    raise Conflict("unsupported campaigns database schema")
            connection.execute("PRAGMA journal_mode=WAL")
            connection.executescript("BEGIN IMMEDIATE;\n" + SCHEMA)
            version = connection.execute("SELECT value FROM meta WHERE key='schema_version'").fetchone()
            if version and version[0] not in ("1", "2", "3"):
                raise Conflict("unsupported campaigns database schema")
            columns = {row["name"] for row in connection.execute("PRAGMA table_info(attempts)")}
            if "observation" not in columns:
                connection.execute("ALTER TABLE attempts ADD COLUMN observation TEXT")
            columns = {row["name"] for row in connection.execute("PRAGMA table_info(campaigns)")}
            for column in ("stage_failures INTEGER NOT NULL DEFAULT 0", "stage_retry_at REAL NOT NULL DEFAULT 0"):
                if column.split()[0] not in columns:
                    connection.execute("ALTER TABLE campaigns ADD COLUMN " + column)
            if version and version[0] == "1":
                for row in connection.execute("SELECT * FROM tasks WHERE attempt>0"):
                    task = _decode(row)
                    observation = task.get("observation")
                    connection.execute("UPDATE attempts SET state=?,observation=? WHERE campaign_id=? AND task_id=? AND attempt=?",
                                       (lifecycle.attempt_outcome(task["state"], observation), json.dumps(observation, sort_keys=True) if observation else None,
                                        task["campaign_id"], task["task_id"], task["attempt"]))
            if version is None or version[0] != "3":
                connection.execute("INSERT OR REPLACE INTO meta VALUES('schema_version','3')")
            connection.execute("COMMIT")
        except BaseException:
            if connection.in_transaction:
                connection.execute("ROLLBACK")
            raise
        finally:
            connection.close()
        _prepared.add(key)
    return path


def prepare():
    """Create or migrate the journal now instead of on first use."""
    _ready()


@contextmanager
def _write():
    connection = _connect(_ready())
    try:
        connection.execute("BEGIN IMMEDIATE")
        yield connection
        connection.execute("COMMIT")
    except BaseException:
        if connection.in_transaction:
            connection.execute("ROLLBACK")
        raise
    finally:
        connection.close()


@contextmanager
def _read():
    connection = _connect(_ready())
    try:
        connection.execute("PRAGMA query_only=ON")
        connection.execute("BEGIN")
        yield connection
    finally:
        if connection.in_transaction:
            connection.execute("ROLLBACK")
        connection.close()


def _mine(spec="spec", *, local=False):
    """An SQL condition that keeps the campaigns of this thread's cluster (clusters.of), and its arguments.

    A campaign is laneless (clusters.laneless) when it needs a manual login to a cluster that is not configured.
    One rule for each kind of query:
    - Remote work (admission, capacity, hours, observation, staging, fetch, result staging, checkpoints,
      reclamation, cancel): _mine(). No lane finds a laneless campaign, so it waits for its cluster.
    - Local work that needs only the controller (the Drive upload of results that are already local):
      _mine(local=True). The default lane also does it for laneless campaigns. A remote call inside it refuses at
      once for a laneless campaign or a closed login (cluster_access.one_pass), and the record waits.
    - Protection and counting: no _mine. All campaigns count, with or without a lane. Two matches have a different
      safe direction:
      - Protection from deletion or change (scratch roots, at_root, asset pins, lease holds, upload fences)
        matches by path alone. One match too many only keeps a file longer.
      - Charging (reservations, claims, totals, and their duplicates) matches by storage_identity. A match across
        pools hides a charge."""
    others, host = clusters.others(), f"json_extract({spec},'$.backend.ssh_host')"
    if clusters.current():
        return f"{host}=?", (clusters.current(),)
    default = f"coalesce({host},'') NOT IN ({','.join('?' for _ in others)})"
    if local:
        return default, tuple(others)
    names = clusters.names()
    laneless = (f"(coalesce(json_extract({spec},'$.backend.manual_login'),0)=1 AND"
                f" coalesce({host},'') NOT IN ({','.join('?' for _ in names)}))")
    return f"{default} AND NOT {laneless}", (*others, *names)


def storage_identity(pool, path):
    """The storage that a charge uses: its quota pool and its path. Two pools can use the same path text on
    different file systems, and clusters that share one pool share its count. A location without a pool has
    no known identity (None) and matches nothing, so each of its charges counts."""
    return (pool, path) if pool else None


def _event(connection, campaign_id, task_id, kind, payload=None):
    connection.execute("INSERT INTO events(campaign_id,task_id,kind,payload,created_at) VALUES(?,?,?,?,?)",
                       (campaign_id, task_id, kind, json.dumps(payload or {}, sort_keys=True), now()))


# The time limit and the partitions of the current attempt, which its intent keeps in the receipt column.
_GRANTED = "(SELECT json_extract(a.receipt,'$.granted') FROM attempts a WHERE a.campaign_id=t.campaign_id AND a.task_id=t.task_id AND a.attempt=t.attempt) AS granted"


# The first attempt of the task that ended with TIMEOUT at a granted limit below the declared one, or None.
# The same rule as lifecycle.ran_out_of_shorter_limit for an attempt with a record.
_SHORTENED = ("(SELECT MIN(a.attempt) FROM attempts a WHERE a.campaign_id=t.campaign_id AND a.task_id=t.task_id"
              " AND json_extract(a.observation,'$.state')='TIMEOUT'"
              " AND json_extract(a.receipt,'$.granted.walltime_seconds')<json_extract(t.spec,'$.resources.walltime_seconds')"
              " AND json_extract(a.observation,'$.elapsed_seconds')>=json_extract(a.receipt,'$.granted.walltime_seconds')) AS shortened")


def _decode(row):
    value = dict(row)
    for key in ("spec", "observation", "artifacts", "receipt", "granted", "resources"):
        if value.get(key):
            value[key] = json.loads(value[key])
    return value


def _campaign(con, identity, attempts=None):
    """The campaign row, its task rows, and the named attempt columns, if any, read in one snapshot."""
    row = con.execute("SELECT * FROM campaigns WHERE id=?", (identity,)).fetchone()
    if row is None:
        raise FileNotFoundError(f"unknown campaign: {identity}")
    value = _decode(row)
    value["tasks"] = [_decode(t) for t in con.execute(f"SELECT *,{_GRANTED},{_SHORTENED} FROM tasks t WHERE campaign_id=? ORDER BY rowid", (identity,))]
    if attempts:
        value["attempts"] = [_decode(t) for t in con.execute(f"SELECT {attempts} FROM attempts WHERE campaign_id=? ORDER BY task_id,attempt", (identity,))]
    return value


def read(identity, *, include_files=False):
    """Read the declaration, tasks, attempts and Result cursor in one snapshot.
    Only storage verification and explicit inventory requests need source files.
    """
    safe_id(identity, "campaign_id")
    with _read() as con:
        value = _campaign(con, identity, "*")
        spec = value["spec"]
        if spec.get("backend", {}).keys() & {"managed_storage", "drive"}:
            value["result_archives"] = [_archive(row) for row in con.execute(
                "SELECT * FROM result_archives WHERE campaign_id=? ORDER BY task_id,attempt", (identity,))]
        if "tasks" not in spec:
            spec["tasks"] = [task["spec"] for task in value["tasks"]]
        if include_files:
            bundle = con.execute(
                "SELECT files FROM campaign_bundles JOIN bundle_inventories USING(digest) WHERE campaign_id=?",
                (identity,)
            ).fetchone()
            if bundle is not None:
                spec["bundle_manifest"]["files"] = json.loads(bundle["files"])
        else:
            spec.get("bundle_manifest", {}).pop("files", None)
        value["result_cursor"] = con.execute("SELECT COALESCE(MAX(cursor),0) FROM events WHERE campaign_id=?", (identity,)).fetchone()[0]
        return value


def usage_attempts(project_path, since, limit, offset):
    """Read one page of submitted attempts for a frozen source bundle path."""
    with _read() as con:
        return [_decode(row) for row in con.execute("""
            SELECT a.campaign_id, a.task_id, a.attempt, a.job_id, a.job_name,
                   a.created_at, a.state, a.observation, t.spec,
                   json_extract(c.spec, '$.backend') AS backend,
                   json_extract(c.spec, '$.bundle_manifest.sha256') AS source_sha256
              FROM attempts a
              JOIN tasks t USING(campaign_id, task_id)
              JOIN campaigns c ON c.id = a.campaign_id
             WHERE json_extract(c.spec, '$.bundle.path') = ?
               AND a.job_id IS NOT NULL
               AND COALESCE(unixepoch(json_extract(a.observation, '$.end')),
                            unixepoch(a.created_at)) >= ?
             ORDER BY a.created_at DESC, a.campaign_id, a.task_id, a.attempt DESC
             LIMIT ? OFFSET ?
            """, (project_path, since, limit, offset))]


def result_source(identity, task_id, attempt):
    """Read one task and the requested attempt from the same journal snapshot."""
    safe_id(identity, "campaign_id")
    with _read() as con:
        campaign = con.execute("""
            SELECT json_extract(spec,'$.project_id') AS project_id,
                   json_extract(spec,'$.backend.managed_storage') AS policy
              FROM campaigns WHERE id=?
        """, (identity,)).fetchone()
        if not campaign:
            raise FileNotFoundError(f"unknown campaign: {identity}")
        row = con.execute("SELECT spec,artifacts,attempt FROM tasks WHERE campaign_id=? AND task_id=?",
                          (identity, task_id)).fetchone()
        if not row:
            return None, {}, None
        task = _decode({"spec": row["spec"], "artifacts": row["artifacts"]})
        task.update(project_id=campaign["project_id"], attempt=row["attempt"])
        policy = json.loads(campaign["policy"] or "{}")
        if attempt is not None:
            job = con.execute("SELECT job_name FROM attempts WHERE campaign_id=? AND task_id=? AND attempt=?",
                              (identity, task_id, attempt)).fetchone()
            task["diagnostic_job"] = job[0] if job else None
        record = None
        if policy:
            record = con.execute("""
                SELECT * FROM result_archives WHERE campaign_id=? AND task_id=? AND attempt=?
            """, (identity, task_id, attempt if attempt is not None else task["attempt"])).fetchone()
        return task, policy, _archive(record) if record else None


def worker_read(identity, *, attempt_identities=False):
    """The campaign and task records that one Worker step decides from, in one snapshot, without the
    Result cursor. With attempt_identities, also each attempt's task_id, attempt, job_name, job_id, and
    state, which reconciliation uses to name diagnostics from earlier attempts and to count the
    withdrawn ones; never receipts or observations. Each task carries the "granted" limit of its attempt."""
    safe_id(identity, "campaign_id")
    with _read() as con:
        return _campaign(con, identity, "task_id,attempt,job_name,job_id,state" if attempt_identities else None)


def listing(*, limit=50, after=None, state=None, task_state=None):
    """One page of campaign summaries, ordered by creation time and identity."""
    conditions, arguments = [], []
    with _read() as con:
        if after is not None:
            anchor = con.execute("SELECT created_at FROM campaigns WHERE id=?", (after,)).fetchone()
            if anchor is None:
                raise ValueError("unknown campaign page cursor")
            conditions.append("(created_at,id) < (?,?)")
            arguments.extend((anchor["created_at"], after))
        if state is not None:
            conditions.append("state=?")
            arguments.append(state)
        if task_state is not None:
            conditions.append("id IN (SELECT campaign_id FROM tasks WHERE state=?)")
            arguments.append(task_state)
        where = " WHERE " + " AND ".join(conditions) if conditions else ""
        return [dict(row) for row in con.execute(
            "SELECT id,created_at,state,staged,substr(error,1,128) AS error FROM campaigns" +
            where + " ORDER BY created_at DESC,id DESC LIMIT ?", (*arguments, limit)
        )]


def cluster_of(identity):
    """The lane (clusters.lane) that runs a campaign."""
    with _read() as con:
        row = con.execute("SELECT json_extract(spec,'$.backend.ssh_host') AS ssh_host FROM campaigns WHERE id=?", (identity,)).fetchone()
    if row is None:
        raise FileNotFoundError(f"unknown campaign: {identity}")
    return clusters.of(row)


def campaign_state(identity):
    safe_id(identity, "campaign_id")
    with _read() as con:
        row = con.execute("SELECT id,state FROM campaigns WHERE id=?", (identity,)).fetchone()
    if row is None:
        raise FileNotFoundError(f"unknown campaign: {identity}")
    return dict(row)


def queue(identity):
    """Read cached job observations without rebuilding the campaign declaration."""
    safe_id(identity, "campaign_id")
    active = tuple(sorted(lifecycle.ACTIVE))
    marks = ",".join("?" for _ in active)
    with _read() as con:
        row = con.execute("SELECT id AS campaign_id,state,error FROM campaigns WHERE id=?",
                          (identity,)).fetchone()
        if row is None:
            raise FileNotFoundError(f"unknown campaign: {identity}")
        counts = dict(con.execute("SELECT state,count(*) FROM tasks WHERE campaign_id=? GROUP BY state", (identity,)))
        tasks = [_decode(task) for task in con.execute(
            f"SELECT task_id,job_id,state,observation FROM tasks WHERE campaign_id=? "
            f"AND job_id IS NOT NULL AND state IN ({marks}) ORDER BY rowid", (identity, *active)
        )]
    jobs = []
    for task in tasks:
        observed = task["observation"] or {}
        jobs.append({"task_id": task["task_id"], "job_id": task["job_id"], "state": observed.get("state", task["state"]),
                     **{key: observed.get(key) for key in ("pending_reason", "node_list", "estimated_start", "observed_at")}})
    return {**dict(row), "task_counts": counts, "jobs": jobs,
            "estimate_note": "Slurm start hints can change. Missing estimates remain unknown. This command reads cached controller observations."}


def jobs(*, limit, after=None):
    """A page of Slurm job identities and task state, without declarations or receipts."""
    where = " AND (campaign_id,task_id) > (?,?)" if after is not None else ""
    with _read() as con:
        return [dict(row) for row in con.execute(
            "SELECT campaign_id,task_id,attempt,job_id,job_name,state,substr(error,1,128) AS error "
            "FROM tasks WHERE job_id IS NOT NULL" + where + " ORDER BY campaign_id,task_id LIMIT ?",
            (*(after or ()), limit)
        )]


def identities_excluding(states):
    """Select worker identities, oldest first, without loading historical source manifests."""
    states = tuple(sorted(states))
    placeholders = ",".join("?" for _ in states)
    mine, cluster = _mine()
    with _read() as con:
        return [row[0] for row in con.execute(
            f"SELECT id FROM campaigns WHERE state NOT IN ({placeholders}) AND {mine} ORDER BY created_at,id", (*states, *cluster)
        )]


def _archive(row):
    return {**dict(row), "manifest": json.loads(row["manifest"])}


def request_archive(identity, task_id, attempt, *, state="pending", manifest=()):
    """A terminal observation fences the next attempt until the snapshot is safe locally. Results that the
    controller already collected and verified start as "local", with their receipts."""
    key = identity, task_id, attempt
    with _write() as con:
        con.execute("INSERT OR IGNORE INTO result_archives(campaign_id,task_id,attempt,state,manifest,staged_bytes,updated) "
                    "VALUES(?,?,?,?,?,0,?)",
                    (*key, state, json.dumps(list(manifest)), time.time()))
        return _archive(con.execute(
            "SELECT * FROM result_archives WHERE campaign_id=? AND task_id=? AND attempt=?", key).fetchone())


def archive_queue(states, limit=32, *, due_only=False, local=False):
    """The oldest result records in these states. local: the Drive upload (_mine)."""
    mine, cluster = _mine("(SELECT spec FROM campaigns c WHERE c.id=campaign_id)", local=local)
    with _read() as con:
        return [_archive(row) for row in con.execute(
            f"SELECT * FROM result_archives WHERE state IN ({','.join('?' for _ in states)}) AND retry_at<=? AND {mine}"
            " ORDER BY updated,campaign_id,task_id,attempt LIMIT ?",
            (*states, time.time() if due_only else float("inf"), *cluster, limit))]


def archive_keys(states, *, due_only=False, local=False):
    """The keys of the whole queue of archive_queue, in its order, without the manifests."""
    mine, cluster = _mine("(SELECT spec FROM campaigns c WHERE c.id=campaign_id)", local=local)
    with _read() as con:
        return [tuple(row) for row in con.execute(
            f"SELECT campaign_id,task_id,attempt FROM result_archives WHERE state IN ({','.join('?' for _ in states)})"
            f" AND retry_at<=? AND {mine} ORDER BY updated,campaign_id,task_id,attempt",
            (*states, time.time() if due_only else float("inf"), *cluster))]


def archive_record(key, states, *, due_only=False):
    """One record of archive_keys, or None when it left the queue."""
    with _read() as con:
        row = con.execute(f"SELECT * FROM result_archives WHERE campaign_id=? AND task_id=? AND attempt=?"
                          f" AND state IN ({','.join('?' for _ in states)}) AND retry_at<=?",
                          (*key, *states, time.time() if due_only else float("inf"))).fetchone()
    return _archive(row) if row else None


def update_archive(record, state, *, error=None):
    """Persist each Drive identity before upload. A stale worker cannot undo a later receipt."""
    key = record["campaign_id"], record["task_id"], record["attempt"]
    manifest = record["manifest"]
    size = sum(item["size_bytes"] for item in manifest if not item.get("recovery"))
    updated = time.time()
    failures = (record["failures"] + 1) if error else (record["failures"] if state == record["state"] else 0)
    retry = updated + min(1800, 30 * 2 ** min(failures - 1, 6)) if error else 0
    with _write() as con:
        changed = con.execute("""
            UPDATE result_archives SET state=?,manifest=?,staged_bytes=?,error=?,updated=?,failures=?,retry_at=?
             WHERE campaign_id=? AND task_id=? AND attempt=? AND state=? AND updated=?
        """, (state, json.dumps(manifest), size, error, updated, failures, retry, *key, record["state"], record["updated"]))
        if not changed.rowcount:
            raise Conflict("result archive has changed")
        if state != record["state"] or error != record["error"]:
            _event(con, key[0], key[1], "result-archive", {"attempt": key[2], "state": state, "error": error})
    record.update(state=state, staged_bytes=size, error=error, updated=updated, failures=failures, retry_at=retry)


def reserve_retry_bytes(record, additional):
    """Extend the retained reservation after a retry's measured output passes the locked quota check."""
    key = record["campaign_id"], record["task_id"], record["attempt"]
    with _write() as con:
        changed = con.execute("""
            UPDATE result_archives SET extra_bytes=extra_bytes+?
             WHERE campaign_id=? AND task_id=? AND attempt=? AND state=? AND updated=? AND extra_bytes=?
        """, (additional, *key, record["state"], record["updated"], record["extra_bytes"]))
        if not changed.rowcount:
            raise Conflict("result archive has changed")
        _event(con, key[0], key[1], "result-reservation", {"attempt": key[2], "additional_bytes": additional})
    record["extra_bytes"] += additional


def consumed_result_budget(identity):
    with _read() as con:
        return con.execute("SELECT coalesce(sum(staged_bytes-extra_bytes),0) FROM result_archives WHERE campaign_id=?",
                           (identity,)).fetchone()[0]


def at_root(root):
    """The campaigns at this path. Protection: the path alone (_mine)."""
    with _read() as con:
        return [row["id"] for row in con.execute(
            "SELECT id FROM campaigns WHERE json_extract(spec, '$.backend.remote_root')=?", (root,))]


def _storage_claims():
    states = tuple(sorted(lifecycle.CAMPAIGN_TERMINAL))
    placeholders = ",".join("?" for _ in states)
    with _read() as con:
        return list(con.execute(f"""
            SELECT id, json_extract(spec, '$.backend.quota_pool') AS pool,
                   json_extract(spec, '$.storage_bytes') AS budget,
                   json_extract(spec, '$.backend.remote_root') AS root,
                   json_extract(spec, '$.backend.assets') AS assets,
                   json_extract(spec, '$.backend.managed_storage.results.quota_pool') AS retained_pool,
                   json_extract(spec, '$.result_bytes') AS retained,
                   (SELECT coalesce(sum(staged_bytes-extra_bytes),0) FROM result_archives WHERE campaign_id=c.id) AS consumed,
                   (SELECT replaced FROM staging_claims WHERE campaign_id=c.id) AS replaced
              FROM campaigns c
             WHERE (state NOT IN ({placeholders}) OR id IN (SELECT campaign_id FROM staging_claims)) AND pool IS NOT NULL
        """, states))


def _new_assets(row):
    """The assets of one storage claim that the cache did not have: missing at acceptance, or
    missing later and replaced by the campaign's upload (reserve_replacement)."""
    replaced = json.loads(row["replaced"] or "[]")
    return [asset for asset in json.loads(row["assets"] or "[]") if not asset.get("cache_hit") or asset["sha256"] in replaced]


def active_assets(scratch):
    """The new assets that unfinished campaigns reserved in this scratch location. Charging: storage_identity (_mine)."""
    mine = storage_identity(scratch["quota_pool"], scratch["path"])
    return {asset["sha256"] for row in _storage_claims() if mine and storage_identity(row["pool"], row["root"]) == mine
            for asset in _new_assets(row)}


def active_unity_assets():
    """(root, digest) of each persistent file that an unfinished campaign has frozen."""
    return {(asset["unity_root"], asset["sha256"]) for row in _storage_claims()
            for asset in json.loads(row["assets"] or "[]") if "unity_root" in asset}


def asset_uses(since):
    """The asset digests of unfinished campaigns, and the last start time of each digest used since a time."""
    states = tuple(sorted(lifecycle.CAMPAIGN_TERMINAL))
    marks = ",".join("?" for _ in states)
    limit = datetime.fromtimestamp(max(0, since), timezone.utc).isoformat()
    active, last = set(), {}
    with _read() as con:
        for digest, state, used in con.execute(f"""
            SELECT json_extract(asset.value,'$.sha256'), c.state,
                   unixepoch(coalesce((SELECT max(a.created_at) FROM attempts a WHERE a.campaign_id=c.id), c.created_at))
              FROM campaigns c, json_each(c.spec,'$.backend.assets') asset
             WHERE (c.state NOT IN ({marks}) OR c.created_at>=?
                OR c.id IN (SELECT campaign_id FROM attempts WHERE created_at>=?))
        """, (*states, limit, limit)):
            last[digest] = max(last.get(digest, 0), used)
            if state not in lifecycle.CAMPAIGN_TERMINAL:
                active.add(digest)
    return active, last


def asset_project(digest):
    """The project of the newest campaign that used an asset, or None."""
    with _read() as con:
        row = con.execute("""
            SELECT json_extract(c.spec,'$.project_id') FROM campaigns c, json_each(c.spec,'$.backend.assets') asset
             WHERE json_extract(asset.value,'$.sha256')=? AND json_extract(c.spec,'$.project_id') IS NOT NULL
             ORDER BY c.created_at DESC LIMIT 1
        """, (digest,)).fetchone()
        return row[0] if row else None


def storage_reservations(running=None):
    """The reserved bytes of each quota pool. Clusters that share a file system use one pool name, so this counts
    the campaigns of all clusters. The run files and assets of the campaign `running` are already in the used
    bytes of its pool, so only its remaining result bytes count."""
    reserved, seen = Counter(), set()
    for row in _storage_claims():
        if row["id"] != running:
            reserved[row["pool"]] += row["budget"]
        if row["retained_pool"]:
            reserved[row["retained_pool"]] += max(0, row["retained"] - row["consumed"])
            for asset in _new_assets(row) if row["id"] != running else ():
                key = storage_identity(row["pool"], row["root"]), asset["sha256"]
                if key not in seen:
                    reserved[row["pool"]] += asset["size_bytes"]
                    seen.add(key)
    return dict(reserved)


def storage_references():
    """Campaign state by identity, and the bundle digests that unfinished campaigns still need.
    Reads the covering index for states and decodes no declaration."""
    terminal = tuple(sorted(lifecycle.CAMPAIGN_TERMINAL))
    placeholders = ",".join("?" for _ in terminal)
    with _read() as con:
        states = dict(con.execute("SELECT id, state FROM campaigns"))
        pinned = {digest for (digest,) in con.execute(
            f"SELECT json_extract(spec, '$.bundle_manifest.sha256') FROM campaigns WHERE state NOT IN ({placeholders})"
            " OR id IN (SELECT campaign_id FROM staging_claims)", terminal)
            if digest}
    return states, pinned


def run_seconds(model_class):
    """How long each completed task of this model class ran on this thread's cluster."""
    mine, cluster = _mine("(SELECT spec FROM campaigns c WHERE c.id=t.campaign_id)")
    with _read() as con:
        return [seconds for (seconds,) in con.execute(
            "SELECT json_extract(observation,'$.elapsed_seconds') AS seconds FROM tasks t WHERE state=? AND seconds>0"
            f" AND json_extract(spec,'$.model_class')=? AND {mine}", (lifecycle.COMPLETED, model_class, *cluster))]


def tasks_in_states(states):
    """Read capacity evidence without decoding campaign bundles or results. Each task row also carries
    "campaign_backend", its campaign's frozen backend settings, and "attempt_created_at"."""
    states = tuple(sorted(states))
    placeholders = ",".join("?" for _ in states)
    mine, cluster = _mine("(SELECT spec FROM campaigns c WHERE c.id=t.campaign_id)")
    with _read() as con:
        rows = [_decode(row) for row in con.execute(
            f"SELECT *,(SELECT created_at FROM attempts a WHERE a.campaign_id=t.campaign_id AND a.task_id=t.task_id"
            f" AND a.attempt=t.attempt) AS attempt_created_at,{_GRANTED} FROM tasks t WHERE state IN ({placeholders}) AND {mine} ORDER BY rowid",
            (*states, *cluster)
        )]
        backends = {identity: json.loads(backend or "{}") for identity, backend in con.execute(
            f"SELECT id,json_extract(spec,'$.backend') FROM campaigns WHERE id IN"
            f" (SELECT campaign_id FROM tasks WHERE state IN ({placeholders}))", states
        )}
    for row in rows:
        row["campaign_backend"] = backends[row["campaign_id"]]
    return rows


def attempts_for_hours(survey):
    """The attempts that a survey of the hours that started at `survey` can leave out: the current attempt of each
    task in Slurm, and each attempt that the controller first saw run or end after that time (observation seen_at)."""
    states = tuple(sorted(lifecycle.IN_SLURM))
    mine, cluster = _mine("(SELECT spec FROM campaigns c WHERE c.id=t.campaign_id)")
    with _read() as con:
        return [_decode(row) for row in con.execute(
            "SELECT json_extract(t.spec,'$.resources') AS resources,json_extract(a.receipt,'$.granted') AS granted,a.observation"
            " FROM attempts a JOIN tasks t ON t.campaign_id=a.campaign_id AND t.task_id=a.task_id"
            f" WHERE {mine} AND (a.attempt=t.attempt AND t.state IN ({','.join('?' for _ in states)})"
            " OR unixepoch(json_extract(a.observation,'$.seen_at'))>=unixepoch(?))", (*cluster, *states, survey))]


def results(identity, after=0, limit=100):
    safe_id(identity, "campaign_id")
    with _read() as con:
        if con.execute("SELECT 1 FROM campaigns WHERE id=?", (identity,)).fetchone() is None:
            raise FileNotFoundError(f"unknown campaign: {identity}")
        rows = [dict(row) for row in con.execute("SELECT * FROM events WHERE campaign_id=? AND cursor>? ORDER BY cursor LIMIT ?", (identity, after, max(1, min(limit, 1000))))]
    for row in rows:
        row["payload"] = json.loads(row["payload"])
    return {"campaign_id": identity, "events": rows, "next_cursor": rows[-1]["cursor"] if rows else after}


def _check(state, updates):
    if state not in lifecycle.TASK_STATES:
        raise ValueError("unknown task state")
    allowed = {"attempt", "job_id", "job_name", "eligible_at", "error", "observation", "artifacts"}
    if updates.keys() - allowed:
        raise ValueError("unknown task update")


def _transition(con, identity, task_id, state, updates):
    columns = ",".join(dict.fromkeys(("state", "attempt", "job_id", "observation", *updates)))
    row = con.execute(f"SELECT {columns} FROM tasks WHERE campaign_id=? AND task_id=?", (identity, task_id)).fetchone()
    if row is None:
        raise FileNotFoundError(f"unknown campaign task: {identity}/{task_id}")
    previous = _decode(row)
    publish = previous["state"] != state or any(
        key != "observation" and previous.get(key) != value for key, value in updates.items()
    )
    if "observation" in updates:
        before, after = previous.get("observation") or {}, updates["observation"] or {}
        meaningful = ("state", "job_id", "pending_reason", "estimated_start", "node_list", "exit_code", "fetch_attempts")
        publish = publish or any(before.get(key) != after.get(key) for key in meaningful)
    data = {"state": state, **updates}
    for key in ("observation", "artifacts"):
        if key in data:
            data[key] = json.dumps(data[key], sort_keys=True)
    con.execute(f"UPDATE tasks SET {','.join(k+'=?' for k in data)} WHERE campaign_id=? AND task_id=?", (*data.values(), identity, task_id))
    if publish:
        _event(con, identity, task_id, state, updates)
    current = {**previous, "state": state, **updates}
    observation = current.get("observation")
    con.execute("UPDATE attempts SET job_id=?,state=?,observation=? WHERE campaign_id=? AND task_id=? AND attempt=?",
                (current.get("job_id"), lifecycle.attempt_outcome(state, observation),
                 json.dumps(observation, sort_keys=True) if observation else None,
                 identity, task_id, current["attempt"]))


def record_transition(identity, task_id, state, **updates):
    _check(state, updates)
    with _write() as con:
        _transition(con, identity, task_id, state, updates)


def record_uncertain_close(identity, task_id, attempt, job_name, operator, reason, step):
    with _write() as con:
        row = con.execute("SELECT state,attempt,job_name,job_id FROM tasks WHERE campaign_id=? AND task_id=?",
                          (identity, task_id)).fetchone()
        if row is None or tuple(row) != (lifecycle.UNCERTAIN, attempt, job_name, None):
            raise Conflict("this is no longer the task's uncertain attempt")
        _transition(con, identity, task_id, step.state, step.fields)
        _event(con, identity, task_id, "uncertain_closed",
               {"attempt": attempt, "job_name": job_name, "operator": operator, "reason": reason})


def bind_observed(model_class, observed):
    """Bind the devices that the Model class's first accepted result reported (hardware_class.observed text)."""
    with _write() as con:
        lock = con.execute("SELECT observed FROM hardware_locks WHERE model_class=?", (model_class,)).fetchone()
        if lock is None:
            raise Conflict("hardware class has no durable lock")
        if hardware_class.observed_differs(lock[0], observed):
            raise Conflict("observed GPU model or memory differs from this hardware class")
        con.execute("UPDATE hardware_locks SET observed=? WHERE model_class=?", (observed, model_class))


def prior_acceptance(identity, model_classes):
    with _read() as con:
        row = con.execute("SELECT request_hash FROM campaigns WHERE id=?", (identity,)).fetchone()
        locked = {}
        for model_class in dict.fromkeys(model_classes):
            previous = con.execute("SELECT fingerprint FROM hardware_locks WHERE model_class=?", (model_class,)).fetchone()
            if previous:
                locked[model_class] = previous[0]
        return (row[0] if row else None), locked


def _compact_declaration(specification):
    compact = {key: value for key, value in specification.items() if key != "tasks"}
    compact["bundle_manifest"] = {key: value for key, value in specification["bundle_manifest"].items() if key != "files"}
    return json.dumps(compact, sort_keys=True)


def _register_bundle(con, identity, manifest, legacy_archive_sha=None):
    con.execute("INSERT OR IGNORE INTO bundle_inventories VALUES(?,?)",
                (manifest["sha256"], json.dumps(manifest["files"], sort_keys=True, separators=(",", ":"))))
    con.execute("INSERT INTO campaign_bundles VALUES(?,?,?)", (identity, manifest["sha256"], legacy_archive_sha))


def bundle_reference(identity):
    """Read the small reference used to choose a staging path."""
    with _read() as con:
        row = con.execute("SELECT digest,legacy_archive_sha FROM campaign_bundles WHERE campaign_id=?", (identity,)).fetchone()
        return dict(row) if row else None


def bundle_files(digest):
    with _read() as con:
        row = con.execute("SELECT files FROM bundle_inventories WHERE digest=?", (digest,)).fetchone()
    if row is None:
        raise FileNotFoundError("bundle inventory is missing")
    return json.loads(row["files"])


def import_bundle(identity, specification, request_hash, legacy_archive_sha):
    """Attach a verified inventory to an accepted legacy campaign without accepting it again."""
    with _write() as con:
        row = con.execute("SELECT request_hash FROM campaigns WHERE id=?", (identity,)).fetchone()
        if row is None or row["request_hash"] != request_hash:
            raise Conflict("legacy campaign identity changed during import")
        if con.execute("SELECT 1 FROM campaign_bundles WHERE campaign_id=?", (identity,)).fetchone():
            return False
        _register_bundle(con, identity, specification["bundle_manifest"], legacy_archive_sha)
        con.execute("UPDATE campaigns SET spec=? WHERE id=?", (_compact_declaration(specification), identity))
    return True


def storage_page(limit, after=None, *, identity=None):
    """Inspect a legacy or current journal without setting up or migrating its schema."""
    path = _path()
    if not path.is_file():
        raise FileNotFoundError("campaign journal does not exist")
    con = sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=30)
    con.row_factory = sqlite3.Row
    try:
        con.execute("BEGIN")
        registered = con.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='campaign_bundles'").fetchone()
        join = " LEFT JOIN campaign_bundles b ON b.campaign_id=c.id" if registered else ""
        fields = "b.digest,b.legacy_archive_sha" if registered else "NULL AS digest,NULL AS legacy_archive_sha"
        where, arguments = "", (limit,)
        if identity is not None:
            where, arguments = " WHERE c.id = ?", (identity, limit)
        elif after is not None:
            where, arguments = " WHERE c.id > ?", (after, limit)
        return [dict(row) for row in con.execute(
            f"SELECT c.id,c.state,{fields} FROM campaigns c{join}{where} ORDER BY c.id LIMIT ?", arguments
        )]
    finally:
        con.close()


def known_campaigns():
    path = _path()
    con = sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=30)
    try:
        return {identity for (identity,) in con.execute("SELECT id FROM campaigns")}
    finally:
        con.close()


def referenced_objects():
    """All stored bundle inventories retain their bytes, including terminal campaigns."""
    with _read() as con:
        return {row[0] for row in con.execute(
            "SELECT json_extract(entry.value,'$.sha256') FROM bundle_inventories, json_each(files) entry"
        )}


def accept(identity, specification, request_hash, hardware_locks, event, *, bundle_published=False):
    with _write() as con:
        for model_class, fingerprint in hardware_locks:
            con.execute("INSERT OR IGNORE INTO hardware_locks(model_class,fingerprint) VALUES(?,?)", (model_class, fingerprint))
        declaration = _compact_declaration(specification) if bundle_published else json.dumps(specification, sort_keys=True)
        con.execute("INSERT INTO campaigns(id,spec,request_hash,state,created_at) VALUES(?,?,?,?,?)",
                    (identity, declaration, request_hash, lifecycle.ACCEPTED, now()))
        if bundle_published:
            _register_bundle(con, identity, specification["bundle_manifest"])
        for task in specification["tasks"]:
            con.execute("INSERT INTO tasks(campaign_id,task_id,spec,state) VALUES(?,?,?,?)", (identity, task["task_id"], json.dumps(task, sort_keys=True), lifecycle.WAITING))
        _event(con, identity, None, lifecycle.ACCEPTED, event)


def record_intent(identity, task_id, step, granted=None):
    """Record the attempt row, the task state, and the Result event in one transaction.
    The event carries only the attempt number and the job name. granted, the time limit and the partitions of
    the job, goes into the receipt column, so the journal schema does not change and older versions can read it."""
    _check(step.state, step.fields)
    fields = step.fields
    attempt, name = fields["attempt"], fields["job_name"]
    with _write() as con:
        recorded = con.execute("""
            INSERT INTO attempts(campaign_id,task_id,attempt,job_name,state,created_at,receipt) VALUES(?,?,?,?,?,?,?)
                ON CONFLICT(campaign_id,task_id,attempt) DO UPDATE SET state=excluded.state,created_at=excluded.created_at,receipt=excluded.receipt
             WHERE state=? AND job_id IS NULL AND job_name=excluded.job_name
        """, (identity, task_id, attempt, name, lifecycle.attempt_outcome(step.state, None), now(),
              json.dumps({"granted": granted}) if granted else None, lifecycle.REJECTED))
        if not recorded.rowcount:
            raise Conflict("the attempt already has a submission intent")
        con.execute("UPDATE tasks SET attempt=?,job_name=?,job_id=?,state=?,error=?,observation=?,eligible_at=? WHERE campaign_id=? AND task_id=?", (attempt, name, fields["job_id"], step.state, fields["error"], fields["observation"], fields["eligible_at"], identity, task_id))
        _event(con, identity, task_id, step.state, {"attempt": attempt, "job_name": name})


def record_submission(identity, task_id, attempt, receipt, step):
    """A step back to waiting restores the task as it was before the intent, because no job used the attempt.
    The next intent replaces the refused attempt row, so a full Slurm limit never uses up max_attempts."""
    _check(step.state, step.fields)
    with _write() as con:
        _transition(con, identity, task_id, step.state, step.fields)
        con.execute("UPDATE attempts SET receipt=CASE WHEN json_extract(receipt,'$.granted') IS NULL THEN ?1"
                    " ELSE json_set(?1,'$.granted',json(json_extract(receipt,'$.granted'))) END WHERE campaign_id=? AND task_id=? AND attempt=?",
                    (json.dumps(receipt), identity, task_id, attempt))
        if step.state == lifecycle.WAITING:
            con.execute("UPDATE attempts SET state=? WHERE campaign_id=? AND task_id=? AND attempt=?",
                        (lifecycle.REJECTED, identity, task_id, attempt))
            con.execute("UPDATE tasks SET attempt=attempt-1,(job_name,job_id,observation)=(SELECT job_name,job_id,observation FROM attempts "
                        "WHERE campaign_id=tasks.campaign_id AND task_id=tasks.task_id AND attempt=tasks.attempt-1) WHERE campaign_id=? AND task_id=?",
                        (identity, task_id))


def record_diagnostics(identity, task_id, diagnostics):
    with _write() as con:
        row = con.execute("SELECT artifacts FROM tasks WHERE campaign_id=? AND task_id=?", (identity, task_id)).fetchone()
        metadata = json.loads(row[0]) if row and row[0] else {"files": [], "complete": False}
        if metadata.get("controller_files") == diagnostics:
            return False
        metadata["controller_files"] = diagnostics
        con.execute("UPDATE tasks SET artifacts=? WHERE campaign_id=? AND task_id=?",
                    (json.dumps(metadata, sort_keys=True), identity, task_id))
        _event(con, identity, task_id, "diagnostics_available", {"controller_files": diagnostics})
        return True


def roll_up(identity):
    safe_id(identity, "campaign_id")
    with _write() as con:
        row = con.execute("SELECT state,json_extract(spec,'$.work_pool') FROM campaigns WHERE id=?", (identity,)).fetchone()
        if row is None:
            raise FileNotFoundError(f"unknown campaign: {identity}")
        states = [task[0] for task in con.execute("SELECT state FROM tasks WHERE campaign_id=? ORDER BY rowid", (identity,))]
        state = lifecycle.campaign_state(row[0], states, pool=bool(row[1]))
        if row[1] and row[0] != lifecycle.CANCELLING and lifecycle.pool_finished(states):
            state = lifecycle.CANCELLING
        if state is not None:
            con.execute("UPDATE campaigns SET state=? WHERE id=?", (state, identity))
            _event(con, identity, None, state)
        return state


def record_cancel_request(identity, state):
    with _write() as con:
        con.execute("UPDATE campaigns SET state=?,stage_failures=0,stage_retry_at=0 WHERE id=?", (state, identity))
        _event(con, identity, None, state)


ERROR_STEPS = ("reconcile", "placement", "stage", "scratch_lease", "admission")


def error_step(error):
    """The Worker step a campaign error belongs to, or None. Text without a known
    step prefix predates the prefixes and belongs to reconcile."""
    if not error:
        return None
    step, separator, _ = error.partition(": ")
    return step if separator and step in ERROR_STEPS else "reconcile"


def record_campaign_error(identity, step, message):
    """Show a failed Worker step on the campaign as "<step>: <message>".
    Returns True when the stored error changed."""
    if step not in ERROR_STEPS:
        raise ValueError("unknown worker step")
    text = f"{step}: {message}"
    with _write() as con:
        if con.execute("UPDATE campaigns SET error=? WHERE id=? AND error IS NOT ?", (text, identity, text)).rowcount:
            return True
        if con.execute("SELECT 1 FROM campaigns WHERE id=?", (identity,)).fetchone() is None:
            raise FileNotFoundError(f"unknown campaign: {identity}")
        return False


def clear_campaign_error(identity, error):
    """Clear the campaign error only if it is still exactly this text."""
    with _write() as con:
        con.execute("UPDATE campaigns SET error=NULL WHERE id=? AND error=?", (identity, error))


ABANDONED = -1
_OPEN = tuple(sorted(lifecycle.CAMPAIGN_TERMINAL | {lifecycle.CANCELLING}))
_IS_OPEN = f"state NOT IN ({','.join('?' for _ in _OPEN)})"


def staging_queue(now):
    """Campaigns that can upload now, by the time each became ready: its acceptance, or the end of
    its last backoff. So no campaign waits without limit, neither a new one behind uploads that keep
    failing nor a retry behind a stream of new campaigns."""
    mine, cluster = _mine()
    with _read() as con:
        rows = con.execute(f"SELECT id,created_at,stage_retry_at FROM campaigns WHERE {_IS_OPEN} AND staged=0"
                           f" AND stage_retry_at<=? AND id NOT IN (SELECT campaign_id FROM staging_claims) AND {mine}",
                           (*_OPEN, now, *cluster))
        ready = [(max(datetime.fromisoformat(row["created_at"]).timestamp(), row["stage_retry_at"]), row["created_at"], row["id"])
                 for row in rows]
    return [identity for _, _, identity in sorted(ready)]


def claim_staging(identity, slot, started, fences=()):
    """Start an upload. Returns False when the campaign cannot upload any more, or when another
    upload already writes one of the same remote files. fences: the remote lock files that the
    writers of this upload hold. The claim keeps the campaign's storage counted, whatever the
    campaign state, until release_staging or record_staged."""
    with _write() as con:
        held = {fence for (value,) in con.execute("SELECT fences FROM staging_claims") for fence in json.loads(value)}
        if held.intersection(fences):
            return False
        return con.execute(
            f"INSERT INTO staging_claims(campaign_id,slot,started,fences) SELECT id,?,?,? FROM campaigns WHERE id=? AND {_IS_OPEN}"
            " AND staged=0 AND id NOT IN (SELECT campaign_id FROM staging_claims)",
            (slot, started, json.dumps(list(fences)), identity, *_OPEN)).rowcount == 1


def staging_claims():
    """The upload claims by campaign: slot (or ABANDONED), started, replaced, processes ([group id, kernel start
    time] pairs), fences (remote lock files), the campaign's remote_root, and mine: whether this thread's cluster
    runs the campaign. The claims of all clusters are here, because a claim protects files."""
    mine, cluster = _mine("c.spec")
    with _read() as con:
        rows = con.execute("SELECT s.*,json_extract(c.spec,'$.backend.remote_root') AS remote_root"
                           f",{mine} AS mine FROM staging_claims s JOIN campaigns c ON c.id=s.campaign_id", cluster)
        return {row["campaign_id"]: {**dict(row), "processes": json.loads(row["processes"]),
                                     "fences": json.loads(row["fences"])} for row in rows}


def add_staging_process(identity, pid, start):
    """A local process group of the upload started. The kernel start time tells it from a later
    process with the same number."""
    with _write() as con:
        con.execute("UPDATE staging_claims SET processes=json_insert(processes,'$[#]',json_array(?,?)) WHERE campaign_id=?",
                    (pid, start, identity))


def reserve_replacement(identity, digest, fence):
    """The upload also writes a cached asset that disappeared. Until the claim ends, the campaign
    counts it like an asset that was missing at acceptance."""
    with _write() as con:
        con.execute("UPDATE staging_claims SET replaced=json_insert(replaced,'$[#]',?),fences=json_insert(fences,'$[#]',?) WHERE campaign_id=?",
                    (digest, fence, identity))


def abandon_staging(identity):
    """The upload has no owner and no local process any more. A remote process can still write, so
    the claim stays until any Stager sees that each fence is free."""
    with _write() as con:
        con.execute("UPDATE staging_claims SET slot=? WHERE campaign_id=?", (ABANDONED, identity))


def release_staging(identity):
    """Every writer of the upload stopped."""
    with _write() as con:
        con.execute("DELETE FROM staging_claims WHERE campaign_id=?", (identity,))


def record_stage_failure(identity, message, now, base_seconds, cap_seconds):
    """Show a failed upload as the "stage: <message>" error and start its backoff: base_seconds,
    doubled for each failure in a row, at most cap_seconds. Returns True when the stored error
    changed, or None when the campaign is no longer open, which records nothing."""
    text = f"stage: {message}"
    with _write() as con:
        row = con.execute(f"SELECT error,stage_failures FROM campaigns WHERE id=? AND {_IS_OPEN}", (identity, *_OPEN)).fetchone()
        if row is None:
            return None
        wait = min(cap_seconds, base_seconds * 2 ** min(row["stage_failures"], 32))
        con.execute("UPDATE campaigns SET error=?,stage_failures=stage_failures+1,stage_retry_at=? WHERE id=?",
                    (text, now + wait, identity))
        return row["error"] != text


def record_staged(identity, evidence):
    """The upload succeeded, so all its writers ended: release its claim. Returns False, and records
    no staging, when a cancel came first. This commit also resolves a stage error and its backoff,
    so a crash right after it cannot leave one that nothing would clear."""
    with _write() as con:
        con.execute("DELETE FROM staging_claims WHERE campaign_id=?", (identity,))
        staged = con.execute("UPDATE campaigns SET staged=1,stage_failures=0,stage_retry_at=0,error=CASE WHEN substr(error,1,7)='stage: '"
                             f" THEN NULL ELSE error END WHERE id=? AND {_IS_OPEN}", (identity, *_OPEN)).rowcount == 1
        if staged:
            _event(con, identity, None, "source_staged", evidence)
        return staged


def record_task_error(identity, task_id, message):
    with _write() as con:
        con.execute("UPDATE tasks SET error=? WHERE campaign_id=? AND task_id=?", (message, identity, task_id))


def project_archives(project_id, after, limit):
    with _read() as con:
        return [_archive(row) for row in con.execute("""
            SELECT r.rowid AS cursor,r.*,
                   json_extract(c.spec,'$.backend.managed_storage.result_storage') AS destination
              FROM result_archives r JOIN campaigns c ON c.id=r.campaign_id
             WHERE json_extract(c.spec,'$.project_id')=? AND r.rowid>?
             ORDER BY r.rowid LIMIT ?
        """, (project_id, after, limit))]
