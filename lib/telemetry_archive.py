"""The Telemetry archive: `summaries.db`.

This module owns the schema and the `ensure` step, the dated tables and how a
day's rows are selected (`task_accounting` rows go with their day's `task_run`
rows), the per-day summary backup, the local retention prune, and the archive
reads. Rollup computes rows from raw days and is the one other writer.
Readers open the database read-only. Stdlib only; imports no controller or
rollup code.
"""

from __future__ import annotations

import json
import sqlite3

from lib import paths


SCHEMA = """
CREATE TABLE IF NOT EXISTS hourly_resource(
  resource_kind TEXT, resource_id TEXT, hour_utc TEXT,
  util_min REAL, util_mean REAL, util_max REAL, util_p95 REAL,
  free_ratio REAL, samples INTEGER,
  PRIMARY KEY(resource_kind, resource_id, hour_utc));
CREATE TABLE IF NOT EXISTS daily_resource(
  resource_kind TEXT, resource_id TEXT, day_utc TEXT,
  free_seconds_total REAL, longest_free_window_s INTEGER,
  outage_count INTEGER, preemption_count INTEGER, samples INTEGER,
  PRIMARY KEY(resource_kind, resource_id, day_utc));
CREATE TABLE IF NOT EXISTS task_run(
  job_id TEXT PRIMARY KEY, project TEXT, campaign TEXT, skill TEXT, hardware TEXT,
  submit TEXT, start TEXT, "end" TEXT, elapsed_s REAL, wait_s REAL,
  cpu_eff REAL, mem_eff REAL, max_rss_mb REAL, state TEXT,
  exit_code INTEGER, day_utc TEXT, partition TEXT);
CREATE TABLE IF NOT EXISTS task_accounting(
  job_id TEXT PRIMARY KEY, user TEXT, account TEXT, node_list TEXT,
  job_name TEXT, qos TEXT, constraints TEXT, accounting_version INTEGER,
  details_json TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS task_accounting_user ON task_accounting(user);
CREATE INDEX IF NOT EXISTS task_accounting_account ON task_accounting(account);
CREATE TABLE IF NOT EXISTS events(
  ts TEXT, event TEXT, resource_id TEXT, job_id TEXT, detail TEXT,
  PRIMARY KEY(ts, event, resource_id, job_id, detail));
CREATE TABLE IF NOT EXISTS day_index(
  day_utc TEXT PRIMARY KEY, slots_ingested INTEGER, rows_emitted INTEGER,
  events_promoted INTEGER, task_runs_promoted INTEGER,
  fully_summarised INTEGER, first_seen_utc TEXT, last_rollup_utc TEXT);
CREATE TABLE IF NOT EXISTS meta(key TEXT PRIMARY KEY, value TEXT);
"""

# Covers completed_runs, so a placement never scans task_run.
HISTORY_INDEX = ("CREATE INDEX IF NOT EXISTS task_run_history"
                 " ON task_run(partition, hardware, day_utc, wait_s, elapsed_s, max_rss_mb) WHERE state='COMPLETED'")


# The dated tables and the column that holds each row's UTC day.
DATED_TABLES = {
    "hourly_resource": "hour_utc",
    "daily_resource": "day_utc",
    "task_run": "day_utc",
    "events": "ts",
    "day_index": "day_utc",
}


def ensure(conn) -> None:
    """Create missing tables and indexes and add task_run columns an older rollup lacked.

    On a current archive this writes nothing.
    """
    conn.executescript(SCHEMA)
    conn.execute("DROP TABLE IF EXISTS task_profile")
    have = {r[1] for r in conn.execute("PRAGMA table_info(task_run)")}
    if "partition" not in have:
        conn.execute("ALTER TABLE task_run ADD COLUMN partition TEXT")
    if "campaign" not in have:
        conn.execute("ALTER TABLE task_run ADD COLUMN campaign TEXT")
    conn.execute(HISTORY_INDEX)  # after the columns it names exist


def pctl(values: list[float], q: float) -> float | None:
    if not values:
        return None
    s = sorted(values)
    if len(s) == 1:
        return round(float(s[0]), 6)
    pos = q * (len(s) - 1)
    lo = int(pos)
    hi = min(lo + 1, len(s) - 1)
    return round(s[lo] + (s[hi] - s[lo]) * (pos - lo), 6)


def _accounting_of_days(count: int) -> str:
    """Select accounting whose job has a task_run on the given days."""
    return ("job_id IN (SELECT job_id FROM task_run WHERE substr(day_utc,1,10) IN ("
            + ",".join("?" * count) + "))")


def _has_accounting(con) -> bool:
    """An archive that predates enriched accounting has no such table."""
    return con.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='task_accounting'"
    ).fetchone() is not None


def _copy_rows(archive, rows, table) -> int:
    insert = f"INSERT INTO {table} VALUES({','.join('?' * len(rows.description))})"
    count = 0
    while batch := rows.fetchmany(1000):
        archive.executemany(insert, batch)
        count += len(batch)
    return count


def dated_days_before(con, cutoff: str) -> set[str]:
    """Every distinct day value before `cutoff` in the dated tables."""
    found: set[str] = set()
    for table, column in DATED_TABLES.items():
        rows = con.execute(
            f"SELECT DISTINCT substr({column},1,10) FROM {table} "
            f"WHERE substr({column},1,10) < ?", (cutoff,),
        )
        found.update(day for (day,) in rows)
    return found


def write_day(live, archive, day: str, orphan_ids=()) -> int:
    """Copy `day` from `live` into the empty per-day database `archive`.

    Copies the day's rows of every dated table, the day's accounting rows and
    the accounting rows named in `orphan_ids`, the live meta with
    `archive_day`. Returns the number of
    dated and accounting rows copied. The caller commits.
    """
    count = 0
    for table, column in DATED_TABLES.items():
        schema = live.execute(
            "SELECT sql FROM sqlite_master WHERE type='table' AND name=?",
            (table,),
        ).fetchone()[0]
        archive.execute(schema)
        rows = live.execute(
            f"SELECT * FROM {table} WHERE substr({column},1,10)=?", (day,),
        )
        count += _copy_rows(archive, rows, table)
    if _has_accounting(live):
        archive.execute(live.execute(
            "SELECT sql FROM sqlite_master WHERE type='table' AND name='task_accounting'"
        ).fetchone()[0])
        count += _copy_rows(archive, live.execute(
            f"SELECT * FROM task_accounting WHERE {_accounting_of_days(1)}", (day,)
        ), "task_accounting")
        for start in range(0, len(orphan_ids), 500):
            chunk = orphan_ids[start:start + 500]
            marks = ",".join("?" * len(chunk))
            count += _copy_rows(archive, live.execute(
                f"SELECT * FROM task_accounting WHERE job_id IN ({marks})", chunk
            ), "task_accounting")
    archive.execute("CREATE TABLE meta(key TEXT PRIMARY KEY, value TEXT)")
    archive.executemany("INSERT INTO meta VALUES(?,?)", live.execute(
        "SELECT key, value FROM meta"
    ))
    archive.execute(
        "INSERT OR REPLACE INTO meta VALUES('archive_day',?)", (day,)
    )
    return count


def orphan_accounting(con) -> set[str]:
    """Accounting job ids that have no task_run row."""
    if not _has_accounting(con):
        return set()
    return {job for (job,) in con.execute(
        "SELECT job_id FROM task_accounting WHERE job_id NOT IN (SELECT job_id FROM task_run)"
    )}


def task_run_job_ids(con) -> set[str]:
    """Every task_run job id (used on a decompressed per-day backup)."""
    return {job for (job,) in con.execute("SELECT job_id FROM task_run")}


def prune_days(con, days: list[str], orphan_ids=()) -> None:
    """Delete `days` and their accounting. The caller commits."""
    accounting = _has_accounting(con)
    for batch_start in range(0, len(days), 500):
        batch = days[batch_start:batch_start + 500]
        marks = ",".join("?" * len(batch))
        if accounting:
            # Before task_run: the selection needs that day's task rows.
            con.execute(f"DELETE FROM task_accounting WHERE {_accounting_of_days(len(batch))}", batch)
        for table, column in DATED_TABLES.items():
            con.execute(
                f"DELETE FROM {table} WHERE substr({column},1,10) IN ({marks})",
                batch,
            )
    for start in range(0, len(orphan_ids) if accounting else 0, 500):
        chunk = orphan_ids[start:start + 500]
        marks = ",".join("?" * len(chunk))
        con.execute(f"DELETE FROM task_accounting WHERE job_id IN ({marks}) AND job_id NOT IN (SELECT job_id FROM task_run)", chunk)


def is_fully_summarised(day: str) -> bool:
    """True iff summaries.db has a day_index row for `day` with fully_summarised=1."""
    db = paths.summaries_db()
    if not db.exists():
        return False
    try:
        con = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
        try:
            row = con.execute(
                "SELECT fully_summarised FROM day_index WHERE day_utc=?", (day,)
            ).fetchone()
        finally:
            con.close()
    except sqlite3.Error:
        # Missing table, corrupt/truncated DB, or any open failure: this helper
        # gates deletion, so fail safe to "not summarised" rather than raise.
        return False
    return bool(row and row[0])


def historical_accounting(*, user=None, account=None, partition=None, gpu_type=None,
                          since=None, until=None, limit=100, offset=0) -> list[dict]:
    """Read a bounded history page. Time filters use UTC Slurm Submit timestamps."""
    db = paths.summaries_db()
    if not db.exists():
        return []
    limit, offset = min(max(int(limit), 1), 1000), max(int(offset), 0)
    conditions, arguments = [], []
    for column, value in (("a.user", user), ("a.account", account),
                          ("t.partition", partition), ("t.hardware", gpu_type)):
        if value is not None:
            conditions.append(f"{column}=?")
            arguments.append(value)
    for operator, value in ((">=", since), ("<", until)):
        if value is not None:
            conditions.append(f"t.submit{operator}?")
            arguments.append(value)
    where = " WHERE " + " AND ".join(conditions) if conditions else ""
    try:
        con = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
        try:
            rows = con.execute(
                "SELECT a.details_json FROM task_accounting a JOIN task_run t USING(job_id)"
                + where + " ORDER BY t.submit DESC,a.job_id LIMIT ? OFFSET ?",
                [*arguments, limit, offset],
            ).fetchall()
        finally:
            con.close()
        return [json.loads(raw) for (raw,) in rows]
    except (sqlite3.Error, ValueError):
        return []


def completed_runs(partition, hardware):
    """(wait_s, elapsed_s, max_rss_mb) of the newest 500 COMPLETED runs of 30 days.

    None when summaries.db is absent or task_run lacks the needed columns.
    A SQLite error propagates to the caller.
    """
    database = paths.summaries_db()
    if not database.is_file():
        return None
    con = sqlite3.connect(f"file:{database}?mode=ro", uri=True)
    try:
        fields = {row[1] for row in con.execute("PRAGMA table_info(task_run)")}
        if not {"partition", "hardware", "wait_s", "elapsed_s", "state"} <= fields:
            return None
        rss = "max_rss_mb" if "max_rss_mb" in fields else "NULL"
        date_filter = " AND day_utc>=date('now','-30 days')" if "day_utc" in fields else ""
        return con.execute(f"SELECT wait_s,elapsed_s,{rss} FROM task_run WHERE partition=? AND hardware=? AND state='COMPLETED'{date_filter} ORDER BY rowid DESC LIMIT 500", (partition, hardware)).fetchall()
    finally:
        con.close()

def read_meta() -> dict | None:
    """The meta key/value pairs; None when summaries.db is absent or unreadable."""
    db = paths.summaries_db()
    if not db.exists():
        return None
    try:
        con = sqlite3.connect(f"file:{db}?mode=ro", uri=True)
        try:
            return dict(con.execute("SELECT key, value FROM meta").fetchall())
        finally:
            con.close()
    except sqlite3.Error:
        return None
