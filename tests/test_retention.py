import gzip
import sqlite3
import subprocess
import sys
import tarfile
from datetime import date
from pathlib import Path

import pytest

from lib import local_retention, paths, retention, telemetry_archive

REPO_ROOT = Path(__file__).resolve().parent.parent

def _seed_day(day, fully):
    con = sqlite3.connect(paths.summaries_db())
    telemetry_archive.ensure(con)
    con.execute("INSERT OR REPLACE INTO day_index VALUES(?,?,?,?,?,?,?,?)",
                (day, 96, 96, 1, 1, fully, "x", "x"))
    con.commit()
    con.close()


def test_split_source_separates_a_remote_host_from_a_local_path():
    assert retention.split_source("unity:/work/a/telemetry/") == (
        "unity", "/work/a/telemetry",
    )
    assert retention.split_source("/tmp/cluster") == (None, "/tmp/cluster")


def test_remote_prune_uses_the_pull_ssh_transport(monkeypatch, ssh_tools):
    ssh_tools.respond("ssh", {"stdout": "2026-05-01\n"})
    monkeypatch.setenv("RSYNC_RSH", "ssh -i '/tmp/key with space' -o BatchMode=yes")
    assert retention.list_source_days("unity-alias:/work/a/telemetry/") == {"2026-05-01"}
    assert retention.drop_source_days("unity-alias:/work/a/telemetry/", ["2026-05-01"])["ok"]
    calls = ssh_tools.calls()
    assert [c["argv"] for c in calls] == [
        ["ssh", "-i", "/tmp/key with space", "-o", "BatchMode=yes", "unity-alias", "bash", "-s"],
        ["ssh", "-i", "/tmp/key with space", "-o", "BatchMode=yes", "unity-alias", "bash", "-s"],
    ]
    assert [c["stdin"] for c in calls] == [
        "ls -1 /work/a/telemetry\n", "rm -rf -- /work/a/telemetry/2026-05-01\n",
    ]


def test_remote_prune_keeps_today_and_unarchived_days(tmp_data_dir):
    _seed_day("2026-05-01", 1)
    (paths.telemetry_dir() / "2026-05-01").mkdir(parents=True)
    (paths.telemetry_dir() / "2026-05-01" / "resource_state.jsonl").write_text("{}\n")
    drop, warns = retention.remote_prune_decision(
        {"2026-05-01", "2026-05-02", "2026-09-21"},
        today="2026-09-21",
    )
    assert drop == ["2026-05-01"]
    assert any("2026-05-02" in w and "not archived" in w for w in warns)
    assert any("2026-09-21" in w and "live" in w for w in warns)


def test_remote_prune_withholds_an_incomplete_day(tmp_data_dir):
    _seed_day("2026-05-01", 0)
    (paths.telemetry_dir() / "2026-05-01").mkdir(parents=True)
    (paths.telemetry_dir() / "2026-05-01" / "resource_state.jsonl").write_text("{}\n")
    drop, warns = retention.remote_prune_decision({"2026-05-01"}, today="2026-09-21")
    assert drop == []
    assert any("not fully summarised" in w for w in warns)
    drop, _ = retention.remote_prune_decision(
        {"2026-05-01"}, today="2026-09-21", force=True,
    )
    assert drop == ["2026-05-01"]


def test_drop_source_days_removes_only_the_named_local_day(tmp_path):
    src = tmp_path / "cluster"
    keep = src / "2026-07-20"
    gone = src / "2026-05-01"
    keep.mkdir(parents=True)
    gone.mkdir(parents=True)
    (keep / "keep.txt").write_text("keep")
    (gone / "old.txt").write_text("old")
    result = retention.drop_source_days(str(src), ["2026-05-01", "not-a-day"])
    assert result["ok"] is True
    assert result["dropped"] == ["2026-05-01"]
    assert not gone.exists()
    assert keep.exists()


def test_remote_prune_cli_drops_an_archived_day(tmp_data_dir, tmp_path):
    src = tmp_path / "cluster"
    (src / "2026-05-01").mkdir(parents=True)
    (src / "2026-05-01" / "resource_state.jsonl").write_text("{}\n")
    (paths.telemetry_dir() / "2026-05-01").mkdir(parents=True)
    (paths.telemetry_dir() / "2026-05-01" / "resource_state.jsonl").write_text("{}\n")
    _seed_day("2026-05-01", 1)
    cli = REPO_ROOT / "scripts" / "hpc-remote-prune"
    result = subprocess.run(
        [sys.executable, str(cli), str(src)],
        capture_output=True, text=True,
    )
    assert result.returncode == 0, result.stderr
    assert not (src / "2026-05-01").exists()
    assert (paths.telemetry_dir() / "2026-05-01").exists()


@pytest.fixture
def retention_sample(tmp_data_dir):
    """One expired day and one live day in both raw trees and the summary DB."""
    old = "2026-05-01"
    recent = "2026-09-01"
    for tree in (paths.telemetry_dir(), paths.telemetry_imported_dir()):
        for day in (old, recent):
            folder = tree / day
            folder.mkdir(parents=True)
            (folder / "resource_state.jsonl").write_text(f"{day}\n")
    con = sqlite3.connect(paths.summaries_db())
    telemetry_archive.ensure(con)
    for day in (old, recent):
        con.execute("INSERT INTO daily_resource VALUES(?,?,?,?,?,?,?,?)",
                    ("gpu_type", "a100", day, 1, 1, 0, 0, 1))
        con.execute("INSERT INTO task_run (job_id, day_utc, state) VALUES(?,?,?)",
                    (day, day, "COMPLETED"))
        con.execute("INSERT INTO day_index (day_utc, fully_summarised) VALUES(?,1)",
                    (day,))
    con.commit()
    con.close()
    return old, recent


def test_local_retention_preview_lists_only_expired_day(retention_sample):
    old, recent = retention_sample
    preview = local_retention.run(90, today=date(2026, 9, 25), dry_run=True)
    assert preview["days"] == [old]
    assert preview["archived"] is False
    assert (paths.telemetry_dir() / old).exists()
    assert (paths.telemetry_dir() / recent).exists()


def test_local_retention_raw_backups_preserve_bytes_before_removal(retention_sample):
    old, recent = retention_sample
    result = local_retention.run(90, today=date(2026, 9, 25))
    assert result["days"] == [old]
    folder = paths.archive_dir() / "telemetry-retention" / old
    for tree in ("telemetry", "telemetry-imported"):
        stem = "raw-mirror" if tree == "telemetry" else "raw-imported"
        archive = next(folder.glob(f"{stem}-*.tar.gz"))
        with tarfile.open(archive, "r:gz") as tar:
            name = f"{tree}/{old}/resource_state.jsonl"
            assert name in tar.getnames()
            assert tar.extractfile(name).read() == f"{old}\n".encode()
        assert not (paths.data_dir() / tree / old).exists()
        assert (paths.data_dir() / tree / recent).exists()


def test_local_retention_summary_backup_contains_only_expired_day(
    retention_sample, tmp_path,
):
    old, _ = retention_sample
    local_retention.run(90, today=date(2026, 9, 25))
    folder = paths.archive_dir() / "telemetry-retention" / old
    summary = next(folder.glob("summary-*.sqlite.gz"))
    saved_db = tmp_path / "saved.sqlite"
    with gzip.open(summary, "rb") as src, saved_db.open("wb") as dest:
        dest.write(src.read())
    archived = sqlite3.connect(saved_db)
    assert archived.execute("SELECT day_utc FROM task_run").fetchall() == [(old,)]
    assert archived.execute("SELECT day_utc FROM daily_resource").fetchall() == [(old,)]
    assert archived.execute("SELECT value FROM meta WHERE key='archive_day'").fetchone() == (old,)
    assert archived.execute("SELECT name FROM sqlite_master WHERE name='task_profile'").fetchone() is None
    archived.close()


def test_local_retention_keeps_recent_rows_and_second_run_is_empty(retention_sample):
    _, recent = retention_sample
    local_retention.run(90, today=date(2026, 9, 25))
    live = sqlite3.connect(paths.summaries_db())
    assert live.execute("SELECT day_utc FROM task_run").fetchall() == [(recent,)]
    assert live.execute("SELECT day_utc FROM daily_resource").fetchall() == [(recent,)]
    assert live.execute("SELECT name FROM sqlite_master WHERE name='task_profile'").fetchone() is None
    live.close()
    assert local_retention.run(90, today=date(2026, 9, 25))["days"] == []


def test_local_retention_keeps_live_data_when_a_backup_fails(
    tmp_data_dir, monkeypatch,
):
    day = "2026-05-01"
    raw = paths.telemetry_dir() / day
    raw.mkdir(parents=True)
    (raw / "resource_state.jsonl").write_text("old data\n")
    con = sqlite3.connect(paths.summaries_db())
    telemetry_archive.ensure(con)
    con.execute("INSERT INTO day_index (day_utc) VALUES(?)", (day,))
    con.commit()
    con.close()

    def fail(*_args):
        raise OSError("disk is full")

    monkeypatch.setattr(local_retention, "_backup_summary", fail)
    with pytest.raises(OSError, match="disk is full"):
        local_retention.run(90, today=date(2026, 9, 25))
    assert raw.is_dir()
    con = sqlite3.connect(paths.summaries_db())
    assert con.execute("SELECT day_utc FROM day_index").fetchone() == (day,)
    con.close()


def _accounting_backup_ids(folder, tmp_path):
    ids = set()
    for backup in folder.glob("summary-*.sqlite.gz"):
        db = tmp_path / "backup.sqlite"
        db.write_bytes(gzip.decompress(backup.read_bytes()))
        with sqlite3.connect(db) as con:
            if con.execute("SELECT name FROM sqlite_master WHERE name='task_accounting'").fetchone():
                ids.update(row[0] for row in con.execute("SELECT job_id FROM task_accounting"))
    return ids


def test_local_retention_moves_accounting_rows_with_their_day(retention_sample, tmp_path):
    old, recent = retention_sample
    with sqlite3.connect(paths.summaries_db()) as con:
        con.executemany("INSERT INTO task_accounting(job_id, details_json) VALUES (?, '{}')", [(old,), (recent,)])
    local_retention.run(90, today=date(2026, 9, 25))
    assert _accounting_backup_ids(local_retention._archive_root() / old, tmp_path) == {old}
    with sqlite3.connect(paths.summaries_db()) as con:
        assert con.execute("SELECT job_id FROM task_accounting").fetchall() == [(recent,)]


def test_local_retention_archives_orphan_accounting_under_its_backed_up_day(retention_sample, tmp_path):
    old, _ = retention_sample
    local_retention.run(90, today=date(2026, 9, 25))
    with sqlite3.connect(paths.summaries_db()) as con:
        con.executemany("INSERT INTO task_accounting(job_id, details_json) VALUES (?, '{}')", [(old,), ('no-backup-job',)])
        con.execute("INSERT INTO task_run(job_id, day_utc, state) VALUES ('2026-05-02','2026-05-02','COMPLETED')")
    local_retention.run(90, today=date(2026, 9, 25))
    folder = local_retention._archive_root() / old
    assert len(list(folder.glob('summary-*.sqlite.gz'))) == 2
    assert _accounting_backup_ids(folder, tmp_path) == {old}
    with sqlite3.connect(paths.summaries_db()) as con:
        assert con.execute("SELECT job_id FROM task_accounting").fetchall() == [('no-backup-job',)]


def test_local_retention_works_on_an_archive_without_accounting(retention_sample):
    old, recent = retention_sample
    with sqlite3.connect(paths.summaries_db()) as con:
        con.execute("DROP TABLE task_accounting")
    local_retention.run(90, today=date(2026, 9, 25))
    with sqlite3.connect(paths.summaries_db()) as con:
        assert con.execute("SELECT day_utc FROM day_index").fetchall() == [(recent,)]
    assert list((local_retention._archive_root() / old).glob("summary-*.sqlite.gz"))
