"""Resolution of the machine-wide unity-hpc data store. Stdlib only.

Data lives in $UNITY_HPC_DATA (default $XDG_DATA_HOME/unity-hpc or
~/.local/share/unity-hpc), OUTSIDE the versioned plugin so it survives updates.
Every path is resolved at call time so tests can repoint via the environment.
"""

from __future__ import annotations

import json
import os
import uuid
from pathlib import Path


def data_dir() -> Path:
    d = os.environ.get("UNITY_HPC_DATA")
    if d:
        return Path(d).expanduser()
    xdg = os.environ.get("XDG_DATA_HOME")
    base = Path(xdg).expanduser() if xdg else Path.home() / ".local" / "share"
    return base / "unity-hpc"


def telemetry_dir() -> Path:
    return data_dir() / "telemetry"


def telemetry_imported_dir() -> Path:
    return data_dir() / "telemetry-imported"


def summaries_db() -> Path:
    return data_dir() / "summaries.db"


def locks_dir() -> Path:
    return data_dir() / "locks"


def sync_lock() -> Path:
    return locks_dir() / "sync.lock"


def archive_dir() -> Path:
    return data_dir() / "archive"


def controller_dir() -> Path:
    return data_dir() / "controller"


def events_log() -> Path:
    return controller_dir() / "events.jsonl"


def controller_runtime() -> Path:
    """PID/host/port of the running controller, if any."""
    return controller_dir() / "runtime.json"


def controller_log() -> Path:
    return controller_dir() / "controller.log"


def snapshot_csv() -> Path:
    return data_dir() / "snapshot.csv"


def session_logs_dir() -> Path:
    """Local copies of cluster-session sample logs."""
    return controller_dir() / "session-logs"


def write_json(path: Path, value) -> None:
    """Replace a private JSON file. The rename is durable, so a crash leaves the old file or the new one."""
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_name(path.name + "." + uuid.uuid4().hex + ".tmp")
    try:
        with temp.open("x") as stream:
            os.fchmod(stream.fileno(), 0o600)
            json.dump(value, stream, indent=2, sort_keys=True)
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temp, path)
    except BaseException:
        temp.unlink(missing_ok=True)
        raise
    directory = os.open(path.parent, os.O_DIRECTORY)
    try:
        os.fsync(directory)
    finally:
        os.close(directory)
