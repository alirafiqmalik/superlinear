"""Retention: the local tree is the archive; the cluster is staging.

A pull never deletes a local day. After the rollup, days that are present
locally, fully summarised, and not today may leave the cluster. summaries.db
absent withholds that remote prune. UNITY_HPC_FORCE_PRUNE=1 skips the
summarised check only. Stdlib only.
"""

from __future__ import annotations

import os
import re
import shlex
import shutil
import subprocess
from datetime import datetime, timezone
from pathlib import Path

from lib import paths, telemetry_archive

_DAY_NAME = re.compile(r"^\d{4}-\d{2}-\d{2}$")


def today_utc() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%d")


def split_source(source: str) -> tuple[str | None, str]:
    """`(host, path)` for `host:/abs/telemetry`, or `(None, path)` when local."""
    text = str(source or "").strip().rstrip("/")
    if not text:
        raise ValueError("source is empty")
    if ":" in text:
        host, _, path = text.partition(":")
        host = host.strip()
        path = path.strip()
        if host and path.startswith("/"):
            return host, path
    return None, text


def _remote_shell() -> list[str]:
    """The ssh command of the rsync pull: the controller sets RSYNC_RSH from cluster_access.rsync_rsh."""
    return shlex.split(os.environ.get("RSYNC_RSH") or "ssh")


def local_day_present(day: str) -> bool:
    """True when the local archive holds at least one file for `day`."""
    if not _DAY_NAME.fullmatch(day):
        return False
    folder = paths.telemetry_dir() / day
    if not folder.is_dir():
        return False
    try:
        return any(folder.iterdir())
    except OSError:
        return False


def remote_prune_decision(
    remote_days: set[str],
    *,
    today: str | None = None,
    force: bool = False,
) -> tuple[list[str], list[str]]:
    """Days that may leave the cluster staging tree.

    Today's live day never goes. A day that is not on this machine never goes.
    `force` skips only the summarised check.
    """
    live = today or today_utc()
    warnings: list[str] = []
    drop: list[str] = []
    if not paths.summaries_db().exists() and not force:
        return [], ["retention inactive: summaries.db absent — withholding "
                    "remote prune until a rollup has run (set UNITY_HPC_FORCE_PRUNE=1 "
                    "to override)"]
    for day in sorted(remote_days):
        if not _DAY_NAME.fullmatch(day):
            continue
        if day == live:
            warnings.append(f"keeping live day {day} on the cluster")
            continue
        if not local_day_present(day):
            warnings.append(f"withholding {day}: not archived locally")
            continue
        if not force and not telemetry_archive.is_fully_summarised(day):
            warnings.append(f"withholding {day}: not fully summarised")
            continue
        drop.append(day)
    return drop, warnings


def list_source_days(source: str) -> set[str]:
    """YYYY-MM-DD directories on the telemetry source."""
    host, path = split_source(source)
    if host is None:
        root = Path(path)
        if not root.is_dir():
            return set()
        try:
            return {p.name for p in root.iterdir()
                    if p.is_dir() and _DAY_NAME.fullmatch(p.name)}
        except OSError:
            return set()
    script = f"ls -1 {shlex.quote(path)}\n"
    try:
        proc = subprocess.run([*_remote_shell(), host, "bash", "-s"], input=script, capture_output=True, text=True)
    except OSError:
        return set()
    if getattr(proc, "returncode", 1) != 0:
        return set()
    days: set[str] = set()
    for line in (getattr(proc, "stdout", "") or "").splitlines():
        name = line.strip().rstrip("/")
        if _DAY_NAME.fullmatch(name):
            days.add(name)
    return days


def drop_source_days(source: str, days: list[str]) -> dict:
    """Remove validated day directories from the source. Never touches local."""
    safe = [d for d in days if _DAY_NAME.fullmatch(d)]
    if not safe:
        return {"ok": True, "dropped": []}
    host, path = split_source(source)
    if host is None:
        root = Path(path)
        dropped: list[str] = []
        for day in safe:
            target = root / day
            if target.is_dir():
                shutil.rmtree(target)
                dropped.append(day)
        return {"ok": True, "dropped": dropped}
    targets = " ".join(shlex.quote(f"{path}/{day}") for day in safe)
    script = f"rm -rf -- {targets}\n"
    try:
        proc = subprocess.run([*_remote_shell(), host, "bash", "-s"], input=script, capture_output=True, text=True)
    except OSError as exc:
        return {"ok": False, "dropped": [], "error": str(exc)}
    if getattr(proc, "returncode", 1) != 0:
        err = ((getattr(proc, "stderr", "") or "")
               + (getattr(proc, "stdout", "") or "")).strip()
        return {"ok": False, "dropped": [], "error": err[-500:]}
    return {"ok": True, "dropped": safe}


def prune_source(source: str, *, today: str | None = None,
                 force: bool = False) -> dict:
    """Drop archived days from the cluster staging tree."""
    remote_days = list_source_days(source)
    drop, warnings = remote_prune_decision(
        remote_days, today=today, force=force,
    )
    result = drop_source_days(source, drop)
    result["warnings"] = warnings
    return result
