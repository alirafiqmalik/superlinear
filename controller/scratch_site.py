"""Run on the login node via the controller transport. No recursive removal."""

import calendar
import hashlib
import json
import os
import pwd
import re
import stat
import subprocess
import sys
import time
from pathlib import Path


def require(condition, reason):
    if not condition:
        raise ValueError(reason)


def site(*args):
    return subprocess.run(args, capture_output=True, text=True, timeout=20, check=True).stdout


def lookup(name):
    listing = site("ws_list", "-F", "workspace", name)
    if not listing.strip():
        return None
    fields = {}
    for line in listing.splitlines():
        key, sep, value = line.partition(":")
        require(sep and key.strip() not in fields, "ambiguous workspace listing")
        fields[key.strip()] = value.strip()
    require(fields["id"] == name and fields["filesystem name"] == "workspace", "workspace mismatch")
    expiry = calendar.timegm(time.strptime(fields["expiration date"], "%a %b %d %H:%M:%S %Y"))
    return fields["workspace directory"], expiry


def owned(path, directory=True):
    info = path.lstat()
    kind = stat.S_ISDIR if directory else stat.S_ISREG
    require(kind(info.st_mode) and info.st_uid == os.getuid(), "unowned or unsafe entry")
    return info


def check_outputs(folder, outputs):
    for task in folder.iterdir():
        owned(task)
        require(task.name in outputs, "unknown task")
        files = outputs[task.name]
        pending = [task]
        while pending:
            for path in pending.pop().iterdir():
                if stat.S_ISDIR(path.lstat().st_mode):
                    owned(path)
                    pending.append(path)
                    continue
                info = owned(path, False)
                name = str(path.relative_to(task))
                require(name in files and info.st_nlink == 1, "undeclared output")
                if files[name]:
                    with path.open("rb") as handle:
                        digest = hashlib.file_digest(handle, "sha256").hexdigest()
                    require(digest == files[name], "output changed since archival")


def missing(path):
    """Only ENOENT proves absence. A stale mount or a refused lookup raises."""
    try:
        path.lstat()
    except FileNotFoundError:
        return True
    return False


def check_contents(root, inventory):
    allowed = {"campaigns", "source-cache", "asset-cache"}
    grace = inventory["grace"]
    hold = None
    for folder in root.iterdir():
        owned(folder)
        require(folder.name in allowed, "unknown scratch directory")
        if folder.name == "campaigns":
            for child in folder.iterdir():
                owned(child)
                require(child.name in inventory["campaigns"], "unknown campaign")
                for entry in child.iterdir():
                    if entry.name == "source":
                        require(entry.is_symlink() and os.readlink(entry) ==
                                str(root / "source-cache" / inventory["campaigns"][child.name] / "source"),
                                "unknown source link")
                    else:
                        require(entry.name in ("jobs", "logs", "receipts", "outputs", "runtime", "pool"),
                                "unknown campaign data")
                        owned(entry)
                        if entry.name == "outputs":
                            check_outputs(entry, inventory["outputs"][child.name])
                        elif entry.name == "runtime":
                            for task in entry.iterdir():
                                owned(task)
                                maximum = inventory["attempts"][child.name].get(task.name)
                                require(maximum, "unknown runtime")
                                for attempt in task.iterdir():
                                    owned(attempt)
                                    require(attempt.name.isdecimal() and 0 < int(attempt.name) <= maximum,
                                            "unknown runtime attempt")
                                    for part in attempt.iterdir():
                                        owned(part)
                                        require(part.name in ("cache", "home", "tmp", "config", "data", "state",
                                                              "xdg-runtime"), "unknown runtime data")
                        elif entry.name != "pool":
                            suffixes = {"jobs": [".sh", ".sh.tmp"], "logs": [".out", ".err"], "receipts": ["", ".lock", ".tmp"]}
                            allowed_files = {job + suffix for job in inventory["jobs"][child.name]
                                             for suffix in suffixes[entry.name]}
                            markers = {job + ".start" for job in inventory["jobs"][child.name]} if entry.name == "receipts" else ()
                            for path in entry.iterdir():
                                if path.name in markers and path.is_symlink():
                                    require(os.readlink(path) in ("started", "withdrawn"), "unknown start marker")
                                    continue
                                owned(path, False)
                                require(path.name in allowed_files, "unknown campaign file")
            continue
        source = folder.name == "source-cache"
        known = inventory["sources" if source else "assets"]
        for entry in folder.iterdir():
            if entry.name == "locks":
                owned(entry)
                for lock in entry.iterdir():
                    owned(lock, False)
                    require(lock.name.endswith(".lock") and lock.name[:-5] in known, "unknown lock")
            elif source:
                info = owned(entry)
                require(entry.name in known, "unknown source")
                if grace and time.time() - info.st_mtime < grace:
                    hold = "source cache grace"
                require({p.name for p in entry.iterdir()} == {"source", ".controller-source-manifest-sha256",
                                                               ".bundle-sha256"}, "unknown cache data")
                owned(entry / "source")
                marker = entry / ".controller-source-manifest-sha256"
                owned(marker, False)
                require(marker.read_text().strip() == entry.name, "source marker mismatch")
            else:
                owned(entry, False)
                require(entry.name.removesuffix(".verified") in known, "unknown asset")
    return hold


def run(action, request):
    if action == "absent":
        anchor = Path(request["anchor"])
        prefix = pwd.getpwuid(os.getuid()).pw_name + "-"
        require(anchor.name.startswith(prefix), "manual workspace owner mismatch")
        name = anchor.name[len(prefix):]
        require(re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_-]*", name), "invalid manual name")
        require(anchor.parent.is_dir(), "scratch filesystem unavailable")
        return {"absent": not lookup(name) and missing(anchor)}
    name = request["name"]
    require(re.fullmatch(r"unityctl-[a-z0-9-]+", name), "invalid workspace name")
    user = pwd.getpwuid(os.getuid()).pw_name
    parent = Path(request["parent"])
    require(re.fullmatch(r"/scratch[0-9]*/workspace", str(parent)), "unexpected scratch mount")
    anchor = parent / (user + "-" + name)
    root = anchor / "controller"
    marker = anchor / ".controller-lease"
    found = lookup(name)
    created = False
    if not found:
        require(parent.is_dir() and missing(anchor), "unlisted workspace")
        if action == "release":
            return {"released": True}
        require(action == "allocate", "workspace missing")
        site("ws_allocate", "-F", "workspace", name, "30")
        found = lookup(name)
        created = True
    require(found and found[0] == str(anchor) and anchor.resolve() == anchor, "unexpected allocation path")
    info = owned(anchor)
    require(not info.st_mode & 0o077, "workspace is not private")
    if created:
        require(not any(anchor.iterdir()), "allocation is not empty")
        root.mkdir(mode=0o700)
        with marker.open("x") as handle:
            handle.write(request["token"])
            handle.flush()
            os.fsync(handle.fileno())
    if action == "allocate" and not created:
        require(os.path.lexists(marker), "allocation missing proof, inspect the named workspace before manual recovery")
    owned(root)
    proof = {"owner": user, "anchor": str(anchor), "inode": info.st_ino}
    require(request.get("proof", proof) == proof, "workspace identity changed")
    expected = {root}
    if request.get("approved_expiry"):
        require(request.get("proof") == proof and found[1] == request["approved_expiry"],
                "approved manual identity or expiry changed")
    else:
        owned(marker, False)
        require(marker.read_text() == request["token"], "lease proof mismatch")
        expected.add(marker)
    if action in ("release", "check"):
        require(request.get("proof") and set(anchor.iterdir()) == expected, "unknown workspace data")
        hold = check_contents(root, request["inventory"])
        if hold:
            if action == "check":
                return {"hold": hold}
            raise ValueError(hold)
        if action == "check":
            return {"ready": True}
        site("ws_release", "-F", "workspace", name)
        require(not lookup(name) and missing(anchor), "release unconfirmed")
        return {"released": True}
    return {"proof": proof, "expires_at": found[1]}


if __name__ == "__main__":
    os.umask(0o077)
    try:
        print(json.dumps(run(sys.argv[1], json.load(sys.stdin))))
    except ValueError as exc:
        sys.exit(str(exc))
