"""Read-only parallel scan of approved storage roots. Runs on the login node.

Usage: python3 -I storage_scan.py OUT.json.gz DEPTH THREADS ROOT [ROOT ...]

The controller sends this file's text to the cluster; it imports nothing from
this repository and uses only the standard library. Safety rules:

- A root must be a canonical absolute path at least three levels deep, with no
  credential folder in it, no symlink in any component, and a directory at the
  end. Any other root is rejected and named in the report; a broad home folder
  or a whole allocation never passes.
- It never follows a symlink, never crosses a filesystem boundary, and counts
  a file with several hard links once. Each folder opens with O_NOFOLLOW.
- It never enters a credential folder (`.secrets`, `.ssh`, and similar) and
  never counts or lists a credential file (`token.json`, private keys, and
  similar). The report holds only the number of excluded entries, no names.

Rows count regular files only. A row holds the bytes of the files directly in
its directory; the row of a directory DEPTH levels below a root also holds
everything under it. The output file appears atomically when the scan ends.
"""

import fnmatch
import gzip
import json
import os
import queue
import stat
import sys
import threading
import time

LARGE_FILE = 256 * 1024 * 1024
MIN_ROOT_DEPTH = 3
#: A folder with one of these names is never entered, indexed, or reclaimed.
DENIED_PARTS = frozenset({".secrets", ".ssh", ".gnupg", ".aws", ".kube", ".docker"})
#: A file matching one of these patterns is never counted or listed.
CREDENTIAL_PATTERNS = ("client_secret*.json", "token.json", "token_*.json", "token-*.json", "service-account*.json", "credentials*.json",
                       "*.pem", "*.key", "*.p12", "*.pfx", "*.kdbx", "id_rsa*", "id_dsa*", "id_ecdsa*", "id_ed25519*",
                       ".netrc", ".pgpass", ".git-credentials", ".npmrc", ".pypirc", ".env", ".env.*")


def is_credential_name(name):
    lowered = name.lower()
    return any(fnmatch.fnmatchcase(lowered, pattern) for pattern in CREDENTIAL_PATTERNS)


def denied_path(path):
    """True when a component is a credential folder or the file name is a credential file."""
    parts = [part for part in path.split("/") if part]
    return any(part in DENIED_PARTS for part in parts) or bool(parts and is_credential_name(parts[-1]))


def root_problem(root):
    """Why a root is not approvable, or None. Text checks only; `scan` also checks the filesystem."""
    if not isinstance(root, str) or not root.startswith("/") or "\0" in root:
        return "not an absolute path"
    parts = root.split("/")[1:]
    if any(part in ("", ".", "..") for part in parts):
        return "not a canonical path"
    if any(part in DENIED_PARTS for part in parts):
        return "inside a credential folder"
    if len(parts) < MIN_ROOT_DEPTH:
        return f"too broad: a root lies at least {MIN_ROOT_DEPTH} levels deep"
    return None


def _open_directory(path):
    """Resolve every queued path from scratch without following replaced ancestors."""
    fd = os.open("/", os.O_PATH | os.O_DIRECTORY)
    try:
        for part in path.split("/")[1:]:
            child = os.open(part, os.O_PATH | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=fd)
            os.close(fd)
            fd = child
        return os.open(".", os.O_RDONLY | os.O_DIRECTORY, dir_fd=fd)
    finally:
        os.close(fd)


def scan(roots, depth, threads):
    """Return (rows by path, largest files, counters). Rejected roots appear in counters["rejected"]."""
    work = queue.Queue()
    lock = threading.Lock()
    totals, largest, linked = {}, [], set()
    counters = {"errors": 0, "dirs": 0, "excluded": 0, "rejected": []}
    for root in roots:
        problem = root_problem(root)
        if not problem:
            try:
                fd = _open_directory(root)
                try:
                    device = os.fstat(fd).st_dev
                finally:
                    os.close(fd)
            except NotADirectoryError:
                problem = "has a symlink or non-directory in its path"
            except OSError as exc:
                problem = exc.strerror or "unreadable"
        if problem:
            counters["rejected"].append({"root": root if isinstance(root, str) and "\0" not in root else "?", "reason": problem})
            continue
        work.put((device, root, 0, root))

    def open_directory(path, device):
        fd = _open_directory(path)
        try:
            if os.fstat(fd).st_dev != device:
                raise OSError("filesystem boundary")
        except BaseException:
            os.close(fd)
            raise
        return fd

    def worker():
        rows, big, errors, dirs, excluded = {}, [], 0, 0, 0
        while True:
            item = work.get()
            if item is None:
                work.task_done()
                break
            device, path, level, key = item
            row = rows.setdefault(key, [0, 0, 0, 0, 0])
            dirs += 1
            row[3] += 1
            try:
                fd = open_directory(path, device)
                try:
                    with os.scandir(fd) as entries:
                        for entry in entries:
                            name = entry.name
                            try:
                                info = entry.stat(follow_symlinks=False)
                            except OSError:
                                errors += 1
                                continue
                            if stat.S_ISDIR(info.st_mode):
                                if name in DENIED_PARTS:
                                    excluded += 1
                                elif info.st_dev == device:
                                    child = level + 1
                                    full = path.rstrip("/") + "/" + name
                                    work.put((device, full, child, full if child <= depth else key))
                                continue
                            if not stat.S_ISREG(info.st_mode):
                                continue  # symlinks, sockets, and devices hold no data of their own
                            if is_credential_name(name):
                                excluded += 1
                                continue
                            if info.st_nlink > 1:
                                inode = (info.st_dev, info.st_ino)
                                with lock:
                                    seen = inode in linked
                                    linked.add(inode)
                                if seen:
                                    continue
                            allocated = info.st_blocks * 512
                            row[0] += allocated
                            row[1] += info.st_size
                            row[2] += 1
                            row[4] = max(row[4], info.st_mtime)
                            if allocated >= LARGE_FILE:
                                big.append((allocated, path.rstrip("/") + "/" + name, info.st_mtime))
                finally:
                    os.close(fd)
            except OSError:
                errors += 1
            work.task_done()
        with lock:
            counters["errors"] += errors
            counters["dirs"] += dirs
            counters["excluded"] += excluded
            for key, row in rows.items():
                total = totals.setdefault(key, [0, 0, 0, 0, 0])
                for index in range(4):
                    total[index] += row[index]
                total[4] = max(total[4], row[4])
            largest.extend(big)

    pool = [threading.Thread(target=worker, daemon=True) for _ in range(threads)]
    for thread in pool:
        thread.start()
    work.join()
    for _ in pool:
        work.put(None)
    for thread in pool:
        thread.join()
    largest.sort(reverse=True)
    return totals, largest, counters


def main():
    out, depth, threads, roots = sys.argv[1], int(sys.argv[2]), int(sys.argv[3]), sys.argv[4:]
    started = time.time()
    totals, largest, counters = scan(roots, depth, threads)
    for rejected in counters["rejected"]:
        print(f"rejected root {rejected['root']}: {rejected['reason']}", file=sys.stderr)
    if len(counters["rejected"]) == len(roots):
        sys.exit("no approved root to scan")
    rows = [{"path": path, "allocated": v[0], "apparent": v[1], "files": v[2], "dirs": v[3], "newest_mtime": int(v[4])}
            for path, v in totals.items()]
    report = {"format": 2, "roots": [r for r in roots if r not in {x["root"] for x in counters["rejected"]}],
              "rejected_roots": counters["rejected"], "depth": depth, "started": int(started),
              "seconds": round(time.time() - started, 1), "errors": counters["errors"], "dirs": counters["dirs"],
              "excluded": counters["excluded"], "rows": rows,
              "largest_files": [{"allocated": a, "path": p, "mtime": int(m)} for a, p, m in largest[:200]]}
    with gzip.open(out + ".part", "wt") as handle:
        json.dump(report, handle)
    os.replace(out + ".part", out)


if __name__ == "__main__":
    main()
