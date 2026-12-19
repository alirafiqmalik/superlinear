"""Read-only parallel scan of owned storage roots. Runs on the login node.

Usage: python3 -I storage_scan.py OUT.json.gz DEPTH THREADS ROOT [ROOT ...]

The controller sends this file's text to the cluster; it imports nothing from
this repository and uses only the standard library. It never follows a
symlink, never crosses a filesystem boundary, and counts a file with several
hard links once. Rows count regular files only. A row holds the bytes of the files directly in its
directory; the row of a directory DEPTH levels below a root also holds
everything under it. The output file appears atomically when the scan ends.
"""

import gzip
import json
import os
import queue
import stat
import sys
import threading
import time

LARGE_FILE = 256 * 1024 * 1024


def scan(roots, depth, threads):
    """Return (rows by path, largest files, counters)."""
    work = queue.Queue()
    lock = threading.Lock()
    totals, largest, linked = {}, [], set()
    counters = {"errors": 0, "dirs": 0}
    for root in roots:
        work.put((os.lstat(root).st_dev, root, 0, root))

    def worker():
        rows, big, errors, dirs = {}, [], 0, 0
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
                with os.scandir(path) as entries:
                    for entry in entries:
                        try:
                            info = entry.stat(follow_symlinks=False)
                        except OSError:
                            errors += 1
                            continue
                        if stat.S_ISDIR(info.st_mode):
                            if info.st_dev == device:
                                child = level + 1
                                work.put((device, entry.path, child, entry.path if child <= depth else key))
                            continue
                        if not stat.S_ISREG(info.st_mode):
                            continue  # symlinks, sockets, and devices hold no data of their own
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
                            big.append((allocated, entry.path, info.st_mtime))
            except OSError:
                errors += 1
            work.task_done()
        with lock:
            counters["errors"] += errors
            counters["dirs"] += dirs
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
    rows = [{"path": path, "allocated": v[0], "apparent": v[1], "files": v[2], "dirs": v[3], "newest_mtime": int(v[4])}
            for path, v in totals.items()]
    report = {"format": 1, "roots": roots, "depth": depth, "started": int(started), "seconds": round(time.time() - started, 1),
              "errors": counters["errors"], "dirs": counters["dirs"], "rows": rows,
              "largest_files": [{"allocated": a, "path": p, "mtime": int(m)} for a, p, m in largest[:200]]}
    with gzip.open(out + ".part", "wt") as handle:
        json.dump(report, handle)
    os.replace(out + ".part", out)


if __name__ == "__main__":
    main()
