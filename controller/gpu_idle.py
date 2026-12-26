"""Compute-node GPU idle guard, embedded in the Slurm script (Python 3.6+)."""

import csv
import json
import os
import signal
import subprocess
import sys
import time
from collections import deque
from pathlib import Path

DEFAULT_LIMIT_SECONDS = 1200
EXIT_STATUS = 87
REASON = "GPU idle limit reached"
TERMINATION_GRACE_SECONDS = 10


def evidence(attempt):
    return ".controller/gpu-idle-{}.json".format(attempt)


def samples(stream, gpu_ids):
    """Read new complete rows for the allocated GPU UUIDs, ignoring headers and diagnostics."""
    while True:
        offset = stream.tell()
        line = stream.readline()
        if not line.endswith(b"\n"):
            stream.seek(offset)
            return
        row = next(csv.reader([line.decode(errors="replace")], skipinitialspace=True))
        if len(row) != 6 or row[2] not in gpu_ids:
            continue
        try:
            utilization = int(row[3].rstrip(" %"))
        except ValueError:
            utilization = None
        yield {"timestamp": row[0], "index": row[1], "uuid": row[2], "utilization_gpu_pct": utilization,
               "memory_used": row[4], "power_draw": row[5]}


def terminate(process):
    """Signal the entire command group even if its leader exits first."""
    try:
        os.killpg(process.pid, signal.SIGTERM)
        deadline = time.monotonic() + TERMINATION_GRACE_SECONDS
        while time.monotonic() < deadline:
            process.poll()
            os.killpg(process.pid, 0)
            time.sleep(0.1)
        os.killpg(process.pid, signal.SIGKILL)
    except ProcessLookupError:
        pass
    # A detached descendant or a separate Slurm step is cleaned up by Slurm
    # when the batch script exits. Do not block on an uninterruptible child.


def run(limit, gpu_ids, metrics, marker, argv):
    start = last_busy = time.monotonic()
    wall_start = time.time()
    window = deque()
    with open(metrics, "rb") as stream:
        process = subprocess.Popen(["bash", "-c", '"$@"', "hpc-task", *argv], start_new_session=True)
        try:
            while process.poll() is None:
                now = time.monotonic()
                for sample in samples(stream, gpu_ids):
                    window.append((now, sample))
                    if (sample["utilization_gpu_pct"] or 0) > 0:
                        last_busy = now
                window_start = now - limit
                while window and window[0][0] < window_start:
                    window.popleft()
                if now - last_busy >= limit and process.poll() is None:
                    marker.write_text(json.dumps({
                        "reason": REASON, "limit_seconds": limit, "sample_count": len(window),
                        "window_start": wall_start + (window_start - start),
                        "window_end": wall_start + (now - start),
                        "last_samples": [sample for _, sample in list(window)[-5:]],
                    }) + "\n")
                    terminate(process)
                    return EXIT_STATUS
                time.sleep(min(1, max(0, last_busy + limit - now)))
        except BaseException:
            terminate(process)
            raise
    return process.returncode if process.returncode >= 0 else 128 - process.returncode


if __name__ == "__main__":
    limit, gpu_ids, metrics, marker = sys.argv[1:5]
    sys.exit(run(int(limit), set(gpu_ids.split(",")), metrics, Path(marker), sys.argv[5:]))
