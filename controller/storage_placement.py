"""Ordered campaign storage placement using filesystem free space at configured anchors."""

import re
import shlex
import subprocess
from dataclasses import dataclass
from pathlib import PurePosixPath

from controller import clusters
from controller.campaign_contract import CampaignError, Unavailable, safe_id


@dataclass(frozen=True)
class StorageLocation:
    path: str
    quota_anchor: str
    quota_pool: str
    headroom_bytes: int
    job_io: bool


def _path(value, label):
    if not isinstance(value, str) or not re.fullmatch(r"(?:/[A-Za-z0-9_.-]+)+", value):
        raise CampaignError(f"{label} must be a canonical absolute POSIX path")
    if any(part in (".", "..", ".secrets") for part in value.split("/")):
        raise CampaignError(f"{label} must be a canonical absolute POSIX path")
    return PurePosixPath(value)


def parse_locations(raw):
    if not isinstance(raw, list):
        raise CampaignError("storage_locations must be an ordered list")
    locations, paths, anchor_pools, headrooms = [], set(), {}, {}
    for index, entry in enumerate(raw):
        label = f"storage_locations[{index}]"
        if not isinstance(entry, dict) or entry.keys() != StorageLocation.__annotations__.keys():
            raise CampaignError(f"{label} must specify path, quota_anchor, quota_pool, headroom_bytes, and job_io")
        path = _path(entry["path"], f"{label}.path")
        anchor = _path(entry["quota_anchor"], f"{label}.quota_anchor")
        if not path.is_relative_to(anchor):
            raise CampaignError(f"{label}.path must be at or below quota_anchor")
        pool = safe_id(entry["quota_pool"], f"{label}.quota_pool")
        headroom = entry["headroom_bytes"]
        if type(headroom) is not int or headroom < 0:
            raise CampaignError(f"{label}.headroom_bytes must be a nonnegative integer")
        if type(entry["job_io"]) is not bool:
            raise CampaignError(f"{label}.job_io must be a boolean")
        if path in paths:
            raise CampaignError(f"duplicate storage_locations path: {path}")
        if anchor_pools.setdefault(anchor, pool) != pool:
            raise CampaignError(f"storage_locations using quota_anchor {anchor} must share one quota_pool")
        if headrooms.setdefault(pool, headroom) != headroom:
            raise CampaignError(f"storage_locations for quota_pool {pool} must use the same headroom_bytes")
        paths.add(path)
        locations.append(StorageLocation(**entry))
    return locations


_SCRATCH_QUOTA = r"""
import re
import subprocess
from decimal import Decimal

def scratch_quota(mount, output, free):
    # squota rounds values for display. Allow one displayed unit of error
    # and bound both decimal and binary interpretations conservatively.
    def bound(word, upper):
        match = re.fullmatch(r"([0-9]+(?:\.[0-9]+)?)([KMGT]?)B", word)
        if not match:
            raise ValueError("unknown scratch quota unit")
        amount, unit = match.groups()
        value = Decimal(amount)
        if not unit:
            return int(value)
        step = Decimal(1).scaleb(value.as_tuple().exponent)
        return int((value + step if upper else value - step)
                   * (1024 if upper else 1000) ** " KMGT".index(unit))

    rows = [line.split() for line in output.splitlines() if line.split()[:1] == [mount]]
    if len(rows) != 1 or len(rows[0]) != 5:
        raise ValueError("missing or ambiguous scratch quota")
    _, used, soft, hard, _ = rows[0]
    used, total = bound(used, True), bound(hard, False)
    if soft != "0B":
        total = min(total, bound(soft, False))
    if not 0 <= used < total <= 15_000_000_000_000:
        raise ValueError("no verified scratch capacity")
    return total, used, min(free, total - used)
"""

_LUSTRE_QUOTA = r"""
import stat

def lustre_quota(path, fd):
    # Lustre can limit a user, a group, or a project, each also for one pool of disks.
    # The file system query shows only the project limit for all pools. Return each (limit, used) for path.
    info = os.fstat(fd)
    device = "%d:%d" % (os.major(info.st_dev), os.minor(info.st_dev))
    with open("/proc/self/mountinfo") as mounts:
        kinds = {line.split(" - ", 1)[1].split()[0] for line in mounts if line.split()[2] == device}
    if "lustre" not in kinds:
        return []

    def lfs(*args):
        return subprocess.check_output(("lfs",) + args, stdin=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
                                       universal_newlines=True, timeout=5).split()

    owners = [("-u", os.getuid()), ("-g", info.st_gid if info.st_mode & stat.S_ISGID else os.getegid())]
    project = lfs("project", "-d", path)
    if len(project) != 3:
        raise ValueError("unknown Lustre project")
    if project[1] == "P" and project[0] != "0":
        owners.append(("-p", int(project[0])))
    pools = lfs("getstripe", "-d", "--pool", path)
    limits = []
    for flag, owner in owners:
        for pool in [None] + pools:
            words = lfs("quota", "-q", flag, str(owner), *(["--pool", pool] if pool else []), path)
            used, soft, hard = (int(word.rstrip("*")) * 1024 for word in words[1:4])
            if soft or hard:
                limits.append((soft or hard, used))
    return limits
"""

SQUOTA_SECONDS = 20
SQUOTA_TIMEOUT = f"personal scratch quota timed out after {SQUOTA_SECONDS} seconds"


def quota_probe_seconds(kind):
    return SQUOTA_SECONDS + 2 if kind == "scratch" else 8


_PROBE = _SCRATCH_QUOTA + _LUSTRE_QUOTA + f"""\
from contextlib import ExitStack
import os
import sys

anchor, path, *managed = sys.argv[1:]
site = managed[:1] == ["site"]  # The default cluster has a quota command for its scratch.
managed = managed[1:] if site else managed
flags = os.O_PATH | os.O_DIRECTORY | os.O_NOFOLLOW
with ExitStack() as stack:
    def open_dir(name, parent=None):
        fd = os.open(name, flags, dir_fd=parent)
        stack.callback(os.close, fd)
        return fd

    try:
        root = open_dir("/")
        for part in anchor[1:].split("/"):
            root = open_dir(part, root)
        directory = root
        root_stat = os.fstat(root)
        if managed and root_stat.st_uid != os.getuid():
            sys.exit("quota anchor is not owned by the operator")
        device = root_stat.st_dev
        relative = path[len(anchor) + 1:]
        existing = anchor
        for part in relative.split("/") if relative else ():
            try:
                directory = open_dir(part, directory)
            except FileNotFoundError:
                if managed == ["scratch"]:
                    sys.exit("scratch workspace does not exist")
                break
            existing += "/" + part
            if os.fstat(directory).st_dev != device:
                sys.exit("campaign base crosses a filesystem boundary")
        if not os.access(".", os.W_OK | os.X_OK, dir_fd=directory):
            sys.exit("campaign base or nearest existing parent is not writable and searchable")
        quota = os.fstatvfs(root)
    except OSError as exc:
        sys.exit(exc.strerror)
    if quota.f_flag & os.ST_RDONLY or not (0 <= quota.f_bavail <= quota.f_blocks and quota.f_blocks > 0 and quota.f_frsize > 0):
        sys.exit("anchor has no writable filesystem with known capacity")
    total = quota.f_blocks * quota.f_frsize
    used = (quota.f_blocks - quota.f_bfree) * quota.f_frsize
    free = quota.f_bavail * quota.f_frsize
    try:
        limits = lustre_quota(existing, directory)
    except (OSError, ValueError, subprocess.SubprocessError):
        sys.exit("the Lustre quota of the directory could not be read")
    for limit, spent in limits:
        if limit - spent < free:
            total, used, free = limit, min(spent, limit), max(0, limit - spent)
    if managed:
        if managed == ["scratch"] and os.fstat(directory).st_uid != os.getuid():
            sys.exit("scratch workspace is not owned by the operator")
        if site and total > 15_000_000_000_000:
            try:
                output = subprocess.check_output(["/modules/user-resources/bin/squota"],
                                                 stdin=subprocess.DEVNULL, universal_newlines=True, timeout={SQUOTA_SECONDS})
            except subprocess.TimeoutExpired:
                sys.exit({SQUOTA_TIMEOUT!r})
            print(*scratch_quota(anchor.split("/")[1], output, free))
        else:
            print(total, used, free)
    else:
        print(free)
"""


def quota_probe(anchor, path, kind=None):
    site = ["site"] if kind == "scratch" and not clusters.current() else []
    return shlex.join(["timeout", "--kill-after=1s", f"{quota_probe_seconds(kind)}s", "python3", "-I", "-B", "-S", "-c", _PROBE,
                       anchor, path, *site, *([kind] if kind else [])])


def _free_bytes(command, location):
    try:
        result = command(quota_probe(location.quota_anchor, location.path), timeout=12)
    except (OSError, subprocess.SubprocessError, UnicodeError):
        return None
    value = result.stdout.strip()
    if result.returncode or not re.fullmatch(r"[0-9]{1,39}", value):
        return None
    return int(value)


def select(locations, budget, reserved, command, measured=None):
    reasons = []
    for location in locations:
        if not location.job_io:
            continue
        free = _free_bytes(command, location)
        if free is None:
            reasons.append(f"{location.path}: could not verify writable path or quota")
            continue
        available = max(0, free - location.headroom_bytes - reserved.get(location.quota_pool, 0))
        if available >= budget:
            if measured is not None:
                measured.append(lambda now, free=free, location=location: "" if free - location.headroom_bytes - now.get(
                    location.quota_pool, 0) >= budget else f"{location.path}: another campaign reserved the free space")
            return location
        reasons.append(f"{location.path}: {available} bytes available after headroom and reservations")
    detail = "; ".join(reasons) or "no location has job_io enabled"
    raise Unavailable(f"no storage location can accept storage_bytes={budget}: {detail}. "
                      "Check the configured paths and quota, free space, or wait for active campaigns to finish.")
