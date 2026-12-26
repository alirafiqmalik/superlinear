"""Admission and lease checks for controller-managed storage."""

import re
import shlex
import subprocess
import time
from itertools import combinations

from controller import campaign_contract as contract, clusters, storage_placement, storage_scan

SCRATCH_CAP_BYTES = 15_000_000_000_000
COMMON_KEYS = {"path", "quota_anchor", "quota_pool", "headroom_bytes", "eligible"}


def _location(raw, name):
    # Only the default cluster has a scratch lease and known mounts.
    leased = name == "scratch" and not clusters.current()
    required = COMMON_KEYS | ({"expires_at", "margin_seconds"} if leased else set())
    optional = {"buffer_percent"} if name == "home" else set()
    if not isinstance(raw, dict) or required - raw.keys() or raw.keys() - required - optional:
        raise contract.CampaignError(f"invalid managed_storage.{name} fields")
    label = f"managed_storage.{name}"
    path = storage_placement._path(raw["path"], f"{label}.path")
    anchor = storage_placement._path(raw["quota_anchor"], f"{label}.quota_anchor")
    if not path.is_relative_to(anchor) or len(anchor.parts) < 3 or ".secrets" in path.parts:
        raise contract.CampaignError(f"{label} requires an owned directory and its directory-specific quota anchor")
    contract.safe_id(raw["quota_pool"], f"{label}.quota_pool")
    contract._positive(raw["headroom_bytes"], f"{label}.headroom_bytes", 2**63 - 1, 0)
    if type(raw["eligible"]) is not bool:
        raise contract.CampaignError(f"{label}.eligible must be boolean")
    value = dict(raw)
    mount = {"scratch": r"scratch[0-9]*", "home": "home", "pi": "work"}[name]
    if not clusters.current() and not re.fullmatch(mount, anchor.parts[1]):
        raise contract.CampaignError(f"{label} has the wrong quota anchor mount")
    if name == "pi" and len(anchor.parts) < 4:
        raise contract.CampaignError(f"{label} quota anchor must be inside an owned allocation folder")
    if name == "home" and len(path.parts) < 4:
        raise contract.CampaignError(f"{label} path must be a dedicated directory under home")
    if leased:
        contract._positive(value["expires_at"], f"{label}.expires_at", 2**53 - 1)
        contract._positive(value["margin_seconds"], f"{label}.margin_seconds", 2**31 - 1, 0)
    if name == "home":
        value["buffer_percent"] = contract._positive(value.get("buffer_percent", 10), f"{label}.buffer_percent", 99, 0)
    return value


def _nested(left, right):
    left, right = (storage_placement._path(value, "path") for value in (left, right))
    return left.is_relative_to(right) or right.is_relative_to(left)


def parse(raw):
    """The managed storage of this thread's cluster. The default cluster has scratch with a lease, home, and pi, each
    with its own quota. Another cluster has scratch without a lease and pi, which can share one quota and can be the
    same directory on several clusters. Its results go to the Drive of the default cluster."""
    if raw == {}:
        return {}
    default = not clusters.current()
    roles = ("scratch", "home", "pi") if default else ("scratch", "pi")
    if not isinstance(raw, dict) or set(roles) - raw.keys() or raw.keys() - {*roles, "assets", *(["drive"] if default else [])}:
        raise contract.CampaignError("managed_storage must specify scratch, home and pi" if default else
                                     "managed_storage of this cluster takes scratch, pi, and optional assets")
    contract.reject_credentials(raw)
    value = {name: _location(raw[name], name) for name in roles}
    for left, right in combinations(value.values(), 2):
        one_quota = left["quota_pool"] == right["quota_pool"]
        if default and one_quota or not one_quota and _nested(left["quota_anchor"], right["quota_anchor"]):
            raise contract.CampaignError("managed scratch, home, and PI require independent quota pools")
        if one_quota and (_nested(left["path"], right["path"])
                          or any(left[key] != right[key] for key in ("quota_anchor", "headroom_bytes"))):
            raise contract.CampaignError("locations with one quota_pool need the same quota_anchor and headroom_bytes, and separate paths")
    from controller import result_archive
    drive = raw.get("drive", {})
    if isinstance(drive, dict) and drive.keys() <= {"retention_seconds"}:
        value["drive"] = {"retention_seconds": contract._positive(
            drive.get("retention_seconds", 604800), "retention_seconds", 2**31 - 1, 0)}
    else:
        value["drive"] = result_archive.validate_drive(drive)
    if "assets" in raw:
        from controller import managed_assets
        catalog = raw["assets"]
        if not isinstance(catalog, dict):
            raise contract.CampaignError("managed_storage.assets must contain only pinned asset records")
        for entry in catalog.values():
            if not isinstance(entry, dict):
                raise contract.CampaignError("managed_storage.assets must contain only pinned asset records")
            if entry.get("format", "squashfs") != "squashfs" or entry.get("format") and entry.get("kind") == "image":
                raise contract.CampaignError("managed asset format must be squashfs, and an image has no format")
            if entry.keys() - {"format"} == {"kind", "path", "sha256", "size_bytes"}:
                continue
            optional = {"backup", "format", "location", "published_at", "retired_at"} | (set() if default else {"cpu_type"})
            if entry.get("source") != "unity" or entry.keys() - optional != {"kind", "source", "sha256", "size_bytes"}:
                raise contract.CampaignError("managed_storage.assets must contain only pinned asset records")
            if entry.get("location", "pi") not in roles[1:]:
                raise contract.CampaignError(f"a persistent asset location must be {' or '.join(roles[1:])}")
            for key in ("published_at", "retired_at"):
                if key in entry:
                    contract._positive(entry[key], f"managed asset {key}", 2**53 - 1)
            if "backup" in entry:
                from controller.drive_transfer_remote import DRIVE_ID
                backup = entry["backup"]
                if (not value["drive"].get("rclone_remote") or not isinstance(backup, dict)
                        or backup.keys() != {"project_id", "file_id"} or not isinstance(backup["file_id"], str)
                        or not DRIVE_ID.fullmatch(backup["file_id"])):
                    raise contract.CampaignError("invalid managed asset Drive backup")
                _layout_project(backup)
        managed_assets.resolve(catalog, {"assets": list(catalog)}, config=value)
        value["assets"] = catalog
    return value


def _layout_project(spec):
    """The deterministic Drive layout names the project, so it must be a plain path component."""
    project = contract.safe_id(spec.get("project_id"), "project_id")
    if project in (".", "..") or storage_scan.denied_path(project):
        raise contract.CampaignError("project_id cannot name a credential path")
    contract.reject_credentials(project)
    return project


def destination(config, spec):
    if any("result_storage" in task for task in spec.get("tasks", [])):
        raise contract.CampaignError("set result_storage on the campaign, not a task")
    if "project_id" in spec:
        _layout_project(spec)
    choice = spec.get("result_storage", "auto")
    if choice not in ("auto", "local", "gdrive"):
        raise contract.CampaignError("result_storage must be auto, local or gdrive")
    configured = bool(config.get("drive", {}).get("folder_id"))
    if choice == "gdrive" and not configured:
        raise contract.CampaignError("Google Drive is not configured for result storage")
    if choice == "auto":
        choice = "gdrive" if configured else "local"
    if choice == "gdrive" and config["drive"].get("rclone_remote"):
        _layout_project(spec)
    return choice


def declaration(config, spec, bundle_size):
    from controller import managed_assets
    scratch_bytes = contract.validate_storage_bytes(spec)
    if scratch_bytes is None or scratch_bytes < bundle_size:
        raise contract.CampaignError(f"storage_bytes must be declared and cover the {bundle_size}-byte bundle")
    result_bytes = contract._positive(spec.get("result_bytes"), "result_bytes", 2**63 - 1)
    assets = managed_assets.resolve(config.get("assets", {}), spec, config=config)
    managed_assets.require_pins(spec, assets)
    closed = {config[role]["path"]: role for role in ("home", "pi") if role in config and not config[role]["eligible"]}
    for asset in assets:
        if asset.get("unity_root") in closed:
            raise contract.Unavailable(f"managed asset {asset['name']} is in the {closed[asset['unity_root']]} "
                                       "location, which is ineligible")
    managed_assets.require_sources(assets)
    return scratch_bytes, result_bytes, assets


def _quota(command, location, kind):
    probe = storage_placement.quota_probe(location["quota_anchor"], location["path"], kind)
    try:
        result = command(probe, timeout=storage_placement.quota_probe_seconds(kind) + 4)
    except (OSError, subprocess.SubprocessError, UnicodeError):
        return None
    value = result.stdout.strip()
    if result.returncode or not re.fullmatch(r"[0-9]{1,39}( [0-9]{1,39}){2}", value):
        return None
    total, used, available = map(int, value.split())
    if total <= 0 or used + available > total or kind == "scratch" and not clusters.current() and total > SCRATCH_CAP_BYTES:
        return None
    return total, used, available


def _fit(kind, location, budget, reserved, command, measured=None):
    """Why the location cannot take budget more bytes, or "". With a list in measured, a location that fits adds
    a check of the same reading against later reservations."""
    if not location["eligible"]:
        return f"{kind} is ineligible"
    quota = _quota(command, location, kind)
    if quota is None:
        return f"{kind} writable directory quota could not be verified"
    if clusters.current():
        from controller import storage_index
        storage_index.remember_quota(location, quota)
    failure = _room(kind, location, budget, reserved, quota)
    if measured is not None and not failure:
        measured.append(lambda now: _room(kind, location, budget, now, quota))
    return failure


def _room(kind, location, budget, reserved, quota):
    total, used, available = quota
    demand = budget + reserved.get(location["quota_pool"], 0)
    if demand + location["headroom_bytes"] > available:
        return f"{kind} has insufficient quota after headroom and reservations"
    if kind == "home" and 100 * (used + demand) >= (100 - location["buffer_percent"]) * total:
        return "home would reach or exceed its configured quota threshold"
    return ""


def select(config, scratch_bytes, result_bytes, assets, reserved, active_assets, command, *, walltime_seconds=0, measured=None):
    scratch = config["scratch"]
    _require_lease(scratch, time.time(), walltime_seconds)
    incremental = {asset["sha256"]: asset["size_bytes"] for asset in assets
                   if not asset.get("cache_hit") and asset["sha256"] not in active_assets}
    demand = scratch_bytes + sum(incremental.values())
    failure = _fit("scratch", scratch, demand, reserved, command, measured)
    if failure:
        raise contract.Unavailable(failure)
    reason = _fit("home", config["home"], result_bytes, reserved, command, measured) if "home" in config else "no home location"
    selected = "home"
    if reason:
        selected = "pi"
        shared = demand if config["pi"]["quota_pool"] == scratch["quota_pool"] else 0
        failure = _fit("pi", config["pi"], shared + result_bytes, reserved, command, measured)
        if failure:
            raise contract.Unavailable(f"no result staging pool fits ({reason}, {failure})")
    _require_lease(scratch, time.time(), walltime_seconds)
    return {"scratch": scratch, "results": config[selected], "drive": config["drive"], "reason": reason}


def verify_result_capacity(results, reserved, command):
    kind = "home" if "buffer_percent" in results else "pi"
    failure = _fit(kind, results, 0, {results["quota_pool"]: reserved}, command)
    if failure:
        raise contract.CampaignError(failure)


def reserve_asset_replacement(identity, scratch, asset, fence, command):
    """Check and reserve the space of a cached asset that disappeared, before its upload. The campaign
    lock keeps out the acceptances of this cluster. Another cluster can share the pool and reserve
    during the slow measurement, so the reservations are read again under bundle_storage.lock, which
    also covers the reservation. The upload itself needs no lock: its bytes stay reserved in the
    staging claim."""
    from controller import asset_store, bundle_storage, campaign_store as store, campaigns
    with campaigns.lock():
        increment = 0 if asset["sha256"] in store.active_assets(scratch) else asset["size_bytes"]
        measured = []
        failure = _fit("scratch", scratch, increment, asset_store.reservations(), command, measured)
        with bundle_storage.lock():
            failure = failure or "".join(check(asset_store.reservations()) for check in measured)
            if failure:
                raise contract.CampaignError(failure)
            store.reserve_replacement(identity, asset["sha256"], fence)


def _require_lease(scratch, now, walltime_seconds):
    duration = ((walltime_seconds + 59) // 60) * 60
    if not scratch["eligible"] or "expires_at" in scratch and now + duration + scratch["margin_seconds"] >= scratch["expires_at"]:
        raise contract.Unavailable("scratch lease does not cover the attempt and expiry margin")


def refresh_lease(backend, live, now, walltime_seconds):
    config = backend.get("managed_storage")
    if not config:
        return
    current = _location(live["scratch"], "scratch") if isinstance(live, dict) and "scratch" in live else {}
    frozen = config["scratch"]
    if any(current.get(key) != frozen[key] for key in ("path", "quota_anchor", "quota_pool")):
        raise contract.CampaignError("configure the same scratch workspace before starting another attempt")
    _require_lease(current, now, walltime_seconds)
    config["scratch"] = {**frozen, **{key: current[key] for key in ("expires_at", "margin_seconds") if key in current}}


def job_guard(backend, walltime_seconds):
    config = backend.get("managed_storage")
    if not config:
        return ""
    lease = config["scratch"]
    path = shlex.quote(lease["path"])
    in_time = f' && test "$(date +%s)" -lt {lease["expires_at"] - lease["margin_seconds"] - walltime_seconds}' if "expires_at" in lease else ""
    return (f'test -d {path} && ! test -L {path} && test -O {path}{in_time}'
            ' || { echo "Scratch workspace unavailable or lease cannot cover attempt" >&2; exit 1; }')
