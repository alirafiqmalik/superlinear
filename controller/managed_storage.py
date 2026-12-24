"""Admission and lease checks for controller-managed storage."""

import re
import shlex
import subprocess
import time
from itertools import combinations

from controller import campaign_contract as contract, storage_placement, storage_scan

SCRATCH_CAP_BYTES = 15_000_000_000_000
COMMON_KEYS = {"path", "quota_anchor", "quota_pool", "headroom_bytes", "eligible"}


def _location(raw, name):
    required = COMMON_KEYS | ({"expires_at", "margin_seconds"} if name == "scratch" else set())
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
    if not re.fullmatch(mount, anchor.parts[1]):
        raise contract.CampaignError(f"{label} has the wrong quota anchor mount")
    if name == "pi" and len(anchor.parts) < 4:
        raise contract.CampaignError(f"{label} quota anchor must be inside an owned allocation folder")
    if name == "home" and len(path.parts) < 4:
        raise contract.CampaignError(f"{label} path must be a dedicated directory under home")
    if name == "scratch":
        contract._positive(value["expires_at"], f"{label}.expires_at", 2**53 - 1)
        contract._positive(value["margin_seconds"], f"{label}.margin_seconds", 2**31 - 1, 0)
    if name == "home":
        value["buffer_percent"] = contract._positive(value.get("buffer_percent", 10), f"{label}.buffer_percent", 99, 0)
    return value


def parse(raw):
    if raw == {}:
        return {}
    required = {"scratch", "home", "pi"}
    if not isinstance(raw, dict) or required - raw.keys() or raw.keys() - required - {"assets", "drive"}:
        raise contract.CampaignError("managed_storage must specify scratch, home and pi")
    contract.reject_credentials(raw)
    value = {name: _location(raw[name], name) for name in ("scratch", "home", "pi")}
    for left, right in combinations(value.values(), 2):
        left_anchor = storage_placement._path(left["quota_anchor"], "quota_anchor")
        right_anchor = storage_placement._path(right["quota_anchor"], "quota_anchor")
        if (left["quota_pool"] == right["quota_pool"] or left_anchor.is_relative_to(right_anchor)
                or right_anchor.is_relative_to(left_anchor)):
            raise contract.CampaignError("managed scratch, home, and PI require independent quota pools")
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
            optional = {"backup", "format", "location", "published_at", "retired_at"}
            if entry.get("source") != "unity" or entry.keys() - optional != {"kind", "source", "sha256", "size_bytes"}:
                raise contract.CampaignError("managed_storage.assets must contain only pinned asset records")
            if entry.get("location", "pi") not in ("home", "pi"):
                raise contract.CampaignError("a persistent asset location must be home or pi")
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
        return "gdrive" if configured else "local"
    return choice


def declaration(config, spec, bundle_size):
    from controller import managed_assets
    scratch_bytes = contract.validate_storage_bytes(spec)
    if scratch_bytes is None or scratch_bytes < bundle_size:
        raise contract.CampaignError(f"storage_bytes must be declared and cover the {bundle_size}-byte bundle")
    result_bytes = contract._positive(spec.get("result_bytes"), "result_bytes", 2**63 - 1)
    if config["drive"].get("rclone_remote") and spec.get("result_storage") != "local":
        _layout_project(spec)
    assets = managed_assets.resolve(config.get("assets", {}), spec, config=config)
    managed_assets.require_pins(spec, assets)
    closed = {config[role]["path"]: role for role in ("home", "pi") if not config[role]["eligible"]}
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
    if total <= 0 or used + available > total or kind == "scratch" and total > SCRATCH_CAP_BYTES:
        return None
    return total, used, available


def _fit(kind, location, budget, reserved, command):
    if not location["eligible"]:
        return f"{kind} is ineligible"
    quota = _quota(command, location, kind)
    if quota is None:
        return f"{kind} writable directory quota could not be verified"
    total, used, available = quota
    demand = budget + reserved.get(location["quota_pool"], 0)
    if demand + location["headroom_bytes"] > available:
        return f"{kind} has insufficient quota after headroom and reservations"
    if kind == "home" and 100 * (used + demand) >= (100 - location["buffer_percent"]) * total:
        return "home would reach or exceed its configured quota threshold"
    return ""


def select(config, scratch_bytes, result_bytes, assets, reserved, active_assets, command, *, walltime_seconds=0):
    scratch = config["scratch"]
    _require_lease(scratch, time.time(), walltime_seconds)
    incremental = {asset["sha256"]: asset["size_bytes"] for asset in assets
                   if not asset.get("cache_hit") and asset["sha256"] not in active_assets}
    failure = _fit("scratch", scratch, scratch_bytes + sum(incremental.values()), reserved, command)
    if failure:
        raise contract.Unavailable(failure)
    reason = _fit("home", config["home"], result_bytes, reserved, command)
    selected = "home"
    if reason:
        selected = "pi"
        failure = _fit("pi", config["pi"], result_bytes, reserved, command)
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
    lock covers both steps, so no acceptance counts the same free space. The upload itself needs no
    lock: its bytes stay reserved in the staging claim."""
    from controller import campaign_store as store, campaigns
    with campaigns.lock():
        increment = 0 if asset["sha256"] in store.active_assets(scratch["path"]) else asset["size_bytes"]
        failure = _fit("scratch", scratch, increment, store.storage_reservations(), command)
        if failure:
            raise contract.CampaignError(failure)
        store.reserve_replacement(identity, asset["sha256"], fence)


def _require_lease(scratch, now, walltime_seconds):
    duration = ((walltime_seconds + 59) // 60) * 60
    if not scratch["eligible"] or now + duration + scratch["margin_seconds"] >= scratch["expires_at"]:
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
    config["scratch"] = {**frozen, **{key: current[key] for key in ("expires_at", "margin_seconds")}}


def job_guard(backend, walltime_seconds):
    config = backend.get("managed_storage")
    if not config:
        return ""
    lease = config["scratch"]
    path = shlex.quote(lease["path"])
    last_start = lease["expires_at"] - lease["margin_seconds"] - walltime_seconds
    return (f'test -d {path} && ! test -L {path} && test -O {path} && test "$(date +%s)" -lt {last_start}'
            ' || { echo "Scratch workspace unavailable or lease cannot cover attempt" >&2; exit 1; }')
