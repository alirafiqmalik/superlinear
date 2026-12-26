"""Keep pinned assets in the operator's persistent cluster storage: home first, PI when home is full.

An asset leaves Unity only when no campaign used it for `asset_idle_seconds`, and only after a
verified copy exists in private Drive. The next campaign that needs it brings it back.
"""

import argparse
import contextlib
import json
import os
import re
import shlex
import subprocess
import tempfile
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path, PurePosixPath

from lib import paths
from controller import campaign_contract as contract, campaign_store, campaigns, catalog as cluster_catalog, cluster_access, clusters, events
from controller import bundle_storage, drive_catalog, drive_layout, managed_assets, managed_storage, result_archive

ROLES = ("home", "pi")
_LOCK = "asset-import.lock"
_ERRORS = (ValueError, OSError, RuntimeError, subprocess.SubprocessError)
# An Apptainer image names its CPU type after the 32 bytes of its launcher, the magic, and the version.
_DESCRIBE = """\
import hashlib, os, stat, sys
with os.fdopen(os.open(sys.argv[1], os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb") as stream:
    if not stat.S_ISREG(os.fstat(stream.fileno()).st_mode):
        sys.exit("not a regular file")
    header = stream.read(47)
    cpu = {b"02": "x86_64", b"04": "aarch64"}.get(header[45:47], "-") if header[32:41] == b"SIF_MAGIC" else "-"
    stream.seek(0)
    digest = hashlib.sha256()
    for block in iter(lambda: stream.read(1024 * 1024), b""):
        digest.update(block)
    print(digest.hexdigest(), stream.tell(), cpu)
"""


@contextlib.contextmanager
def _exclusive(name, wait=2):
    """The lock, or Unavailable. The wait lets a short reader of the import claim of another cluster pass."""
    deadline = time.monotonic() + wait
    while True:
        with result_archive._exclusive(name) as acquired:
            if acquired:
                yield
                return
        if time.monotonic() >= deadline:
            raise contract.Unavailable("another asset or Drive transfer is active")
        time.sleep(0.05)


def _drive(config):
    drive = config["drive"]
    if not drive.get("rclone_remote"):
        raise contract.CampaignError("asset backup needs the private Drive project layout")
    return drive_catalog.Catalog(drive["rclone_remote"], drive["folder_id"])


def _key(catalog, project, asset):
    return str(PurePosixPath(catalog.project_root, drive_catalog.project_name(project), "assets", asset["sha256"]))


def _locate_backup(catalog, backup, asset):
    folder, entry = catalog.locate(_key(catalog, backup["project_id"], asset))
    if not entry or entry["ID"] != backup["file_id"]:
        raise ValueError("Drive asset identity changed")
    return folder, entry


@contextlib.contextmanager
def _stream(catalog, backup, asset):
    """Pipe a verified Drive object into the existing atomic Unity upload, without a local file."""
    folder, entry = _locate_backup(catalog, backup, asset)
    digest, size = asset["sha256"], asset["size_bytes"]
    drive_layout._check_file(catalog.drive, folder, entry, digest, size, metadata_only=True)

    def download(output):
        with output:
            return catalog.drive.sha256(folder, entry["Name"], size, output=output)

    with ThreadPoolExecutor(max_workers=1) as pool:
        read, write = os.pipe()
        with os.fdopen(read, "rb") as source:
            result = pool.submit(download, os.fdopen(write, "wb"))
            yield source
        if result.result() != digest:
            raise ValueError("Drive asset content changed")


def _claim_path():
    return clusters.directory() / "asset-import.json"


def _imports(lanes):
    """The bytes of the asset copies that run now in these lanes. A pool name is one quota on all clusters."""
    reserved = Counter()
    for cluster in lanes:
        with clusters.lane(cluster), result_archive._exclusive(_LOCK) as idle:
            if not idle:
                with contextlib.suppress(FileNotFoundError, ValueError):
                    reserved.update(json.loads(_claim_path().read_text()))
    return reserved


def reservations(running=None):
    """Journal reservations plus the asset copies that run now on all clusters. Call under campaigns.lock.
    `running` is a campaign whose run files are already on the cluster (campaign_store.storage_reservations)."""
    reserved = Counter(campaign_store.storage_reservations(running))
    reserved.update(_imports([None, *clusters.others()]))
    return dict(reserved)


@contextlib.contextmanager
def _placed(config, asset, adapter):
    """Choose the root for one asset and reserve its bytes until the copy ends. The caller holds the
    import lock. Yields the role. A verified file in home, or in PI when home is full, needs no space."""
    reasons = []
    with campaigns.lock():
        others = [cluster for cluster in [None, *clusters.others()] if cluster != clusters.current()]
        reserved = Counter(campaign_store.storage_reservations())
        reserved.update(_imports(others))
        for role in filter(config.get, ROLES):
            location = config[role]
            if not location["eligible"]:
                reasons.append(f"{role} is ineligible")
                continue
            if managed_assets.verified_cache(adapter.command, location["path"], [asset]):
                claim = {}
                break
            measured = []
            reason = managed_storage._fit(role, location, asset["size_bytes"], reserved, adapter.command, measured)
            if not reason:
                claim = {location["quota_pool"]: asset["size_bytes"]}
                break
            reasons.append(reason)
        else:
            raise contract.Unavailable("no persistent location fits the asset: " + ", ".join(reasons))
        with bundle_storage.lock():
            # An acceptance on another cluster can reserve the same free bytes during the measurement.
            if claim:
                again = Counter(campaign_store.storage_reservations())
                again.update(_imports(others))
                failure = measured[0](again)
                if failure:
                    raise contract.Unavailable("no persistent location fits the asset: " + failure)
            paths.write_json(_claim_path(), claim)
    try:
        yield role
    finally:
        _claim_path().unlink(missing_ok=True)


def _cached(location, asset):
    return location["path"].rstrip("/") + "/asset-cache/" + asset["sha256"]


def _store(config, asset, adapter, upload, copies=()):
    """One verified persistent copy at the place the policy gives. Returns its role and how it got there."""
    with _placed(config, asset, adapter) as role:
        others = [config[name] for name in filter(config.get, (*ROLES, "scratch")) if name != role and config[name]["eligible"]]
        found = [_cached(location, asset) for location in others
                 if managed_assets.verified_cache(adapter.command, location["path"], [asset])]
        return role, managed_assets.publish(adapter, config[role]["path"], asset,
                                            copies=[*copies, *found], upload=upload)


def _entry(entry, role):
    kept = {k: v for k, v in entry.items() if k not in ("path", "retired_at")}
    return {**kept, "source": "unity", "location": role, "published_at": int(time.time())}


def _activate(settings, replacements, expected):
    """Change catalog entries in one settings update, unless the operator changed them meanwhile."""
    with campaigns.lock():
        current = campaigns.settings()
        managed = current["managed_storage"]
        before = settings["managed_storage"]
        if (any(current[k] != settings[k] for k in ("ssh_host", "ssh_identity", "account"))
                or any(managed.get(k) != before.get(k) for k in ("home", "pi", "drive"))
                or any(managed.get("assets", {}).get(k) != value for k, value in expected.items())):
            raise contract.Conflict("asset settings changed during publication")
        managed.setdefault("assets", {}).update(replacements)
        campaigns._configure({"managed_storage": managed})


def _drop_other_copies(config, asset, role, adapter):
    """After the catalog names one location, remove the same file from the other persistent root."""
    for name in filter(config.get, ROLES):
        location = config[name]
        if name == role or not location["eligible"]:
            continue
        with campaigns.lock():
            if (location["path"], asset["sha256"]) in campaign_store.active_unity_assets():
                continue
            if managed_assets.verified_cache(adapter.command, location["path"], [asset]):
                managed_assets.evict(adapter, location["path"], asset)


def restore(names, pins):
    """Recover only requested pins. The caller retries all acceptance checks after recovery."""
    settings = campaigns.settings()
    config = managed_storage.parse(settings["managed_storage"])
    catalog = (config or {}).get("assets", {})
    if any(name not in catalog or catalog[name].get("source") != "unity" or catalog[name]["sha256"] != pins[name]
           for name in names):
        raise contract.Unavailable("managed asset settings changed during recovery")
    assets = managed_assets.resolve(catalog, {"assets": names}, config=config)
    adapter = campaigns.slurm_adapter(live=settings)
    with _exclusive(_LOCK):
        for asset in assets:
            entry = catalog[asset["name"]]

            @contextlib.contextmanager
            def download():
                if "backup" not in entry:
                    raise contract.Unavailable("no matching backup for missing Unity asset")
                with _exclusive("drive.lock"), _stream(_drive(config), entry["backup"], asset) as source:
                    yield source

            recorded = config[entry.get("location", "pi")]
            if (recorded["eligible"] and "retired_at" not in entry
                    and managed_assets.present(adapter, recorded["path"], asset)):
                continue
            role, _ = _store(config, asset, adapter, download)
            _activate(settings, {asset["name"]: _entry(entry, role)}, {asset["name"]: entry})


def _back_up(config, asset, project, adapter, source=None, backup=None):
    """The identity of a verified Drive copy. Without a local source, the file comes from Unity."""
    with _exclusive("drive.lock"):
        drive = _drive(config)
        if backup:
            folder, item = _locate_backup(drive, backup, asset)
            drive_layout._check_file(drive.drive, folder, item, asset["sha256"], asset["size_bytes"])
            return backup
        drive.initialize(project)
        key = _key(drive, project, asset)
        if source:
            with managed_assets.local_source({**asset, "path": source}) as stream:
                identity = drive.publish(key, stream, asset["sha256"], asset["size_bytes"])
        else:
            folder, item = drive.locate(key, create_parent=True)
            if item:
                drive_layout._check_file(drive.drive, folder, item, asset["sha256"], asset["size_bytes"])
                identity = item["ID"]
            else:
                with tempfile.TemporaryDirectory(dir=paths.controller_dir()) as directory:
                    local = Path(directory) / asset["sha256"]
                    adapter.transfer(local, _cached({"path": asset["unity_root"]}, asset), pull=True,
                                     size_bytes=asset["size_bytes"])
                    with local.open("rb") as stream:
                        identity = drive.publish(key, stream, asset["sha256"], asset["size_bytes"])
        return {"project_id": project, "file_id": identity}


def publish(names, *, backup=None, activate=False):
    """Give each asset one persistent copy, then optionally switch the selected pins to it.
    A file that is already on Unity is copied there. Only a file that is not on Unity is uploaded."""
    settings = campaigns.settings()
    config = managed_storage.parse(settings["managed_storage"])
    if not config or not names:
        raise contract.CampaignError("select managed assets to publish")
    assets = managed_assets.resolve(config.get("assets", {}), {"assets": names}, config=config)
    adapter = campaigns.slurm_adapter(live=settings)
    replacements, roles = {}, {}
    with _exclusive(_LOCK):
        for asset in assets:
            entry = config["assets"][asset["name"]]

            @contextlib.contextmanager
            def upload():
                if "path" in asset:
                    with managed_assets.local_source(asset) as source:
                        yield source
                elif "backup" in entry:
                    with _exclusive("drive.lock"), _stream(_drive(config), entry["backup"], asset) as source:
                        yield source
                else:
                    raise contract.Unavailable("no source for a missing Unity asset")

            role, _ = _store(config, asset, adapter, upload)
            roles[asset["name"]] = role
            replacements[asset["name"]] = _entry(entry, role)
    remote = managed_assets.resolve(replacements, {"assets": names}, config=config)
    if backup:
        for asset, stored in zip(assets, remote):
            entry = replacements[asset["name"]]
            known = entry.get("backup")
            entry["backup"] = _back_up(config, stored, backup, adapter, asset.get("path"),
                                       known if known and known["project_id"] == backup else None)
    managed_assets.require_unity(adapter.command, remote)
    if activate:
        _activate(settings, replacements, {name: config["assets"][name] for name in names})
        for asset in remote:
            _drop_other_copies(config, asset, roles[asset["name"]], adapter)
    return [{**record, "location": roles[record["name"]]} for record in managed_assets.public(remote)]


def _cpu_type(name, kind, digest, image, nodes):
    """The CPU type of a program on a cluster that is not the default: what an image names, else the one of the nodes.
    The same file cannot be a program for two CPU types."""
    if not clusters.current() or kind not in ("image", "runtime"):
        return None
    if kind == "image" and image == "-":
        raise contract.CampaignError(f"managed asset {name} is no Apptainer SIF image that names its CPU type. "
                                     "Build a SIF image for the CPU type of this cluster, then register it again.")
    if kind == "runtime" and len(nodes) != 1:
        found = ", ".join(sorted(nodes)) or "no CPU type"
        raise contract.CampaignError(f"the Catalog gives {found} for the nodes of cluster {clusters.current()!r}, so runtime "
                                     f"{name} has no CPU type. Run POST /api/v1/backend/probe?cluster={clusters.current()}, "
                                     "then register it again.")
    found = image if kind == "image" else next(iter(nodes))
    for other in clusters.others():
        with clusters.lane(other):
            entries = campaigns.settings()["managed_storage"].get("assets", {}).values()
        for entry in entries:
            if entry["sha256"] == digest and entry.get("cpu_type", found) != found:
                raise contract.Conflict(f"managed asset {name} is a program for {entry['cpu_type']} CPUs on cluster {other!r}")
    return found


def register(name, kind, source, *, format=None):
    """Pin a file that is already on the cluster as a new asset. The copy stays inside the cluster."""
    settings = campaigns.settings()
    config = managed_storage.parse(settings["managed_storage"])
    if not config:
        raise contract.CampaignError("asset registration needs managed storage")
    if not re.fullmatch(r"(?:/[A-Za-z0-9_.-]+)+", source) or ".." in source.split("/"):
        raise contract.CampaignError("the Unity source must be a canonical absolute path")
    adapter = campaigns.slurm_adapter(live=settings)
    result = adapter.command(shlex.join(["python3", "-I", "-S", "-c", _DESCRIBE, source]), timeout=3600)
    match = re.fullmatch(r"([a-f0-9]{64}) ([0-9]+) (-|x86_64|aarch64)\s*", result.stdout)
    if result.returncode or not match:
        raise contract.Unavailable("the Unity source cannot be read: " + result.stderr.strip()[-180:])
    entry = {"kind": kind, "source": "unity", "sha256": match[1], "size_bytes": int(match[2]),
             **({"format": format} if format else {})}
    nodes = managed_assets.cpu_types(cluster_catalog.load(), settings)
    cpu_type = _cpu_type(name, kind, match[1], match[3], nodes)
    if cpu_type:
        entry["cpu_type"] = cpu_type
        managed_assets.require_cpu_type([{"name": name, "cpu_type": cpu_type}], nodes)
    current = config.get("assets", {}).get(name)
    if current and any(current.get(k) != entry.get(k) for k in ("kind", "sha256", "size_bytes", "format")):
        raise contract.Conflict(f"managed asset {name} already pins a different file")
    asset, = managed_assets.resolve({name: entry}, {"assets": [name]}, config=config)

    @contextlib.contextmanager
    def unavailable():
        raise contract.Unavailable("the Unity source changed during the copy")
        yield

    with _exclusive(_LOCK):
        role, _ = _store(config, asset, adapter, unavailable, copies=[source])
    _activate(settings, {name: _entry({**(current or {}), **entry}, role)}, {name: current})
    return [{**record, "location": role} for record in managed_assets.public([asset])]


def waiting(settings, digests):
    """The names of used assets that still have only a scratch copy."""
    if not settings["asset_idle_seconds"]:
        return []
    return sorted(name for name, entry in settings["managed_storage"].get("assets", {}).items()
                  if "path" in entry and entry["sha256"] in digests)


def _promote(settings, since):
    """Copy used assets from scratch to persistent storage, inside Unity. An asset that is not on
    scratch stays where it is until a campaign needs it."""
    config = managed_storage.parse(settings["managed_storage"])
    if not config["scratch"]["eligible"]:
        return
    active, last_use = campaign_store.asset_uses(since)
    names = waiting(settings, active | last_use.keys())
    assets = managed_assets.resolve(config.get("assets", {}), {"assets": names}, config=config)
    command = campaigns.slurm_adapter(live=settings).command
    on_scratch = managed_assets.verified_cache(command, config["scratch"]["path"], assets)
    for asset in assets:
        if asset["sha256"] not in on_scratch:
            continue
        name = asset["name"]
        try:
            publish([name], activate=True)
            events.record("asset-promotion", f"{name}: copied from scratch to persistent storage")
        except _ERRORS as error:
            events.record("asset-promotion", f"{name}: {error}", ok=False)


def _retire(settings, now):
    """Move assets without recent use to Drive. Each one needs a verified Drive copy first."""
    idle = settings["asset_idle_seconds"]
    config = managed_storage.parse(settings["managed_storage"])
    adapter = campaigns.slurm_adapter(live=settings)
    groups = {}
    for name, entry in config.get("assets", {}).items():
        if entry.get("source") == "unity" and "retired_at" not in entry:
            groups.setdefault((entry["sha256"], entry.get("location", "pi")), {})[name] = entry

    def unused(digest, entries):
        active, last_use = campaign_store.asset_uses(now - idle)
        last = max(last_use.get(digest, 0), *(entry.get("published_at", now) for entry in entries.values()))
        return digest not in active and last + idle <= now

    for (digest, role), entries in groups.items():
        if not unused(digest, entries):
            continue
        label = ", ".join(entries)
        asset = managed_assets.resolve(config["assets"], {"assets": [next(iter(entries))]}, config=config)[0]
        try:
            known = next((entry["backup"] for entry in entries.values() if "backup" in entry), None)
            backup = _back_up(config, asset, campaign_store.asset_project(digest) or "unity-assets", adapter, backup=known)
            saved = {name: {**entry, "backup": backup} for name, entry in entries.items()}
            _activate(settings, saved, entries)
            with _exclusive(_LOCK), campaigns.lock():
                managed = campaigns.settings()["managed_storage"]
                if any(managed["assets"].get(name) != entry for name, entry in saved.items()) or not unused(digest, entries):
                    continue
                managed_assets.evict(adapter, asset["unity_root"], asset)
                managed["assets"].update({name: {**entry, "retired_at": int(now)} for name, entry in saved.items()})
                campaigns._configure({"managed_storage": managed})
            events.record("asset-retired", f"{label}: moved to Drive after {idle // 86400} days without use")
        except _ERRORS as error:
            events.record("asset-retired", f"{label}: kept on Unity: {error}", ok=False)


def maintain(now=None):
    """One pass of the asset lifecycle. `asset_idle_seconds` 0 turns it off."""
    now = time.time() if now is None else now
    settings = campaigns.settings()
    if not settings["asset_idle_seconds"] or not settings["managed_storage"] or cluster_access.login_closed():
        return
    _promote(settings, now - settings["asset_idle_seconds"])
    _retire(campaigns.settings(), now)


def run(stop, seconds=600):
    """The asset lifecycle has its own thread: a copy or a Drive transfer delays no Worker pass."""
    while not stop.wait(seconds):
        try:
            maintain()
        except Exception as error:
            events.record("asset-lifecycle", str(error), ok=False)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("names", nargs="+")
    parser.add_argument("--backup", metavar="PROJECT", help="also verify a private Drive backup")
    parser.add_argument("--activate", action="store_true", help="switch selected catalog entries after verification")
    parser.add_argument("--cluster", metavar="NAME", help="a configured cluster, if it is not the default one")
    parser.add_argument("--from-unity", "--from-cluster", metavar="PATH", help="pin this file, already on the cluster, as a new asset")
    parser.add_argument("--kind", choices=sorted(managed_assets._KINDS), help="the kind of a new asset")
    parser.add_argument("--squashfs", action="store_true", help="the new asset is a squashfs directory image")
    args = parser.parse_args()
    if args.from_unity and (len(args.names) != 1 or not args.kind or args.backup or args.activate):
        parser.error("--from-unity takes one name and --kind, and activates it")
    try:
        with clusters.lane(clusters.find(args.cluster) if args.cluster else None):
            if args.from_unity:
                verified = register(args.names[0], args.kind, args.from_unity, format="squashfs" if args.squashfs else None)
            else:
                verified = publish(args.names, backup=args.backup, activate=args.activate)
    except subprocess.SubprocessError:
        parser.error("asset transfer failed or timed out")
    except (OSError, RuntimeError, ValueError) as error:
        parser.error(str(error))
    print(json.dumps({"verified": verified, "activated": args.activate or bool(args.from_unity)}, indent=2))


if __name__ == "__main__":
    main()
