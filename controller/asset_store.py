"""Publish pinned assets to the operator's persistent Unity location and recover them from Drive."""

import argparse
import contextlib
import json
import os
import subprocess
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path, PurePosixPath

from controller import campaign_contract as contract, campaign_store, campaigns
from controller import drive_catalog, drive_layout, managed_assets, managed_storage, result_archive


@contextlib.contextmanager
def _exclusive(name):
    with result_archive._exclusive(name) as acquired:
        if not acquired:
            raise contract.Unavailable("another asset or Drive transfer is active")
        yield


def _drive(config):
    drive = config["drive"]
    if not drive.get("rclone_remote"):
        raise contract.CampaignError("asset backup needs the private Drive project layout")
    return drive_catalog.Catalog(drive["rclone_remote"], drive["folder_id"])


def _key(catalog, project, asset):
    return str(PurePosixPath(catalog.project_root, drive_catalog.project_name(project), "assets", asset["sha256"]))


@contextlib.contextmanager
def _stream(catalog, backup, asset):
    """Pipe a verified Drive object into the existing atomic Unity upload, without a local file."""
    folder, entry = catalog.locate(_key(catalog, backup["project_id"], asset))
    if not entry or entry["ID"] != backup["file_id"]:
        raise ValueError("Drive asset identity changed")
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


def _persistent_location(config):
    pi = config["pi"]
    if not pi["eligible"]:
        raise contract.Unavailable("PI storage is ineligible")
    return pi


def _check_capacity(pi, assets, adapter):
    hits = managed_assets.verified_cache(adapter.command, pi["path"], assets)
    missing = {a["sha256"]: a["size_bytes"] for a in assets if a["sha256"] not in hits}
    with campaigns.lock():
        reserved = campaign_store.storage_reservations()
    reason = managed_storage._fit("pi", pi, sum(missing.values()), reserved, adapter.command)
    if reason:
        raise contract.Unavailable(reason)
    return hits


def restore(names, pins):
    """Recover only requested pins. The caller retries all acceptance checks after recovery."""
    settings = campaigns.settings()
    config = managed_storage.parse(settings["managed_storage"])
    catalog = (config or {}).get("assets", {})
    if any(name not in catalog or catalog[name].get("source") != "unity" or catalog[name]["sha256"] != pins[name]
           for name in names):
        raise contract.Unavailable("managed asset settings changed during recovery")
    pi = _persistent_location(config)
    assets = managed_assets.resolve(catalog, {"assets": names}, pi=pi)
    adapter = campaigns.slurm_adapter(live=settings)

    @contextlib.contextmanager
    def download(asset):
        backup = catalog[asset["name"]].get("backup")
        if not backup:
            raise contract.Unavailable("no matching backup for missing Unity asset")
        with _exclusive("drive.lock"), _stream(_drive(config), backup, asset) as source:
            yield source

    with _exclusive("asset-import.lock"):
        recoverable = [a for a in assets if "backup" in catalog[a["name"]]]
        hits = _check_capacity(pi, recoverable, adapter) if recoverable else set()
        missing = [a for a in assets if a["sha256"] not in hits]
        managed_assets.stage(adapter, pi["path"], missing, "", restore=download)


def publish(names, *, backup=None, activate=False):
    """Copy once, then optionally switch all selected pins in one settings update."""
    settings = campaigns.settings()
    config = managed_storage.parse(settings["managed_storage"])
    if not config or not names:
        raise contract.CampaignError("select managed assets to publish")
    pi = _persistent_location(config)
    assets = managed_assets.resolve(config.get("assets", {}), {"assets": names}, pi=pi)
    adapter = campaigns.slurm_adapter(live=settings)
    replacements = {}
    with _exclusive("asset-import.lock"):
        hits = _check_capacity(pi, assets, adapter)
        # A credited file that disappears cannot be uploaded against a zero-byte budget.
        to_stage = [dict(a, unity_root=pi["path"]) if a["sha256"] in hits else a for a in assets]
        managed_assets.stage(adapter, pi["path"], to_stage, "")
        for asset in assets:
            entry = config["assets"][asset["name"]]
            replacements[asset["name"]] = {**{k: v for k, v in entry.items() if k != "path"}, "source": "unity"}
    if backup:
        with _exclusive("drive.lock"):
            drive = _drive(config)
            drive.initialize(backup)
            for a in assets:
                key = _key(drive, backup, a)
                entry = replacements[a["name"]]
                if "path" in a:
                    with result_archive.verified_stream(Path(a["path"]), a) as source:
                        identity = drive.publish(key, source, a["sha256"], a["size_bytes"])
                    entry["backup"] = {"project_id": backup, "file_id": identity}
                else:
                    folder, item = drive.locate(key)
                    if not item or entry.get("backup") != {"project_id": backup, "file_id": item["ID"]}:
                        raise contract.Unavailable("no matching Drive backup for an existing Unity pin")
                    drive_layout._check_file(drive.drive, folder, item, a["sha256"], a["size_bytes"])
    remote = managed_assets.resolve(replacements, {"assets": names}, pi=pi)
    managed_assets.require_unity(adapter.command, remote)
    if activate:
        with campaigns.lock():
            current = campaigns.settings()
            managed = current["managed_storage"]
            if (any(current[k] != settings[k] for k in ("ssh_host", "ssh_identity", "account"))
                    or any(managed.get(k) != settings["managed_storage"].get(k) for k in ("pi", "drive"))
                    or any(managed.get("assets", {}).get(k) != config["assets"][k] for k in names)):
                raise contract.Conflict("asset settings changed during publication")
            managed["assets"].update(replacements)
            campaigns._configure({"managed_storage": managed})
    return managed_assets.public(remote)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("names", nargs="+")
    parser.add_argument("--backup", metavar="PROJECT", help="also verify a private Drive backup")
    parser.add_argument("--activate", action="store_true", help="switch selected catalog entries after verification")
    args = parser.parse_args()
    try:
        verified = publish(args.names, backup=args.backup, activate=args.activate)
    except subprocess.SubprocessError:
        parser.error("asset transfer failed or timed out")
    except (OSError, RuntimeError, ValueError) as error:
        parser.error(str(error))
    print(json.dumps({"verified": verified, "activated": args.activate}, indent=2))


if __name__ == "__main__":
    main()
