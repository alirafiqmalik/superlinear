"""Inspect, import, and retire local campaign source archives."""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import sqlite3
import stat
import sys
import tarfile
from pathlib import Path

from controller import bundle_storage, campaign_contract as contract, campaign_lifecycle as lifecycle
from controller import campaign_store as store, campaigns
from lib import paths


def legacy_paths(identity):
    directory = store.root(identity)
    if directory.is_symlink() or directory.parent.is_symlink():
        raise contract.Conflict("legacy campaign directories must be real directories")
    return directory / "bundle.tar.gz", directory / "declaration.json"


def _receipt(path):
    try:
        info = path.lstat()
    except FileNotFoundError:
        return None
    if not stat.S_ISREG(info.st_mode):
        raise contract.Conflict(f"expected a regular file at {path.name}")
    return info


def _identity(campaign):
    specification = campaign["spec"]
    manifest = specification["bundle_manifest"]
    declared = {key: value for key, value in specification.items() if key not in ("backend", "bundle_manifest")}
    request_hash = contract.digest({"spec": declared, "source_sha256": manifest["sha256"]})
    if request_hash != campaign["request_hash"]:
        raise contract.Conflict("accepted campaign request hash does not match its declaration")
    return specification, request_hash


def import_campaign(identity, reserve_bytes):
    with campaigns.lock():
        if store.bundle_reference(identity) is not None:
            return {"outcome": "already_registered"}
        campaign = store.read(identity, include_files=True)
        specification, request_hash = _identity(campaign)
        manifest = specification["bundle_manifest"]
        bundle_storage.verified_files(manifest)
        if shutil.disk_usage(paths.controller_dir()).free < reserve_bytes + manifest["size_bytes"]:
            raise contract.Conflict("insufficient free space for this bundle and the disk reserve")
        archive, _ = legacy_paths(identity)
        legacy_sha = bundle_storage.import_archive(archive, manifest)
        store.import_bundle(identity, specification, request_hash, legacy_sha)
        return {"outcome": "registered", "bundle_sha256": manifest["sha256"]}


def retire_campaign(identity):
    with campaigns.lock():
        archive, declaration = legacy_paths(identity)
        files = [(path, _receipt(path)) for path in (archive, declaration)]
        pending = [(path, info) for path, info in files if info is not None]
        if not pending:
            return {"outcome": "already_absent", "bytes": 0}
        campaign = store.read(identity, include_files=True)
        reference = store.bundle_reference(identity)
        if identity in store.staging_claims():  # the upload may still read the legacy archive
            raise contract.Conflict("legacy files are in use by an upload in progress")
        if campaign["state"] not in lifecycle.CAMPAIGN_TERMINAL or not reference or not reference["legacy_archive_sha"]:
            raise contract.Conflict("legacy files require a terminal campaign and a verified import")
        specification, _ = _identity(campaign)
        manifest = specification["bundle_manifest"]
        if reference["digest"] != manifest["sha256"]:
            raise contract.Conflict("legacy campaign has a different bundle reference")
        bundle_storage.verify_objects(bundle_storage.verified_files(manifest))
        if files[0][1]:
            with bundle_storage.regular_file(archive) as stream:
                if hashlib.file_digest(stream, "sha256").hexdigest() != reference["legacy_archive_sha"]:
                    raise contract.Conflict("legacy archive changed after import")
        if files[1][1]:
            with bundle_storage.regular_file(declaration) as stream:
                if json.load(stream) != specification:
                    raise contract.Conflict("legacy declaration differs from the accepted declaration")
        for path, _ in pending:
            path.unlink()
            bundle_storage.sync_directory(path.parent)
        return {"outcome": "retired", "bytes": sum(info.st_size for _, info in pending)}


def retire_preview(identity):
    # A preview never opens a writable connection. The apply path rechecks all evidence.
    rows = store.storage_page(1, identity=identity)
    if not rows:
        raise FileNotFoundError(f"unknown campaign: {identity}")
    row = rows[0]
    files = [(info, path.name) for path in legacy_paths(identity) if (info := _receipt(path)) is not None]
    if not files:
        return {"outcome": "already_absent", "bytes": 0, "files": []}
    candidate = row["state"] in lifecycle.CAMPAIGN_TERMINAL and row["legacy_archive_sha"] is not None
    return {"outcome": "candidate" if candidate else "held", "bytes": sum(info.st_size for info, _ in files),
            "files": [name for _, name in files]}


def sweep_orphans(limit, *, apply=False):
    with campaigns.lock():
        referenced = store.referenced_objects()
        objects = bundle_storage.object_dir()
        if objects.is_symlink():
            raise contract.Conflict("bundle object directory must be real")
        found, released = [], 0
        for folder in sorted(objects.glob("[a-f0-9][a-f0-9]")):
            if folder.is_symlink() or not folder.is_dir():
                continue
            for path in sorted(folder.iterdir()):
                if len(found) >= limit:
                    return {"objects": found, "bytes": released}
                if path.name in referenced or not (
                        path.name.startswith(".partial-") or
                        bundle_storage.SHA256.fullmatch(path.name) and path.name.startswith(folder.name)
                ):
                    continue
                info = path.lstat()
                if not stat.S_ISREG(info.st_mode):
                    continue
                if apply:
                    path.unlink()
                    bundle_storage.sync_directory(folder)
                released += info.st_size
                found.append(path.name)
        return {"objects": found, "bytes": released}


def _plan(limit, after):
    rows = store.storage_page(limit + 1, after)
    page = []
    for row in rows[:limit]:
        try:
            files = [_receipt(path) for path in legacy_paths(row["id"])]
            page.append({**row, "has_archive": files[0] is not None,
                         "legacy_bytes": sum(info.st_size for info in files if info is not None)})
        except (OSError, ValueError) as exc:
            page.append({**row, "outcome": "held", "error": str(exc)})
    known = store.known_campaigns()
    directory = paths.controller_dir() / "campaigns"
    untracked = []
    if directory.is_dir() and not directory.is_symlink():
        untracked = sorted(folder.name for folder in directory.iterdir()
                           if folder.name not in known and folder.is_dir() and not folder.is_symlink())
    return {"campaigns": page, "next_cursor": page[-1]["id"] if len(rows) > limit else None,
            "untracked_directories": untracked[:limit], "untracked_count": len(untracked),
            "free_bytes": shutil.disk_usage(paths.controller_dir()).free}


def main(argv=None):
    parser = argparse.ArgumentParser(prog="hpc-campaign-storage")
    parser.add_argument("--data-dir", type=Path, required=True)
    commands = parser.add_subparsers(dest="command", required=True)
    plan = commands.add_parser("plan", help="inspect the local journal and remaining legacy files")
    plan.add_argument("--limit", type=int, default=50)
    plan.add_argument("--after")
    importer = commands.add_parser("import", help="verify and register one or more legacy archives")
    importer.add_argument("campaign_ids", nargs="+")
    importer.add_argument("--reserve-mib", type=int, default=1024)
    retire = commands.add_parser("retire", help="preview retirement of verified terminal archives")
    retire.add_argument("campaign_ids", nargs="+")
    retire.add_argument("--apply", action="store_true", help="remove the named redundant files after rechecking")
    sweep = commands.add_parser("sweep-orphans", help="preview removal of unreferenced bundle objects")
    sweep.add_argument("--limit", type=int, default=50)
    sweep.add_argument("--apply", action="store_true", help="remove currently unreferenced objects")
    args = parser.parse_args(argv)
    data = args.data_dir.resolve()
    os.environ["UNITY_HPC_DATA"] = str(data)
    if not (data / "controller/campaigns.db").is_file():
        parser.error("data dir must contain an existing controller campaign journal")
    if getattr(args, "limit", 1) < 1 or getattr(args, "limit", 1) > 100 or getattr(args, "reserve_mib", 0) < 0:
        parser.error("use a limit from 1 to 100 and a nonnegative reserve")
    try:
        if args.command == "plan":
            value = _plan(args.limit, args.after)
        elif args.command == "sweep-orphans":
            value = sweep_orphans(args.limit, apply=args.apply)
        else:
            rows = []
            for identity in dict.fromkeys(args.campaign_ids):
                try:
                    if args.command == "import":
                        item = import_campaign(identity, args.reserve_mib * 1024**2)
                    else:
                        item = retire_campaign(identity) if args.apply else retire_preview(identity)
                except (OSError, ValueError, KeyError, sqlite3.Error, tarfile.TarError, EOFError) as exc:
                    item = {"outcome": "held", "error": str(exc)}
                rows.append({"campaign_id": identity, **item})
            value = {"campaigns": rows}
        print(json.dumps(value, indent=2, sort_keys=True))
        return int(any(row.get("error") for row in value.get("campaigns", [])))
    except (OSError, ValueError, sqlite3.Error) as exc:
        print(str(exc), file=sys.stderr)
        return 1
