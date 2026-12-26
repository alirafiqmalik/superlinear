"""Managed result staging and verified Drive delivery outside the campaign lock."""

import contextlib
import fcntl
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import tempfile
import time

from controller import campaign_contract as contract, campaign_store as store, cluster_access, clusters, events
from controller import gpu_idle, hardware_class, managed_storage, scratch_lease
from controller.campaign_slurm import output_dir, remote_root
from lib import paths


RCLONE_REMOTE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{0,63}")


def validate_drive(raw):
    """`rclone_remote` is opt-in. Without it, the frozen shape and the API transport stay unchanged."""
    if (not isinstance(raw, dict) or raw.keys() - {"folder_id", "direct", "retention_seconds", "rclone_remote"}
            or not isinstance(raw.get("folder_id"), str) or not re.fullmatch(r"[A-Za-z0-9_-]{10,128}", raw["folder_id"])
            or type(raw.get("direct", False)) is not bool):
        raise contract.CampaignError("drive requires folder_id, optional direct and retention_seconds")
    retention = contract._positive(raw.get("retention_seconds", 604800), "retention_seconds", 2**31 - 1, 0)
    value = {"folder_id": raw["folder_id"], "direct": raw.get("direct", False), "retention_seconds": retention}
    if "rclone_remote" in raw:
        remote = raw["rclone_remote"]
        if not isinstance(remote, str) or not RCLONE_REMOTE.fullmatch(remote):
            raise contract.CampaignError("drive.rclone_remote must be a simple remote name without a colon")
        if raw.get("direct", False) is not False or "direct" not in raw:
            raise contract.CampaignError("drive.rclone_remote requires direct to be false")
        value["rclone_remote"] = remote
    return value


def _layout(campaign):
    """The pinned rclone remote, Drive root and project when this campaign froze the layout route, else None."""
    backend = campaign["spec"]["backend"]
    policy = backend["drive"] if "drive" in backend else backend["managed_storage"]["drive"]
    remote = policy.get("rclone_remote")
    if remote is None:
        return None
    if not isinstance(remote, str) or not RCLONE_REMOTE.fullmatch(remote) or policy.get("direct") is not False:
        raise contract.CampaignError("frozen drive.rclone_remote is invalid")
    return remote, policy["folder_id"], contract.safe_id(campaign["spec"].get("project_id"), "project_id")


def _selected(task):
    spec = task["spec"]
    return list(dict.fromkeys(spec["outputs"] + spec.get("checkpoints", [])))


def _destination(campaign, record):
    root = campaign["spec"]["backend"]["managed_storage"]["results"]["path"]
    return f'{root}/results/{campaign["id"]}/{record["task_id"]}/a{record["attempt"]}'


def _local(record):
    return store.root(record["campaign_id"]) / "archives" / record["task_id"] / f'a{record["attempt"]}'


def _remote(adapter, action, source, names, **kwargs):
    request = dict(action=action, source=source, names=names, **kwargs)
    program = Path(__file__).with_name("result_snapshot.py").read_text()
    program += "\nprint(json.dumps(run(json.loads(" + repr(json.dumps(request)) + "))))\n"
    timeout = min(7 * 86400, 3600 + kwargs.get("budget", 0) // (1024 * 1024))
    result = adapter.command("python3 -I -B -S -", input=program, timeout=timeout)
    if result.returncode:
        raise RuntimeError("remote result operation failed")
    files = json.loads(result.stdout)
    if not isinstance(files, list) or len(files) > len(names):
        raise ValueError("invalid result manifest")
    seen = set()
    for item in files:
        if (item.keys() != {"path", "sha256", "size_bytes"} or item["path"] not in names or item["path"] in seen
                or not re.fullmatch("[0-9a-f]{64}", item["sha256"])
                or type(item["size_bytes"]) is not int or item["size_bytes"] < 0):
            raise ValueError("invalid result receipt")
        seen.add(item["path"])
    return files


def verified_stream(path, item):
    from controller import result_snapshot
    with result_snapshot.directory(str(path.parent)) as root, result_snapshot.regular(root, path.name) as source:
        receipt = result_snapshot.stream(source)
        if any(receipt[key] != item[key] for key in receipt):
            raise ValueError("retrieved result differs from receipt")
        source.seek(0)
        return os.fdopen(os.dup(source.fileno()), "rb")


def _verify(path, item, *, durable=False):
    with verified_stream(path, item) as source:
        if durable:
            from controller import bundle_storage
            os.fsync(source.fileno())
            for parent in path.parents:
                bundle_storage.sync_directory(parent)
                if parent == paths.controller_dir():
                    break


def _retrieve(adapter, source, local, item):
    target = local / item["path"]
    target.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    if target.parent.resolve() != target.parent.absolute():
        raise ValueError("unsafe local result path")
    if not target.exists():
        if shutil.disk_usage(target.parent).free < item["size_bytes"]:
            raise contract.CampaignError("the controller disk has no space for this result")
        with tempfile.TemporaryDirectory(dir=target.parent) as temp:
            path = Path(temp) / "payload"
            adapter.transfer(path, source + "/" + item["path"], pull=True, size_bytes=item["size_bytes"])
            _verify(path, item)
            os.replace(path, target)
    _verify(target, item, durable=True)


def _receipts(record):
    return [{key: item[key] for key in ("path", "size_bytes", "sha256")} for item in record["manifest"]]


def _staging_budget(campaign, record, results, adapter, actual):
    from controller import campaigns
    with campaigns.lock():
        remaining = campaign["spec"]["result_bytes"] - store.consumed_result_budget(campaign["id"])
        additional = max(0, actual - remaining) if record["attempt"] > 1 else 0
        from controller import asset_store
        reserved = asset_store.reservations(running=campaign["id"]).get(results["quota_pool"], 0)
        managed_storage.verify_result_capacity(results, reserved + additional, adapter.command)
        if additional:
            store.reserve_retry_bytes(record, additional)
        return remaining + additional


def _stored(campaign):
    """Where the results of a campaign with managed storage are final: local, gdrive, or None for an old campaign."""
    return campaign["spec"]["backend"].get("managed_storage", {}).get("result_storage")


def _final_on_controller(campaign):
    return _stored(campaign) == "local"


def _cause(exc):
    """The text to record. The controller's own refusals name no operator path. Other exceptions can."""
    if isinstance(exc, contract.CampaignError):
        return str(exc)
    if isinstance(exc, (OSError, RuntimeError, subprocess.SubprocessError)):
        return "a remote command or a transfer failed"
    return "a copy differs from its source"


def _stage(adapter, campaign, task, record):
    backend = campaign["spec"]["backend"]
    results = backend["managed_storage"]["results"]
    source = output_dir(backend, campaign, task)
    target = _destination(campaign, record)
    needs_no_staging = _final_on_controller(campaign) or campaign["state"] == "cancelling"
    if record["state"] == "protected" and needs_no_staging:
        use_recovery(record)
        return
    gone = scratch_lease.retired(backend["managed_storage"]["scratch"])
    if gone and record["state"] == "pending":
        store.update_archive(record, "empty", error="the site removed the scratch workspace before the result was copied")
        return
    blocked = None
    if record["state"] in ("pending", "protected"):
        names = _selected(task)
        expected = _remote(adapter, "inspect", source, names, budget=campaign["spec"]["storage_bytes"])
        if record["state"] == "protected" and expected != _receipts(record):
            raise contract.CampaignError("scratch no longer matches the protected recovery copy")
        size = sum(f["size_bytes"] for f in expected)
        try:
            remaining = _staging_budget(campaign, record, results, adapter, size)
            if size > remaining:
                raise contract.CampaignError(f"the declared files have {size} bytes, more than the {remaining} left of result_bytes")
            manifest = _remote(adapter, "stage", source, names, target=target,
                               anchor=results["quota_anchor"], budget=remaining)
            if manifest != expected:
                raise ValueError("unverified result snapshot")
        except Exception as exc:
            if record["state"] == "protected" or isinstance(exc, cluster_access.LoginClosed):
                raise
            blocked = _cause(exc)
            manifest = expected
            target = source
        if clusters.current():
            manifest = [{**item, "cluster": clusters.current()} for item in manifest]
        if not blocked:
            record["manifest"] = manifest
            store.update_archive(record, "staged")
    else:
        manifest = record["manifest"]

    local = _local(record)
    for item in manifest:
        _retrieve(adapter, target, local, item)
    attempt = record["attempt"]
    evidence = [hardware_class.hardware_evidence(attempt), hardware_class.gpu_samples(attempt), gpu_idle.evidence(attempt)]
    logs = [task["job_name"] + suffix for suffix in (".err", ".out")]
    public = store.root(campaign["id"]) / "results" / task["task_id"]
    public.mkdir(mode=0o700, parents=True, exist_ok=True)
    for directory, names in () if gone else ((source, evidence), (remote_root(backend, campaign) + "/logs", logs)):
        for item in _remote(adapter, "inspect", directory, names):
            _retrieve(adapter, directory, public, item)
    for item in manifest:
        path = item["path"]
        if "result_storage" not in backend["managed_storage"] and path in task["spec"]["outputs"]:
            dest = public / path
            dest.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
            with tempfile.TemporaryDirectory(dir=dest.parent) as temp:
                copy = Path(temp) / "file"
                shutil.copyfile(local / path, copy)
                _verify(copy, item)
                os.replace(copy, dest)
    if blocked and manifest:
        record["manifest"] = [{**item, "recovery": True} for item in manifest]
        store.update_archive(record, "protected", error=f"staging blocked, verified local recovery copy retained: {blocked}")
        if needs_no_staging:
            use_recovery(record)
    else:
        _publish_local(campaign, record)


def _publish_local(campaign, record):
    state = "local_verified" if _final_on_controller(campaign) else "local"
    store.update_archive(record, state if record["manifest"] else "empty")


def use_recovery(record):
    if record["state"] != "protected":
        raise contract.CampaignError("a verified local recovery copy is required")
    for item in record["manifest"]:
        _verify(_local(record) / item["path"], item, durable=True)
    _publish_local(store.worker_read(record["campaign_id"]), record)


def _deliver_layout(campaign, record, layout):
    """The layout module uploads, verifies and records each row, saving after each step. Never fall back to the API."""
    from controller import drive_layout
    remote, root, project = layout
    # Without managed storage, the results are where the Worker collected them, and they stay there.
    local = store.root(campaign["id"]) / "results" / record["task_id"] if "drive" in campaign["spec"]["backend"] else _local(record)
    for item in record["manifest"]:
        _verify(local / item["path"], item)
    drive_layout.deliver(remote, root, project, campaign["id"], record["task_id"], record["attempt"],
                         local, record["manifest"], lambda: store.update_archive(record, "local"))
    if any(item.get("verified") is not True or item.get("route") != "A" for item in record["manifest"]):
        raise ValueError("Drive delivery incomplete")
    for item in record["manifest"]:
        _verify(local / item["path"], item)
    store.update_archive(record, "verified")


def _deliver(adapter, campaign, record):
    from controller import drive_transfer as drive
    if _final_on_controller(campaign):
        raise ValueError("local results cannot be sent to Drive")
    layout = _layout(campaign)
    if layout:
        return _deliver_layout(campaign, record, layout)
    backend = campaign["spec"]["backend"]
    config = backend["managed_storage"]["drive"]
    folder = config["folder_id"]
    # A verified Route B receipt must be checked through the cluster. An interrupted upload can still fall back.
    if adapter is not None and any(item.get("verified") and item.get("route") == "B" for item in record["manifest"]):
        cluster_access.require_login(backend["ssh_host"], backend.get("manual_login"))
    for number, item in enumerate(record["manifest"]):
        local = _local(record) / item["path"]
        _verify(local, item)
        if item.get("verified"):
            sender = adapter if item["route"] == "B" else None
            drive.verify(sender, folder, item["drive_id"], item["sha256"], item["size_bytes"])
            continue
        name = f'{campaign["id"]}-{record["task_id"]}-a{record["attempt"]}-{number}'
        for sender in ([adapter, None] if config["direct"] and not item.get("recovery") else [None]):
            try:
                if "drive_id" not in item:
                    file_id = drive.generate_id(sender)
                    if not isinstance(file_id, str) or not re.fullmatch("[a-zA-Z0-9_-]{1,256}", file_id):
                        raise ValueError("invalid Drive ID")
                    item["drive_id"] = file_id
                item["route"] = "A" if sender is None else "B"
                store.update_archive(record, "local")
                path = str(local) if sender is None else _destination(campaign, record) + "/" + item["path"]
                drive.upload(sender, folder, item["drive_id"], path, name, item["sha256"], item["size_bytes"])
                drive.verify(sender, folder, item["drive_id"], item["sha256"], item["size_bytes"])
            except Exception as exc:
                if sender is None or isinstance(exc, contract.Conflict):
                    raise
                code = exc.code if isinstance(exc, drive.DriveTransferError) else "unavailable"
                if code in ("conflict", "verification", "input", "internal"):
                    raise
                item["direct_error"] = code
                continue
            item["verified"] = True
            store.update_archive(record, "local")
            break
    for item in record["manifest"][:-1]:
        sender = adapter if item["route"] == "B" else None
        drive.verify(sender, folder, item["drive_id"], item["sha256"], item["size_bytes"])
    store.update_archive(record, "verified")


@contextlib.contextmanager
def _exclusive(name):
    """True while this caller holds the lock. Each cluster has its own locks, but all clusters use one Drive."""
    locks = (paths.controller_dir() if name == "drive.lock" else clusters.directory()) / "locks"
    locks.mkdir(parents=True, exist_ok=True)
    with (locks / name).open("a+b") as handle:
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            yield False
        else:
            yield True


def _discard_transfer(record):
    for item in record["manifest"]:
        if item.get("recovery") or item.get("verified") is not True:
            continue
        path = _local(record) / item["path"]
        try:
            _verify(path, item)
            path.unlink()
        except (OSError, ValueError):
            events.record("result-archive-error", "retained unexpected transfer file", ok=False)


BATCH = 32


def process(adapter_for, *, upload=False, due_only=False):
    """Separate queues keep a slow or unavailable Drive from delaying retrieval or Slurm. A pass works on at most
    BATCH records. Result staging needs the login for each record, so a closed login ends its pass. A Drive upload
    that a closed login or a missing lane refuses (cluster_access.one_pass) is skipped and does not count."""
    states = ("local",) if upload else ("pending", "staged", "protected")
    with _exclusive("drive.lock" if upload else "staging.lock") as available, cluster_access.one_pass():
        if not available:
            return
        done = 0
        for record in _queue(states, due_only) if upload else store.archive_queue(states, BATCH, due_only=due_only):
            if done == BATCH:
                break
            try:
                _work(adapter_for, record, upload)
            except cluster_access.LoginClosed:
                # The record keeps its state and its retry time.
                if upload:
                    continue
                break
            done += 1


def _queue(states, due_only):
    """The Drive queue as it is at the start of the pass, in its order. Each record loads at its turn, and one that
    left the queue is skipped. So no change during the pass can skip or repeat a record."""
    for key in store.archive_keys(states, due_only=due_only, local=True):
        record = store.archive_record(key, states, due_only=due_only)
        if record:
            yield record


def _work(adapter_for, record, upload):
    try:
        campaign = store.worker_read(record["campaign_id"])
        adapter = adapter_for(campaign)
        if upload:
            _deliver(adapter, campaign, record)
            if _stored(campaign) == "gdrive":
                _discard_transfer(record)
        else:
            task = next(t for t in campaign["tasks"] if t["task_id"] == record["task_id"])
            if task["attempt"] != record["attempt"] or task["state"] != "fetching":
                raise contract.CampaignError("the attempt is not ready for staging")
            _stage(adapter, campaign, task, record)
    except cluster_access.LoginClosed:
        raise
    except Exception as exc:
        from controller.drive_transfer_remote import DriveTransferError, CODES
        message = ("Drive unverified, retaining all copies" if upload else
                   f"result staging or local verification failed: {_cause(exc)}. The scratch copy stays until its lease ends")
        if upload and isinstance(exc, DriveTransferError) and exc.code in CODES:
            message += f" ({exc.code})"
            if exc.code in {"conflict", "verification", "input"}:
                message += ". Repair the archive and run --retry-drive"
                store.update_archive(record, "blocked", error=message)
                return
        store.update_archive(record, record["state"], error=message)


def run(stop, adapter_for, mode):
    while not stop.is_set():
        try:
            if mode != "drive" and cluster_access.login_closed():
                pass
            elif mode == "checkpoints":
                with _exclusive("checkpoints.lock") as available:
                    if available:
                        _protect_running(adapter_for)
            else:
                process(adapter_for, upload=mode == "drive", due_only=True)
                if mode == "drive":
                    reclaim_verified(adapter_for)
        except Exception:
            events.record("result-archive-error", f"{mode} pass failed, retained data for retry", ok=False)
        stop.wait(30)


def _protect_running(adapter_for):
    from controller import checkpoint_recovery
    from controller.campaign_lifecycle import CAMPAIGN_TERMINAL
    from controller.campaigns import settings
    live = settings().get("managed_storage", {}).get("scratch", {})
    for identity in store.identities_excluding(CAMPAIGN_TERMINAL):
        campaign = store.worker_read(identity)
        policy = campaign["spec"]["backend"].get("managed_storage")
        if not policy:
            continue
        scratch = policy["scratch"]
        lease = live if live.get("path") == scratch["path"] else scratch
        if "expires_at" in lease and time.time() + lease["margin_seconds"] >= lease["expires_at"]:
            events.record("scratch-expiry", f"{identity} needs an immediate scratch renewal", ok=False)
        for task in campaign["tasks"]:
            if task["state"] == "running" and task["spec"].get("checkpoints"):
                try:
                    checkpoint_recovery.preserve(adapter_for(campaign), campaign, task)
                except cluster_access.LoginClosed:
                    break  # The next pass after the login opens copies it.
                except Exception:
                    events.record("checkpoint-error", f"{identity}/{task['task_id']} checkpoint copy failed", ok=False)


def reclaim(campaign, task_id, attempt, *, live, adapter, apply=False):
    """One explicit attempt only. Never remove undeclared files, directories or shared caches."""
    from controller import campaign_lifecycle as lifecycle
    from controller import drive_transfer as drive
    policy = campaign["spec"]["backend"]["managed_storage"]
    record = next((r for r in campaign["result_archives"] if r["task_id"] == task_id and r["attempt"] == attempt), None)
    controller_local = _final_on_controller(campaign)
    if not record or record["state"] != ("local_verified" if controller_local else "verified"):
        raise contract.CampaignError("complete local verification is required" if controller_local else
                                     "complete Drive verification is required")
    recovery = any(item.get("recovery") for item in record["manifest"])
    if recovery and not controller_local:
        raise contract.CampaignError("a recovery-only archive requires separate manual review")
    if campaign["state"] not in lifecycle.CAMPAIGN_TERMINAL:
        raise contract.CampaignError("an unfinished campaign still owns the files")
    if time.time() < record["updated"] + policy["drive"]["retention_seconds"]:
        raise contract.CampaignError("retention period has not elapsed")
    current = live.get("managed_storage") or {}
    role = "home" if "buffer_percent" in policy["results"] else "pi"
    released = scratch_lease.retired(policy["scratch"])
    required = [(policy["results"], current.get(role, {}))]
    if not released:
        required.append((policy["scratch"], current.get("scratch", {})))
    for source, approved in required:
        if any(approved.get(k) != source[k] for k in ("path", "quota_anchor", "quota_pool")) or not approved.get("eligible"):
            raise contract.CampaignError("frozen storage is no longer approved")
    if live["ssh_host"] != campaign["spec"]["backend"]["ssh_host"]:
        raise contract.CampaignError("cluster has changed")
    names = [f["path"] for f in record["manifest"]]
    task = next(t for t in campaign["tasks"] if t["task_id"] == task_id)
    if not names or len(names) != len(set(names)) or not set(names) <= set(_selected(task)):
        raise contract.CampaignError("result manifest differs from declaration")
    targets = [_destination(campaign, record)]
    if not released and task["attempt"] == attempt:
        targets.append(output_dir(campaign["spec"]["backend"], campaign, task))
    layout = None if controller_local else _layout(campaign)
    if apply:
        with _exclusive("drive.lock") as available, contextlib.ExitStack() as stack:
            if not available:
                raise contract.CampaignError("transfer in progress")
            local = _local(record)
            if policy.get("result_storage") == "gdrive":
                from controller import project_results
                local = Path(stack.enter_context(tempfile.TemporaryDirectory()))
                for item in record["manifest"]:
                    target = local / contract.relative(item["path"])
                    target.parent.mkdir(parents=True, exist_ok=True)
                    project_results.restore(policy, campaign["spec"].get("project_id"), record, item, target)
            for item in record["manifest"]:
                _verify(local / item["path"], item, durable=controller_local)
            if layout:
                from controller import drive_layout
                drive_layout.verify(*layout, campaign["id"], task_id, attempt, local, record["manifest"])
            elif not controller_local:
                for item in record["manifest"]:
                    sender = adapter if item["route"] == "B" else None
                    drive.verify(sender, policy["drive"]["folder_id"], item["drive_id"], item["sha256"], item["size_bytes"])
            for source in targets:
                never_staged = {"anchor": policy["results"]["quota_anchor"]} if recovery and source == _destination(campaign, record) else {}
                _remote(adapter, "remove", source, names, expected=_receipts(record), **never_staged)
            store.update_archive(record, "reclaimed")
    return {"directories": targets, "files": names, "applied": apply}


def reclaim_verified(adapter_for):
    """Remove the Unity copies of delivered results when the operator turned `automatic_reclaim` on.
    Each attempt passes the same checks as an explicit reclamation."""
    from controller import campaigns
    from controller.campaign_lifecycle import CAMPAIGN_TERMINAL
    live = campaigns.settings()
    if not live["automatic_reclaim"]:
        return
    for record in store.archive_queue(("verified", "local_verified"), due_only=True):
        campaign = store.read(record["campaign_id"])
        retention = campaign["spec"]["backend"]["managed_storage"]["drive"]["retention_seconds"]
        if campaign["state"] not in CAMPAIGN_TERMINAL or time.time() < record["updated"] + retention:
            continue
        try:
            reclaim(campaign, record["task_id"], record["attempt"], live=live, adapter=adapter_for(campaign), apply=True)
        except cluster_access.LoginClosed:
            break
        except Exception as exc:
            store.update_archive(record, record["state"], error=f"Unity copy retained: {exc}")


def main():
    import argparse
    from controller import campaigns
    parser = argparse.ArgumentParser(description="Review or reclaim verified files of one terminal attempt")
    parser.add_argument("campaign")
    parser.add_argument("task")
    parser.add_argument("attempt", type=int)
    operation = parser.add_mutually_exclusive_group()
    operation.add_argument("--apply", action="store_true")
    operation.add_argument("--retry-drive", action="store_true", help="retry after resolving a Drive conflict")
    operation.add_argument("--use-recovery", action="store_true", help="archive a protected local copy via route A")
    args = parser.parse_args()
    campaign = store.read(args.campaign)
    try:
        with clusters.lane(clusters.of(campaign["spec"]["backend"])):
            if args.retry_drive:
                with _exclusive("drive.lock") as available:
                    if not available:
                        parser.exit(1, "Drive transfer in progress. Retry later.\n")
                    record = next(r for r in campaign["result_archives"] if r["task_id"] == args.task
                                  and r["attempt"] == args.attempt and r["state"] == "blocked")
                    store.update_archive(record, "local")
                    return
            if args.use_recovery:
                with _exclusive("staging.lock") as available:
                    if not available:
                        parser.exit(1, "Staging in progress. Retry later.\n")
                    use_recovery(next(r for r in campaign["result_archives"]
                                      if r["task_id"] == args.task and r["attempt"] == args.attempt))
                    return
            print(json.dumps(reclaim(campaign, args.task, args.attempt, live=campaigns.settings(),
                                     adapter=campaigns.slurm_adapter(campaign), apply=args.apply)))
    except Exception:
        parser.exit(1, "Unable to verify or reclaim this attempt. Inspect its archive status.\n")


if __name__ == "__main__":
    main()
