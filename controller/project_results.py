"""Project discovery uses journal receipts. Reads verify the requested object before streaming."""

import tempfile
from pathlib import Path

from controller import campaign_contract as contract, campaign_store as store, result_archive as archive
from controller import drive_layout, drive_transfer


def listing(project, after, limit):
    contract.safe_id(project, "project_id")
    contract._positive(after, "after", 2**63 - 1, 0)
    rows = store.project_archives(project, after, limit + 1)
    results = []
    for record in rows[:limit]:
        destination = record["destination"] or "gdrive"
        published = (record["state"] in ("local_verified", "reclaimed") if destination == "local" else
                     record["state"] in ("verified", "reclaimed") and
                     all(f.get("verified") is True and f.get("drive_id") for f in record["manifest"]))
        results.append(dict(project_id=project, campaign_id=record["campaign_id"], task_id=record["task_id"],
                            attempt=record["attempt"], destination=destination, state=record["state"],
                            recorded_at=record["updated"], files=archive._receipts(record) if published else []))
    return {"results": results, "next_cursor": rows[limit - 1]["cursor"] if len(rows) > limit else None}


def restore(policy, project, record, item, target):
    drive = policy["drive"]
    try:
        if drive.get("rclone_remote"):
            drive_layout.restore(drive["rclone_remote"], drive["folder_id"], project,
                                 record["campaign_id"], record["task_id"], record["attempt"],
                                 record["manifest"], item["path"], target)
        else:
            drive_transfer.restore(drive["folder_id"], item["drive_id"], item["sha256"], item["size_bytes"], target)
        archive._verify(target, item)
    except drive_transfer.DriveTransferError as exc:
        if exc.code in ("input", "verification", "conflict"):
            raise contract.Conflict("Drive result failed verification") from None
        raise contract.Unavailable("Drive result is temporarily unavailable") from None
    except (KeyError, ValueError, OSError):
        raise contract.Conflict("restored result differs from receipt") from None


def artifact(identity, task_id, output, project=None, attempt=None, stream=False):
    contract.safe_id(task_id, "task_id")
    output = contract.relative(output)
    if project is not None:
        contract.safe_id(project, "project_id")
    if attempt is not None:
        contract._positive(attempt, "attempt", 2**31 - 1)
    task, policy, record = store.result_source(identity, task_id, attempt)
    if task is None:
        raise FileNotFoundError("artifact is not a declared output or retrieved controller diagnostic")
    if project is not None and project != task["project_id"]:
        raise FileNotFoundError("unknown project result")
    diagnostics = {f["path"] for f in (task["artifacts"] or {}).get("controller_files", [])}
    scoped = project is not None or attempt is not None
    if output in diagnostics or not policy or ("result_storage" not in policy and not scoped):
        if attempt is not None and output in diagnostics:
            from controller import gpu_idle, hardware_class
            job = task.get("diagnostic_job")
            allowed = {hardware_class.hardware_evidence(attempt), hardware_class.gpu_samples(attempt),
                       gpu_idle.evidence(attempt)}
            if job:
                allowed.update((job + ".out", job + ".err"))
            if not job or output not in allowed:
                raise FileNotFoundError("no matching diagnostic")
        elif attempt is not None and attempt != task["attempt"]:
            raise FileNotFoundError("no matching attempt")
        if output not in diagnostics and output not in task["spec"]["outputs"]:
            raise FileNotFoundError("artifact is not a declared output or retrieved controller diagnostic")
        path = store.root(identity) / "results" / task_id / output
        if path.resolve() != path.absolute() or not path.is_file():
            raise FileNotFoundError("artifact has not been retrieved")
        return path

    if not record or output not in archive._selected(task):
        raise FileNotFoundError("unknown result or attempt")
    local = policy.get("result_storage") == "local"
    if record["state"] == "empty":
        raise FileNotFoundError("no result files")
    if record["state"] == "blocked":
        raise contract.Conflict("result publication is blocked")
    if record["state"] not in ("reclaimed", "local_verified" if local else "verified"):
        raise contract.Unavailable("result publication is pending")
    matches = [f for f in record["manifest"] if f["path"] == output]
    if len(matches) != 1:
        raise FileNotFoundError("no unique file receipt")
    item = matches[0]
    if local:
        path = archive._local(record) / output
        try:
            if stream:
                return archive.verified_stream(path, item)
            archive._verify(path, item)
        except (OSError, ValueError):
            raise contract.Conflict("local result failed verification") from None
        return path
    if item.get("verified") is not True or not item.get("drive_id"):
        raise contract.Conflict("unverified Drive receipt")
    with tempfile.TemporaryDirectory() as folder:
        target = Path(folder) / "payload"
        restore(policy, task["project_id"], record, item, target)
        # On Linux the open descriptor survives unlink until the HTTP handler closes it.
        return target.open("rb")
