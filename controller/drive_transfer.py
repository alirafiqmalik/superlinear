"""Google Drive transfer for one archived file, on either route.

Route A (`adapter=None`): the controller runs `drive_transfer_remote` in its own process with its
own credentials. Route B (`adapter` given): the controller sends the same module's text, plus one
JSON request, to `python3 -I -B -` on Unity over stdin through `adapter.command`. The remote process
reads its own ~/.secrets/clouds/gdrive; no credential, credential path, or token crosses the
boundary, appears in arguments, the environment, a log, or an exception.

The caller owns staging, the journal, retries, and route choice. Safe retry rests on Drive IDs that
`generate_id` pre-generates: `upload` with the same IDs either creates the file once or finds the
earlier result and verifies it. A mismatching object under that ID is a conflict; nothing is ever
overwritten or deleted. Every failure raises `DriveTransferError` with a fixed code and `retryable`.
"""
from __future__ import annotations

import contextlib
import functools
import json
import os
import subprocess
import tempfile
from pathlib import Path

from controller import drive_transfer_remote as core
from controller.drive_transfer_remote import DriveTransferError

__all__ = ["DriveTransferError", "generate_id", "upload", "verify", "restore"]

REMOTE_COMMAND = "umask 077; cd / && exec python3 -I -B -"
GENERATE_TIMEOUT = 120
VERIFY_BASE_TIMEOUT = 300
UPLOAD_BASE_TIMEOUT = 900
VERIFY_BYTES_PER_SECOND = 2 * 1024 * 1024
UPLOAD_BYTES_PER_SECOND = 1024 * 1024
TIMEOUT_CAP = 7 * 24 * 3600


@functools.lru_cache(maxsize=1)
def _remote_source():
    return Path(core.__file__).read_text(encoding="utf-8")


def _timeout(base, size, rate):
    return min(TIMEOUT_CAP, base + size // rate)


def _program(operation, params):
    request = json.dumps({"operation": operation, "params": params}, sort_keys=True)
    return _remote_source() + "\n\nisolate_import_path()\nraise SystemExit(run_request(" + repr(request) + "))\n"


def _remote(adapter, operation, params, timeout):
    try:
        result = adapter.command(REMOTE_COMMAND, timeout=timeout, input=_program(operation, params))
    except subprocess.TimeoutExpired:
        raise DriveTransferError("transient", "the Unity transfer helper timed out", True) from None
    except OSError:
        raise DriveTransferError("transient", "the Unity transfer helper could not start", True) from None
    reply = _last_reply(getattr(result, "stdout", "") or "")
    if reply is None:
        status = getattr(result, "returncode", None)
        # Never forward stderr: it can name paths. 126 and 127 mean no usable python3 there.
        raise DriveTransferError("unavailable" if status in (126, 127) else "transient",
                                 "the Unity transfer helper returned no reply (exit " + str(status) + ")",
                                 status not in (126, 127))
    if reply.get("ok") is True and result.returncode == 0:
        return reply
    code = reply.get("code") if isinstance(reply.get("code"), str) and reply["code"] in core.CODES else "internal"
    raise DriveTransferError(code, "the Unity transfer helper failed", reply.get("retryable") is True and code == "transient")


def _last_reply(text):
    for line in reversed(str(text).splitlines()):
        line = line.strip()
        if line.startswith("{"):
            try:
                value = json.loads(line)
            except ValueError:
                return None
            return value if isinstance(value, dict) and isinstance(value.get("ok"), bool) else None
    return None


def generate_id(adapter) -> str:
    """Reserve one Drive file ID for later `upload` retries."""
    reply = core.execute("generate_id", {}) if adapter is None else _remote(adapter, "generate_id", {}, GENERATE_TIMEOUT)
    return core.check_id(reply.get("id"), "file id")


def upload(adapter, folder_id, file_id, path, name, sha256, size_bytes) -> None:
    """Stream the file at `path` into the Drive folder under the reserved `file_id`, then verify it."""
    params = {"folder_id": core.check_id(folder_id, "folder id"), "file_id": core.check_id(file_id, "file id"),
              "path": path, "name": core.check_name(name), "sha256": core.check_digest(sha256),
              "size_bytes": core.check_size(size_bytes)}
    core.check_path(path)
    if adapter is None:
        core.execute("upload", params)
    else:
        _confirm(_remote(adapter, "upload", params, _timeout(UPLOAD_BASE_TIMEOUT, size_bytes, UPLOAD_BYTES_PER_SECOND)), file_id)


def verify(adapter, folder_id, file_id, sha256, size_bytes) -> None:
    """Check by ID that the Drive file has the folder as sole parent, the size, and the SHA-256."""
    params = {"folder_id": core.check_id(folder_id, "folder id"), "file_id": core.check_id(file_id, "file id"),
              "sha256": core.check_digest(sha256), "size_bytes": core.check_size(size_bytes)}
    if adapter is None:
        core.execute("verify", params)
    else:
        _confirm(_remote(adapter, "verify", params, _timeout(VERIFY_BASE_TIMEOUT, size_bytes, VERIFY_BYTES_PER_SECOND)), file_id)


@contextlib.contextmanager
def restore_target(target: Path):
    """Make a verified download visible only on success, without replacing another file."""
    core.check_path(str(target))
    if target.parent.resolve() != target.parent or target.exists() or target.is_symlink():
        raise DriveTransferError("input", "restore requires a new path in a real directory")
    try:
        with tempfile.NamedTemporaryFile(dir=target.parent) as output:
            yield output
            output.flush()
            os.link(output.name, target)
    except OSError:
        raise DriveTransferError("transient", "could not save the restored file", True) from None


def restore(folder_id, file_id, sha256, size_bytes, target: Path) -> None:
    """Read one object by ID with the controller's credentials, verifying metadata and bytes."""
    params = {"folder_id": core.check_id(folder_id, "folder id"), "file_id": core.check_id(file_id, "file id"),
              "sha256": core.check_digest(sha256), "size_bytes": core.check_size(size_bytes)}
    with restore_target(target) as output:
        core.execute("verify", params, output=output)


def _confirm(reply, file_id):
    if reply.get("verified") is not True or reply.get("id") != file_id:
        raise DriveTransferError("verification", "the Unity transfer helper did not confirm the Drive file")
