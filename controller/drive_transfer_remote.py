"""Standalone Google Drive transfer core. Standard library only; Google libraries load lazily.

One source serves both archive routes. The controller imports it for route A (local
credentials). For route B, `controller/drive_transfer.py` sends this file's text to
`python3 -I -B -` on Unity over stdin, so it must never import a sibling module.
Keep the syntax compatible with Python 3.8.

Credentials live only in the fixed private directory ~/.secrets/clouds/gdrive of the
user that runs this code. They are read through directory file descriptors, never
passed in arguments or the environment, never logged, never written, and never put in
an exception message. Every failure is a `DriveTransferError` with a fixed message.
"""
from __future__ import annotations

import hashlib
import json
import os
import pwd
import re
import stat
import sys

SECRET_PARTS = (".secrets", "clouds", "gdrive")
OAUTH_TOKEN = "token.json"
CLIENT_SECRET = "client_secret.json"
SERVICE_ACCOUNT = "service-account.json"
SCOPES = ("https://www.googleapis.com/auth/drive",)
CREDENTIAL_LIMIT = 1024 * 1024
BLOCK = 8 * 1024 * 1024
CHUNK = 8 * 1024 * 1024  # a multiple of 256 KiB, as resumable uploads require
HTTP_TIMEOUT = 120
API_RETRIES = 5
DRIVE_ID = re.compile(r"[A-Za-z0-9_-]{10,128}")
SHA256 = re.compile(r"[a-f0-9]{64}")
OCTET = "application/octet-stream"
RETRYABLE_REASONS = {"rateLimitExceeded", "userRateLimitExceeded", "backendError", "internalError"}
CODES = {"input", "credentials", "unavailable", "conflict", "verification", "transient", "denied", "internal"}


class DriveTransferError(RuntimeError):
    """A failure with a fixed code and message. `retryable` tells the caller whether a retry can help."""

    def __init__(self, code, message, retryable=False):
        super().__init__(message)
        self.code = code
        self.retryable = bool(retryable)


def _uid():
    return os.geteuid()


def _fail(code, message, retryable=False):
    raise DriveTransferError(code, message, retryable)


# --- input checks -------------------------------------------------------------------------


def check_id(value, role):
    if not isinstance(value, str) or not DRIVE_ID.fullmatch(value):
        _fail("input", "invalid Drive " + role)
    return value


def check_digest(value):
    if not isinstance(value, str) or not SHA256.fullmatch(value):
        _fail("input", "invalid SHA-256 digest")
    return value


def check_size(value):
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        _fail("input", "invalid size")
    return value


def check_name(value):
    if (not isinstance(value, str) or not value or value in (".", "..") or len(value.encode("utf-8", "replace")) > 255
            or any(ord(c) < 32 or ord(c) == 127 or c in "/\\" for c in value)):
        _fail("input", "invalid Drive file name")
    return value


def check_path(value):
    if (not isinstance(value, str) or not value.startswith("/") or "\0" in value or os.path.normpath(value) != value
            or value == "/"):
        _fail("input", "the source path must be absolute and normalized")
    parts = value.split("/")[1:]
    if any(part in ("", ".", "..") for part in parts):
        _fail("input", "the source path must be absolute and normalized")
    if SECRET_PARTS[0] in parts:
        _fail("input", "the source path must not enter a credential directory")
    return parts


# --- private credential directory ---------------------------------------------------------


def _open_directory(name, parent=None):
    """Open one directory without following a symlink. Return the descriptor or -1; no exception escapes."""
    flags = os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC | (os.O_NOFOLLOW if parent is not None else 0)
    try:
        return os.open(name, flags, dir_fd=parent)
    except OSError:
        return -1


def _private_dir():
    """Open ~/.secrets/clouds/gdrive component by component; return its descriptor."""
    try:
        home = pwd.getpwuid(_uid()).pw_dir
    except KeyError:
        home = ""
    current = _open_directory("/") if home.startswith("/") and os.path.normpath(home) == home else -1
    for component in home.split("/")[1:]:
        if current < 0:
            break
        child = _open_directory(component, current)
        os.close(current)
        current = child
    if current < 0:
        _fail("credentials", "the home directory is unavailable")
    problem = ""
    info = os.fstat(current)
    if info.st_uid != _uid() or info.st_mode & 0o022:
        problem = "the home directory must belong to this user and be closed to group and others for writing"
    for part in SECRET_PARTS if not problem else ():
        child = _open_directory(part, current)
        os.close(current)
        current = child
        if current < 0:
            problem = "the credential directory chain is missing or contains a symlink"
            break
        info = os.fstat(current)
        if info.st_uid != _uid() or stat.S_IMODE(info.st_mode) != 0o700:
            problem = "credential directories must belong to this user and have mode 0700"
            break
    if problem:
        if current >= 0:
            os.close(current)
        _fail("credentials", problem)
    return current


def _read_private_json(directory, name, role):
    try:
        descriptor = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC, dir_fd=directory)
    except FileNotFoundError:
        return None
    except OSError:
        descriptor = -1
    if descriptor < 0:
        _fail("credentials", "the " + role + " file is unreadable or a symlink")
    problem, data = "", b""
    try:
        info = os.fstat(descriptor)
        if (not stat.S_ISREG(info.st_mode) or info.st_uid != _uid() or stat.S_IMODE(info.st_mode) != 0o600
                or info.st_nlink != 1 or info.st_size > CREDENTIAL_LIMIT):
            problem = "the " + role + " file must be a regular file with one link, owned by this user, mode 0600"
        else:
            data = os.read(descriptor, CREDENTIAL_LIMIT + 1)
    finally:
        os.close(descriptor)
    if problem:
        _fail("credentials", problem)
    value = None
    try:
        value = json.loads(data.decode("utf-8"))
    except (ValueError, UnicodeDecodeError):
        pass
    if not isinstance(value, dict):
        _fail("credentials", "the " + role + " file must hold one JSON object")
    return value


def credential_material():
    """Validate the private directory and files; return (mode, info). Never prints or logs a value."""
    directory = _private_dir()
    try:
        token = _read_private_json(directory, OAUTH_TOKEN, "OAuth token")
        client = _read_private_json(directory, CLIENT_SECRET, "OAuth client")
        account = _read_private_json(directory, SERVICE_ACCOUNT, "service account")
    finally:
        os.close(directory)
    if account is not None and (token is not None or client is not None):
        _fail("credentials", "OAuth and service account credentials are both present; keep one kind")
    if account is not None:
        return "service_account", account
    if token is None or client is None:
        _fail("credentials", "OAuth requires both client and token files")
    info = dict(token)
    section = client.get("installed") or client.get("web")
    if not isinstance(section, dict):
        _fail("credentials", "invalid OAuth client file")
    for key in ("client_id", "client_secret"):
        if info.get(key) and info[key] != section.get(key):
            _fail("credentials", "OAuth token and client do not match")
        info[key] = section.get(key)
    for key in ("refresh_token", "client_id", "client_secret"):
        if not isinstance(info.get(key), str) or not info[key]:
            _fail("credentials", "the OAuth credentials are incomplete")
    return "oauth", info


# --- local file ---------------------------------------------------------------------------


def open_source(path):
    """Open a regular file with no symlink at any component. Return (stream, stat_result)."""
    parts = check_path(path)
    current = _open_directory("/")
    descriptor = -1
    for part in parts[:-1]:
        if current < 0:
            break
        child = _open_directory(part, current)
        os.close(current)
        current = child
    if current >= 0:
        try:
            descriptor = os.open(parts[-1], os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC, dir_fd=current)
        except OSError:
            descriptor = -1
        os.close(current)
    if descriptor < 0:
        _fail("input", "the source file is missing, unreadable, or reached through a symlink")
    info = os.fstat(descriptor)
    if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or info.st_uid != _uid():
        os.close(descriptor)
        _fail("input", "the source must be a regular file")
    return os.fdopen(descriptor, "rb"), info


def _hash_stream(stream, limit):
    digest, total = hashlib.sha256(), 0
    stream.seek(0)
    while True:
        block = stream.read(BLOCK)
        if not block:
            break
        total += len(block)
        if total > limit:
            break
        digest.update(block)
    stream.seek(0)
    return digest.hexdigest(), total


class _HashSink:
    def __init__(self, limit, output=None):
        self.digest, self.total, self.limit = hashlib.sha256(), 0, limit
        self.output = output

    def write(self, block):
        self.total += len(block)
        if self.total > self.limit:
            _fail("verification", "the Drive file is larger than declared")
        self.digest.update(block)
        if self.output is not None:
            self.output.write(block)
        return len(block)


# --- Google API ---------------------------------------------------------------------------


def _http_status(exc):
    response = getattr(exc, "resp", None)
    status = getattr(response, "status", None)
    return status if isinstance(status, int) else None


def _http_reason(exc):
    try:
        body = json.loads(getattr(exc, "content", b"") or b"{}")
        errors = body["error"]["errors"]
        return str(errors[0]["reason"])[:60]
    except (ValueError, KeyError, IndexError, TypeError, AttributeError):
        return ""


def translate(exc):
    """Map any library failure to a fixed message. The original text never leaves this function."""
    if isinstance(exc, DriveTransferError):
        return exc
    names = {cls.__name__ for cls in type(exc).__mro__}
    status = _http_status(exc)
    if status is not None:
        reason = _http_reason(exc)
        if status == 409:
            return DriveTransferError("conflict", "Drive reports that the file id is in use")
        if status == 401:
            return DriveTransferError("credentials", "Drive rejected the credentials")
        if status in (429, 500, 502, 503, 504) or (status == 403 and reason in RETRYABLE_REASONS):
            return DriveTransferError("transient", "Drive is busy (HTTP " + str(status) + ")", True)
        if status in (403, 404):
            return DriveTransferError("denied", "Drive denied the request or cannot find the object (HTTP " + str(status) + ")")
        return DriveTransferError("internal", "Drive rejected the request (HTTP " + str(status) + ")")
    if "RefreshError" in names:
        return DriveTransferError("credentials", "Drive credentials could not be refreshed")
    if names & {"TransportError", "HttpLib2Error", "ConnectionError", "TimeoutError", "timeout", "OSError", "IncompleteRead"}:
        return DriveTransferError("transient", "the network failed during the Drive request", True)
    return DriveTransferError("internal", "unexpected " + type(exc).__name__ + " during the Drive request")


class Drive:
    """The only code that touches the Google libraries."""

    def __init__(self, service, modules):
        self.service, self.modules = service, modules

    def _call(self, request):
        return request.execute(num_retries=API_RETRIES)

    def generate_id(self):
        reply = self._call(self.service.files().generateIds(count=1, space="drive"))
        return reply["ids"][0]

    def metadata(self, file_id, fields):
        try:
            return self._call(self.service.files().get(fileId=file_id, fields=fields, supportsAllDrives=True))
        except Exception as exc:  # noqa: BLE001 - classified below
            if _http_status(exc) == 404:
                return None
            raise

    def create(self, file_id, name, folder_id, stream, size):
        body = {"id": file_id, "name": name, "parents": [folder_id], "mimeType": OCTET}
        media = self.modules["MediaIoBaseUpload"](stream, mimetype=OCTET, chunksize=CHUNK, resumable=size > 0)
        request = self.service.files().create(body=body, media_body=media, fields="id", supportsAllDrives=True)
        if size == 0:
            return self._call(request)
        response = None
        while response is None:
            _, response = request.next_chunk(num_retries=API_RETRIES)
        return response

    def download(self, file_id, sink):
        request = self.service.files().get_media(fileId=file_id, supportsAllDrives=True)
        downloader = self.modules["MediaIoBaseDownload"](sink, request, chunksize=CHUNK)
        done = False
        while not done:
            _, done = downloader.next_chunk(num_retries=API_RETRIES)


def open_drive():
    mode, info = credential_material()
    problem = ""
    try:
        import httplib2
        import google_auth_httplib2
        from googleapiclient.discovery import build
        from googleapiclient.http import MediaIoBaseDownload, MediaIoBaseUpload
        if mode == "service_account":
            from google.oauth2 import service_account
            credentials = service_account.Credentials.from_service_account_info(info, scopes=list(SCOPES))
        else:
            from google.oauth2.credentials import Credentials
            credentials = Credentials.from_authorized_user_info(info)
    except ImportError:
        problem = "unavailable"
    except Exception:  # noqa: BLE001 - library text can echo credential fields
        problem = "credentials"
    finally:
        info.clear()
    if problem == "unavailable":
        _fail("unavailable", "install google-api-python-client and google-auth for this Python")
    if problem:
        _fail("credentials", "the Drive credentials are malformed")
    http = google_auth_httplib2.AuthorizedHttp(credentials, http=httplib2.Http(timeout=HTTP_TIMEOUT))
    service = build("drive", "v3", http=http, cache_discovery=False, static_discovery=True)
    return Drive(service, {"MediaIoBaseUpload": MediaIoBaseUpload, "MediaIoBaseDownload": MediaIoBaseDownload})


# --- operations ---------------------------------------------------------------------------

FILE_FIELDS = "id,name,mimeType,parents,size,trashed,sha256Checksum"


def _folder_ready(drive, folder_id):
    folder = drive.metadata(folder_id, "id,mimeType,trashed,capabilities(canAddChildren)")
    if folder is None:
        _fail("denied", "the Drive folder is missing or not visible to these credentials")
    if (folder.get("id") != folder_id or folder.get("mimeType") != "application/vnd.google-apps.folder"
            or folder.get("trashed")):
        _fail("conflict", "the Drive folder is trashed or not a folder")
    if (folder.get("capabilities") or {}).get("canAddChildren") is False:
        _fail("denied", "the credentials cannot add files to the Drive folder")


def _check_remote(drive, meta, folder_id, file_id, sha256, size, name=None, output=None):
    if meta is None:
        _fail("verification", "the Drive file does not exist")
    mime = str(meta.get("mimeType", ""))
    if (meta.get("id") != file_id or meta.get("trashed") or mime.startswith("application/vnd.google-apps.")
            or meta.get("parents") != [folder_id] or (name is not None and meta.get("name") != name)):
        _fail("conflict", "the Drive file id belongs to a different object")
    if str(meta.get("size", "")) != str(size):
        _fail("conflict", "the Drive file size differs from the declared size")
    remote = meta.get("sha256Checksum")
    if remote:
        if str(remote).lower() != sha256:
            _fail("conflict", "the Drive file SHA-256 differs from the declared digest")
        if output is None:
            return
    sink = _HashSink(size, output)
    drive.download(file_id, sink)
    if sink.total != size or sink.digest.hexdigest() != sha256:
        _fail("conflict", "the Drive file content differs from the declared digest")


def op_generate_id(drive, params):
    value = drive.generate_id()
    return {"id": check_id(value, "file id")}


def op_verify(drive, params, output=None):
    folder_id, file_id = check_id(params.get("folder_id"), "folder id"), check_id(params.get("file_id"), "file id")
    sha256, size = check_digest(params.get("sha256")), check_size(params.get("size_bytes"))
    _check_remote(drive, drive.metadata(file_id, FILE_FIELDS), folder_id, file_id, sha256, size, output=output)
    return {"id": file_id, "verified": True}


def check_source(params, stream, source_info):
    """Check the declared size and digest against the opened file, before any credential is read."""
    size, sha256 = check_size(params.get("size_bytes")), check_digest(params.get("sha256"))
    check_name(params.get("name"))
    if source_info.st_size != size:
        _fail("verification", "the source size differs from the declared size")
    actual, total = _hash_stream(stream, size)
    if total != size or actual != sha256:
        _fail("verification", "the source content differs from the declared digest")


def op_upload(drive, params, stream, source_info):
    folder_id, file_id = check_id(params.get("folder_id"), "folder id"), check_id(params.get("file_id"), "file id")
    sha256, size, name = params["sha256"], params["size_bytes"], params["name"]
    _folder_ready(drive, folder_id)
    existing = drive.metadata(file_id, FILE_FIELDS)
    if existing is None:
        error = None
        try:
            drive.create(file_id, name, folder_id, stream, size)
        except Exception as exc:  # noqa: BLE001
            error = translate(exc)
        # A 409 means an earlier attempt already created the id: judge that file by its content below.
        if error is not None and error.code != "conflict":
            raise error
    after = os.fstat(stream.fileno())
    if (after.st_size, after.st_mtime_ns) != (source_info.st_size, source_info.st_mtime_ns):
        _fail("verification", "the source file changed during the upload")
    _check_remote(drive, drive.metadata(file_id, FILE_FIELDS), folder_id, file_id, sha256, size, name)
    return {"id": file_id, "verified": True}


def _dispatch(operation, params, drive, output):
    if operation == "upload":
        stream, info = open_source(params.get("path"))
        with stream:
            for key in ("folder_id", "file_id"):
                check_id(params.get(key), key.replace("_", " "))
            check_source(params, stream, info)
            return op_upload(drive or open_drive(), params, stream, info)
    if operation == "verify":
        return op_verify(drive or open_drive(), params, output)
    if operation == "generate_id":
        return op_generate_id(drive or open_drive(), params)
    _fail("input", "unknown operation")


def execute(operation, params, drive=None, *, output=None):
    """Run one operation. Raises DriveTransferError only; the raise happens outside the handler so
    no library exception stays attached as context."""
    error = None
    try:
        return _dispatch(operation, params, drive, output)
    except (KeyboardInterrupt, SystemExit):
        raise
    except BaseException as exc:  # noqa: BLE001 - nothing but a fixed message may leave
        error = translate(exc)
    raise error


# --- remote entry point -------------------------------------------------------------------


def isolate_import_path():
    """Drop the working directory from the import path before any lazy import."""
    cwd = os.getcwd()
    sys.path[:] = [entry for entry in sys.path if entry and os.path.abspath(entry) != cwd]


def run_request(request_json):
    """Run one JSON request and print exactly one JSON reply line. Return the exit status."""
    try:
        request = json.loads(request_json)
        reply = dict(execute(request["operation"], request["params"]), ok=True)
    except DriveTransferError as exc:
        reply = {"ok": False, "code": exc.code, "message": str(exc), "retryable": exc.retryable}
    except Exception:  # noqa: BLE001
        reply = {"ok": False, "code": "internal", "message": "the transfer helper failed", "retryable": False}
    sys.stdout.write(json.dumps(reply) + "\n")
    sys.stdout.flush()
    return 0
