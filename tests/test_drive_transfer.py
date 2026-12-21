"""Google Drive transfer: credentials, source validation, retries, and both routes, with fakes only.

No test reads a real credential, opens a network connection, or calls Drive. A fake Google library
stack stands in for the real one, and a fake adapter runs the remote program in this process.
"""
import ast
import contextlib
import hashlib
import io
import json
import os
import subprocess
import sys
import types
from types import SimpleNamespace

import pytest

from controller import drive_transfer as drive
from controller import drive_transfer_remote as core

FOLDER = "folder-AAAAAAAAAA"
SECRET_VALUES = ("SECRET-REFRESH", "SECRET-CLIENT", "SECRET-ACCESS", "SECRET-KEY")


# --- fake Google libraries ----------------------------------------------------------------


class FakeHttpError(Exception):
    def __init__(self, status, reason=""):
        super().__init__("raw library text with SECRET-ACCESS and /fake/path")
        self.resp = SimpleNamespace(status=status)
        self.content = json.dumps({"error": {"errors": [{"reason": reason}]}}).encode()


FakeHttpError.__name__ = "HttpError"


class FakeRefreshError(Exception):
    pass


FakeRefreshError.__name__ = "RefreshError"


class DriveState:
    def __init__(self):
        self.objects = {FOLDER: {"name": "archive", "mimeType": "application/vnd.google-apps.folder", "parents": ["root"],
                                 "content": b"", "trashed": False}}
        self.calls = []
        self.commits = 0
        self.chunk_sizes = []
        self.provide_sha = True
        self.fail_during_upload_after = None   # raise a network error after this many chunks, nothing stored
        self.lose_response = False             # store the file, then fail as if the reply never arrived
        self.preexisting_on_create = None      # create this object just before the commit, to force a 409
        self.on_create = None                  # hook run before the commit
        self.next_id = 0
        self.fail_with = None                  # raise this on the next metadata read
        self.can_add = True

    def meta(self, file_id, fields):
        item = self.objects.get(file_id)
        if item is None:
            raise FakeHttpError(404, "notFound")
        content = item["content"]
        full = {"id": file_id, "name": item["name"], "mimeType": item["mimeType"], "parents": list(item["parents"]),
                "size": str(len(content)), "trashed": item["trashed"], "capabilities": {"canAddChildren": self.can_add}}
        if self.provide_sha:
            full["sha256Checksum"] = hashlib.sha256(content).hexdigest().upper()
        wanted = {field.split("(")[0] for field in fields.split(",")}
        return {key: value for key, value in full.items() if key in wanted}


class Req:
    def __init__(self, run, chunks=None):
        self.run, self.chunks = run, chunks

    def execute(self, num_retries=0):
        assert num_retries >= 1
        return self.run()

    def next_chunk(self, num_retries=0):
        assert num_retries >= 1
        return self.chunks()


class Files:
    def __init__(self, state):
        self.state = state

    def generateIds(self, count, space):
        assert (count, space) == (1, "drive")

        def run():
            self.state.next_id += 1
            self.state.calls.append("generateIds")
            return {"ids": ["generated-%010d" % self.state.next_id]}
        return Req(run)

    def get(self, fileId, fields, supportsAllDrives):
        assert supportsAllDrives is True

        def run():
            self.state.calls.append("get")
            if self.state.fail_with is not None:
                error, self.state.fail_with = self.state.fail_with, None
                raise error
            return self.state.meta(fileId, fields)
        return Req(run)

    def get_media(self, fileId, supportsAllDrives):
        assert supportsAllDrives is True
        return SimpleNamespace(file_id=fileId)

    def create(self, body, media_body, fields, supportsAllDrives):
        state = self.state
        assert supportsAllDrives is True and fields == "id"
        assert body["mimeType"] == "application/octet-stream" and len(body["parents"]) == 1
        assert media_body.chunksize % (256 * 1024) == 0
        buffer, sent = [], [0]

        def commit():
            if state.on_create:
                state.on_create()
            if state.preexisting_on_create is not None:
                state.objects[body["id"]] = state.preexisting_on_create
            if body["id"] in state.objects:
                raise FakeHttpError(409, "duplicate")
            if body["parents"][0] not in state.objects:
                raise FakeHttpError(404, "notFound")
            state.objects[body["id"]] = {"name": body["name"], "mimeType": body["mimeType"], "parents": body["parents"],
                                         "content": b"".join(buffer), "trashed": False}
            state.commits += 1
            if state.lose_response:
                raise ConnectionError("reply lost with SECRET-ACCESS")
            return {"id": body["id"]}

        def chunks():
            state.calls.append("create-chunk")
            block = media_body.stream.read(media_body.chunksize)
            state.chunk_sizes.append(len(block))
            buffer.append(block)
            sent[0] += 1
            if state.fail_during_upload_after is not None and sent[0] > state.fail_during_upload_after:
                raise ConnectionError("network down")
            if len(block) < media_body.chunksize or not block:
                return None, commit()
            return None, None

        if not media_body.resumable:
            def whole():
                state.calls.append("create-simple")
                buffer.append(media_body.stream.read())
                return commit()
            return Req(whole)
        return Req(None, chunks)


def install_fake_google(monkeypatch, state):
    def module(name, **attributes):
        value = types.ModuleType(name)
        value.__path__ = []
        value.__dict__.update(attributes)
        monkeypatch.setitem(sys.modules, name, value)
        return value

    class Upload:
        def __init__(self, stream, mimetype, chunksize, resumable):
            self.stream, self.mimetype, self.chunksize, self.resumable = stream, mimetype, chunksize, resumable

    class Download:
        def __init__(self, sink, request, chunksize):
            self.sink, self.request, self.chunksize = sink, request, chunksize
            self.content = state.objects[request.file_id]["content"]
            self.offset = 0

        def next_chunk(self, num_retries=0):
            assert num_retries >= 1
            state.calls.append("download-chunk")
            self.sink.write(self.content[self.offset:self.offset + self.chunksize])
            self.offset += self.chunksize
            return None, self.offset >= len(self.content)

    def build(name, version, http, cache_discovery, static_discovery):
        assert (name, version, cache_discovery, static_discovery) == ("drive", "v3", False, True)
        assert http.timeout > 0 and http.credentials.kind in ("oauth", "service_account")
        return SimpleNamespace(files=lambda: Files(state))

    module("httplib2", Http=lambda timeout: SimpleNamespace(timeout=timeout))
    module("google_auth_httplib2", AuthorizedHttp=lambda credentials, http: SimpleNamespace(credentials=credentials, timeout=http.timeout))
    module("googleapiclient")
    module("googleapiclient.discovery", build=build)
    module("googleapiclient.http", MediaIoBaseUpload=Upload, MediaIoBaseDownload=Download)
    oauth = SimpleNamespace(from_authorized_user_info=lambda info: SimpleNamespace(kind="oauth", info=dict(info)))
    account = SimpleNamespace(from_service_account_info=lambda info, scopes: SimpleNamespace(kind="service_account", scopes=scopes))
    module("google")
    service_account = module("google.oauth2.service_account", Credentials=account)
    module("google.oauth2", service_account=service_account)
    module("google.oauth2.credentials", Credentials=oauth)


@pytest.fixture
def state(monkeypatch):
    value = DriveState()
    install_fake_google(monkeypatch, value)
    return value


# --- credentials and source fixtures ------------------------------------------------------


def write_private(path, content, mode=0o600):
    path.write_text(json.dumps(content))
    path.chmod(mode)


@pytest.fixture
def home(tmp_path, monkeypatch):
    root = tmp_path / "home"
    directory = root / ".secrets" / "clouds" / "gdrive"
    directory.mkdir(parents=True)
    for folder in (root, root / ".secrets", root / ".secrets" / "clouds", directory):
        folder.chmod(0o700)
    write_private(directory / "token.json", {"refresh_token": "SECRET-REFRESH", "client_id": "client-id",
                                              "client_secret": "SECRET-CLIENT", "token": "SECRET-ACCESS"})
    write_private(directory / "client_secret.json", {"installed": {"client_id": "client-id", "client_secret": "SECRET-CLIENT"}})
    monkeypatch.setattr(core.pwd, "getpwuid", lambda uid: SimpleNamespace(pw_dir=str(root)))
    return SimpleNamespace(root=root, secrets=directory)


@pytest.fixture
def source(tmp_path):
    folder = tmp_path / "archive"
    folder.mkdir()
    return folder


def make_file(folder, data, name="result.bin"):
    path = folder / name
    path.write_bytes(data)
    return path, hashlib.sha256(data).hexdigest(), len(data)


def clean(error, home=None):
    text = str(error)
    assert not any(secret in text for secret in SECRET_VALUES)
    assert "/tmp" not in text and "/home" not in text and ".secrets" not in text
    if home is not None:
        assert str(home.root) not in text
    return error


class RemoteAdapter:
    """Runs the program that the controller sends, in this process, the way `python3 -I -B -` would."""

    def __init__(self):
        self.calls = []

    def command(self, command, timeout=90, input=None):
        self.calls.append(SimpleNamespace(command=command, timeout=timeout, input=input))
        out, status, path = io.StringIO(), 0, list(sys.path)
        try:
            with contextlib.redirect_stdout(out):
                exec(compile(input, "<remote>", "exec"), {"__name__": "remote"})
        except SystemExit as stop:
            status = stop.code
        finally:
            sys.path[:] = path
        return subprocess.CompletedProcess(command, status, out.getvalue(), "")


class ScriptedAdapter:
    def __init__(self, stdout="", returncode=0, error=None):
        self.stdout, self.returncode, self.error = stdout, returncode, error

    def command(self, command, timeout=90, input=None):
        if self.error:
            raise self.error
        return subprocess.CompletedProcess(command, self.returncode, self.stdout, "SECRET-ACCESS /home/x/.secrets")


# --- credential directory checks ----------------------------------------------------------


def test_valid_oauth_material_is_returned_without_leaking(home):
    mode, info = core.credential_material()
    assert mode == "oauth" and info["refresh_token"] == "SECRET-REFRESH"


def test_client_secret_fills_missing_oauth_fields(home):
    write_private(home.secrets / "token.json", {"refresh_token": "SECRET-REFRESH"})
    write_private(home.secrets / "client_secret.json", {"installed": {"client_id": "cid", "client_secret": "SECRET-CLIENT",
                                                                      "token_uri": "https://example.invalid/token"}})
    mode, info = core.credential_material()
    assert (mode, info["client_id"]) == ("oauth", "cid")


def test_service_account_alone_selects_service_account(home):
    (home.secrets / "client_secret.json").unlink()
    (home.secrets / "token.json").unlink()
    write_private(home.secrets / "service-account.json", {"private_key": "SECRET-KEY", "client_email": "a@b.invalid"})
    assert core.credential_material()[0] == "service_account"


def test_two_credential_kinds_fail_closed(home):
    write_private(home.secrets / "service-account.json", {"private_key": "SECRET-KEY"})
    with pytest.raises(drive.DriveTransferError) as caught:
        core.credential_material()
    assert caught.value.code == "credentials" and not caught.value.retryable
    clean(caught.value, home)


@pytest.mark.parametrize("target,mode", [(".secrets", 0o755), ("clouds", 0o750), ("gdrive", 0o770), ("gdrive", 0o500), ("gdrive", 0o701)])
def test_directories_must_be_exactly_0700(home, target, mode):
    path = {".secrets": home.root / ".secrets", "clouds": home.root / ".secrets" / "clouds", "gdrive": home.secrets}[target]
    path.chmod(mode)
    try:
        with pytest.raises(drive.DriveTransferError) as caught:
            core.credential_material()
    finally:
        path.chmod(0o700)
    assert caught.value.code == "credentials"
    clean(caught.value, home)


@pytest.mark.parametrize("mode", [0o640, 0o644, 0o400, 0o660, 0o700, 0o602])
def test_files_must_be_exactly_0600(home, mode):
    (home.secrets / "token.json").chmod(mode)
    with pytest.raises(drive.DriveTransferError) as caught:
        core.credential_material()
    assert caught.value.code == "credentials"
    clean(caught.value, home)


def test_symlinked_directory_is_rejected(home, tmp_path):
    real = tmp_path / "elsewhere"
    real.mkdir(mode=0o700)
    (real / "gdrive").mkdir(mode=0o700)
    write_private(real / "gdrive" / "token.json", {"refresh_token": "r", "client_id": "c", "client_secret": "s"})
    moved = home.root / ".secrets" / "clouds"
    moved.rename(tmp_path / "old-clouds")
    moved.symlink_to(real)
    with pytest.raises(drive.DriveTransferError) as caught:
        core.credential_material()
    assert caught.value.code == "credentials"
    clean(caught.value, home)


def test_symlinked_file_is_rejected(home, tmp_path):
    real = tmp_path / "real-token.json"
    write_private(real, {"refresh_token": "r", "client_id": "c", "client_secret": "s"})
    (home.secrets / "token.json").unlink()
    (home.secrets / "token.json").symlink_to(real)
    with pytest.raises(drive.DriveTransferError) as caught:
        core.credential_material()
    assert caught.value.code == "credentials"
    clean(caught.value, home)


def test_hard_linked_file_is_rejected(home, tmp_path):
    os.link(home.secrets / "token.json", tmp_path / "second-name")
    with pytest.raises(drive.DriveTransferError) as caught:
        core.credential_material()
    assert caught.value.code == "credentials"


def test_fifo_in_place_of_a_file_is_rejected(home):
    (home.secrets / "token.json").unlink()
    os.mkfifo(home.secrets / "token.json", 0o600)
    with pytest.raises(drive.DriveTransferError) as caught:
        core.credential_material()
    assert caught.value.code == "credentials"


def test_foreign_owner_is_rejected(home, monkeypatch):
    monkeypatch.setattr(core, "_uid", lambda: os.geteuid() + 1)
    monkeypatch.setattr(core.pwd, "getpwuid", lambda uid: SimpleNamespace(pw_dir=str(home.root)))
    with pytest.raises(drive.DriveTransferError) as caught:
        core.credential_material()
    assert caught.value.code == "credentials"


def test_home_open_to_group_writes_is_rejected(home):
    home.root.chmod(0o775)
    try:
        with pytest.raises(drive.DriveTransferError) as caught:
            core.credential_material()
    finally:
        home.root.chmod(0o700)
    assert caught.value.code == "credentials"


@pytest.mark.parametrize("content", ["not json", "[1, 2]", '"text"'])
def test_malformed_credential_json_is_rejected_without_echo(home, content):
    (home.secrets / "token.json").write_text(content)
    with pytest.raises(drive.DriveTransferError) as caught:
        core.credential_material()
    assert caught.value.code == "credentials"
    clean(caught.value, home)


def test_missing_directory_or_files_fail_closed(home):
    (home.secrets / "token.json").unlink()
    with pytest.raises(drive.DriveTransferError) as caught:
        core.credential_material()
    assert caught.value.code == "credentials"
    (home.secrets / "client_secret.json").unlink()
    home.secrets.rmdir()
    with pytest.raises(drive.DriveTransferError) as caught:
        core.credential_material()
    assert caught.value.code == "credentials"


def test_incomplete_oauth_is_rejected(home):
    write_private(home.secrets / "token.json", {"token": "SECRET-ACCESS"})
    with pytest.raises(drive.DriveTransferError) as caught:
        core.credential_material()
    clean(caught.value, home)


def test_unsafe_credentials_stop_an_upload_before_any_drive_call(home, state, source):
    (home.secrets / "token.json").chmod(0o644)
    path, sha, size = make_file(source, b"data")
    with pytest.raises(drive.DriveTransferError) as caught:
        drive.upload(None, FOLDER, "file-BBBBBBBBBB", str(path), "r.bin", sha, size)
    assert caught.value.code == "credentials" and state.calls == []
    clean(caught.value, home)


# --- source validation --------------------------------------------------------------------


def test_relative_dotted_and_credential_paths_are_rejected(home, state, source):
    path, sha, size = make_file(source, b"data")
    for bad in ("relative.bin", str(source) + "/../archive/result.bin", str(source) + "//result.bin", "/",
                str(home.secrets / "token.json")):
        with pytest.raises(drive.DriveTransferError) as caught:
            drive.upload(None, FOLDER, "file-BBBBBBBBBB", bad, "r.bin", sha, size)
        assert caught.value.code == "input"
    assert state.calls == []


def test_symlinked_file_and_symlinked_directory_are_rejected(home, state, source, tmp_path):
    path, sha, size = make_file(source, b"data")
    link = source / "link.bin"
    link.symlink_to(path)
    folder_link = tmp_path / "folder-link"
    folder_link.symlink_to(source)
    for bad in (link, folder_link / "result.bin"):
        with pytest.raises(drive.DriveTransferError) as caught:
            drive.upload(None, FOLDER, "file-BBBBBBBBBB", str(bad), "r.bin", sha, size)
        assert caught.value.code == "input"
    assert state.calls == []


def test_directory_fifo_and_missing_file_are_rejected(home, state, source):
    os.mkfifo(source / "pipe")
    _, sha, size = make_file(source, b"data")
    for bad in (source, source / "pipe", source / "missing"):
        with pytest.raises(drive.DriveTransferError) as caught:
            drive.upload(None, FOLDER, "file-BBBBBBBBBB", str(bad), "r.bin", sha, size)
        assert caught.value.code == "input"
    assert state.calls == []


def test_size_and_digest_mismatch_fail_before_credentials_or_drive(home, state, source):
    path, sha, size = make_file(source, b"data")
    (home.secrets / "token.json").chmod(0o644)  # would fail if credentials were read first
    with pytest.raises(drive.DriveTransferError) as caught:
        drive.upload(None, FOLDER, "file-BBBBBBBBBB", str(path), "r.bin", sha, size + 1)
    assert (caught.value.code, caught.value.retryable) == ("verification", False)
    with pytest.raises(drive.DriveTransferError) as caught:
        drive.upload(None, FOLDER, "file-BBBBBBBBBB", str(path), "r.bin", "0" * 64, size)
    assert caught.value.code == "verification" and state.calls == []


@pytest.mark.parametrize("field,value", [("folder_id", "short"), ("file_id", "bad id with spaces"), ("sha256", "ABC"),
                                          ("size_bytes", -1), ("size_bytes", True), ("name", "a/b"), ("name", ""), ("name", "..")])
def test_bad_arguments_are_rejected(home, state, source, field, value):
    path, sha, size = make_file(source, b"data")
    args = {"folder_id": FOLDER, "file_id": "file-BBBBBBBBBB", "path": str(path), "name": "r.bin", "sha256": sha, "size_bytes": size}
    args[field] = value
    with pytest.raises(drive.DriveTransferError) as caught:
        drive.upload(None, **args)
    assert caught.value.code == "input" and state.calls == []


# --- local route: Drive semantics ---------------------------------------------------------


def test_generate_id_uses_drive_pre_generated_ids(home, state):
    value = drive.generate_id(None)
    assert value == "generated-0000000001" and state.calls == ["generateIds"]


def test_upload_streams_chunks_and_verifies_by_id_parent_size_and_digest(home, state, source, monkeypatch):
    monkeypatch.setattr(core, "CHUNK", 256 * 1024)
    monkeypatch.setattr(core, "BLOCK", 64 * 1024)
    data = os.urandom(1024 * 1024 + 17)
    path, sha, size = make_file(source, data)
    drive.upload(None, FOLDER, "file-BBBBBBBBBB", str(path), "result.bin", sha, size)
    stored = state.objects["file-BBBBBBBBBB"]
    assert stored["content"] == data and stored["parents"] == [FOLDER] and stored["name"] == "result.bin"
    assert len(state.chunk_sizes) == 5 and max(state.chunk_sizes) == 256 * 1024
    drive.verify(None, FOLDER, "file-BBBBBBBBBB", sha, size)


def test_empty_file_uploads_without_a_resumable_session(home, state, source):
    path, sha, size = make_file(source, b"")
    drive.upload(None, FOLDER, "file-BBBBBBBBBB", str(path), "empty.bin", sha, size)
    assert "create-simple" in state.calls and state.objects["file-BBBBBBBBBB"]["content"] == b""


def test_retry_after_success_does_not_upload_again(home, state, source):
    path, sha, size = make_file(source, b"payload")
    for _ in range(2):
        drive.upload(None, FOLDER, "file-BBBBBBBBBB", str(path), "r.bin", sha, size)
    assert state.commits == 1


def test_interrupted_upload_leaves_nothing_and_a_retry_completes_once(home, state, source, monkeypatch):
    monkeypatch.setattr(core, "CHUNK", 256 * 1024)
    path, sha, size = make_file(source, os.urandom(800 * 1024))
    state.fail_during_upload_after = 1
    with pytest.raises(drive.DriveTransferError) as caught:
        drive.upload(None, FOLDER, "file-BBBBBBBBBB", str(path), "r.bin", sha, size)
    assert (caught.value.code, caught.value.retryable) == ("transient", True)
    assert "file-BBBBBBBBBB" not in state.objects
    state.fail_during_upload_after = None
    drive.upload(None, FOLDER, "file-BBBBBBBBBB", str(path), "r.bin", sha, size)
    assert state.commits == 1


def test_lost_reply_after_commit_is_adopted_by_retry_without_a_second_create(home, state, source):
    path, sha, size = make_file(source, b"payload")
    state.lose_response = True
    with pytest.raises(drive.DriveTransferError) as caught:
        drive.upload(None, FOLDER, "file-BBBBBBBBBB", str(path), "r.bin", sha, size)
    assert caught.value.retryable
    state.lose_response = False
    before = state.calls.count("create-chunk")
    drive.upload(None, FOLDER, "file-BBBBBBBBBB", str(path), "r.bin", sha, size)
    assert state.calls.count("create-chunk") == before and state.commits == 1


def test_conflict_409_from_a_racing_attempt_is_accepted_when_content_matches(home, state, source):
    path, sha, size = make_file(source, b"payload")
    state.preexisting_on_create = {"name": "r.bin", "mimeType": "application/octet-stream", "parents": [FOLDER],
                                   "content": b"payload", "trashed": False}
    drive.upload(None, FOLDER, "file-BBBBBBBBBB", str(path), "r.bin", sha, size)
    assert state.commits == 0


def test_conflict_409_with_different_content_is_rejected(home, state, source):
    path, sha, size = make_file(source, b"payload")
    state.preexisting_on_create = {"name": "r.bin", "mimeType": "application/octet-stream", "parents": [FOLDER],
                                   "content": b"other!!", "trashed": False}
    with pytest.raises(drive.DriveTransferError) as caught:
        drive.upload(None, FOLDER, "file-BBBBBBBBBB", str(path), "r.bin", sha, size)
    assert (caught.value.code, caught.value.retryable) == ("conflict", False)


@pytest.mark.parametrize("change", [
    {"content": b"differ!"}, {"content": b"short"}, {"parents": ["other-parent-0"]}, {"trashed": True}, {"name": "other.bin"},
    {"mimeType": "application/vnd.google-apps.document"}, {"parents": [FOLDER, "other-parent-0"]},
])
def test_existing_file_that_does_not_match_is_a_conflict_and_is_never_replaced(home, state, source, change):
    path, sha, size = make_file(source, b"payload")
    state.objects["file-BBBBBBBBBB"] = {"name": "r.bin", "mimeType": "application/octet-stream", "parents": [FOLDER],
                                        "content": b"payload", "trashed": False, **change}
    with pytest.raises(drive.DriveTransferError) as caught:
        drive.upload(None, FOLDER, "file-BBBBBBBBBB", str(path), "r.bin", sha, size)
    assert (caught.value.code, caught.value.retryable) == ("conflict", False)
    assert "create-chunk" not in state.calls and state.commits == 0


def test_verify_rejects_each_difference_and_missing_files(home, state, source):
    path, sha, size = make_file(source, b"payload")
    drive.upload(None, FOLDER, "file-BBBBBBBBBB", str(path), "r.bin", sha, size)
    for args in ((FOLDER, "file-BBBBBBBBBB", "1" * 64, size), (FOLDER, "file-BBBBBBBBBB", sha, size + 1),
                 ("other-parent-0", "file-BBBBBBBBBB", sha, size)):
        with pytest.raises(drive.DriveTransferError) as caught:
            drive.verify(None, *args)
        assert caught.value.code == "conflict"
    with pytest.raises(drive.DriveTransferError) as caught:
        drive.verify(None, FOLDER, "file-MISSINGAAA", sha, size)
    assert caught.value.code == "verification"


def test_missing_drive_checksum_falls_back_to_a_streamed_download(home, state, source, monkeypatch):
    monkeypatch.setattr(core, "CHUNK", 256 * 1024)
    data = os.urandom(600 * 1024)
    path, sha, size = make_file(source, data)
    state.provide_sha = False
    drive.upload(None, FOLDER, "file-BBBBBBBBBB", str(path), "r.bin", sha, size)
    assert state.calls.count("download-chunk") == 3
    state.objects["file-BBBBBBBBBB"]["content"] = bytes(len(data))
    with pytest.raises(drive.DriveTransferError) as caught:
        drive.verify(None, FOLDER, "file-BBBBBBBBBB", sha, size)
    assert caught.value.code == "conflict"


@pytest.mark.parametrize("hashes", [True, False])
def test_restore_streams_once_and_checks_bytes_even_with_checksum(home, state, source, monkeypatch, hashes):
    path, sha, size = make_file(source, b"result")
    drive.upload(None, FOLDER, "file-BBBBBBBBBB", str(path), "r.bin", sha, size)
    path.unlink()
    state.provide_sha = hashes
    monkeypatch.setattr(core, "CHUNK", 2)
    drive.restore(FOLDER, "file-BBBBBBBBBB", sha, size, path)
    assert path.read_bytes() == b"result"
    assert state.calls.count("download-chunk") == 3
    with pytest.raises(drive.DriveTransferError):
        drive.restore(FOLDER, "file-BBBBBBBBBB", sha, size, path)
    assert path.read_bytes() == b"result"
    path.unlink()
    monkeypatch.setattr(core.Drive, "download", lambda self, file_id, sink: sink.write(b"broken"))
    with pytest.raises(drive.DriveTransferError):
        drive.restore(FOLDER, "file-BBBBBBBBBB", sha, size, path)
    assert not path.exists()


def test_restore_rejects_wrong_parent_and_missing_object(home, state, source):
    path, sha, size = make_file(source, b"result")
    drive.upload(None, FOLDER, "file-BBBBBBBBBB", str(path), "r.bin", sha, size)
    path.unlink()
    for folder, file_id in (("other-parent-0", "file-BBBBBBBBBB"), (FOLDER, "file-MISSINGAAA")):
        with pytest.raises(drive.DriveTransferError):
            drive.restore(folder, file_id, sha, size, path)
        assert not path.exists()
    assert "download-chunk" not in state.calls


def test_source_changed_during_upload_fails_closed(home, state, source):
    path, sha, size = make_file(source, b"payload")
    state.on_create = lambda: path.write_bytes(b"payload plus more")
    with pytest.raises(drive.DriveTransferError) as caught:
        drive.upload(None, FOLDER, "file-BBBBBBBBBB", str(path), "r.bin", sha, size)
    assert caught.value.code == "verification"


def test_folder_must_exist_be_a_folder_and_accept_files(home, state, source):
    path, sha, size = make_file(source, b"payload")
    state.objects["not-folder-AAAA"] = {"name": "f", "mimeType": "text/plain", "parents": ["root"], "content": b"", "trashed": False}
    for folder, code in (("missing-folder-0", "denied"), ("not-folder-AAAA", "conflict")):
        with pytest.raises(drive.DriveTransferError) as caught:
            drive.upload(None, folder, "file-BBBBBBBBBB", str(path), "r.bin", sha, size)
        assert caught.value.code == code
    state.can_add = False
    with pytest.raises(drive.DriveTransferError) as caught:
        drive.upload(None, FOLDER, "file-BBBBBBBBBB", str(path), "r.bin", sha, size)
    assert caught.value.code == "denied" and state.commits == 0


@pytest.mark.parametrize("failure,code,retryable", [
    (FakeHttpError(503), "transient", True), (FakeHttpError(429), "transient", True),
    (FakeHttpError(403, "rateLimitExceeded"), "transient", True), (FakeHttpError(403, "storageQuotaExceeded"), "denied", False),
    (FakeHttpError(401), "credentials", False), (FakeRefreshError("SECRET-REFRESH"), "credentials", False),
    (TimeoutError("SECRET-ACCESS"), "transient", True), (ValueError("SECRET-ACCESS /home/x"), "internal", False),
])
def test_library_failures_map_to_fixed_codes_without_library_text(home, state, source, failure, code, retryable):
    path, sha, size = make_file(source, b"payload")
    state.fail_with = failure
    with pytest.raises(drive.DriveTransferError) as caught:
        drive.upload(None, FOLDER, "file-BBBBBBBBBB", str(path), "r.bin", sha, size)
    assert (caught.value.code, caught.value.retryable) == (code, retryable)
    clean(caught.value, home)
    assert caught.value.__context__ is None and caught.value.__cause__ is None


def test_missing_google_libraries_report_unavailable(home, state, source, monkeypatch):
    path, sha, size = make_file(source, b"payload")
    monkeypatch.setitem(sys.modules, "googleapiclient.discovery", None)
    with pytest.raises(drive.DriveTransferError) as caught:
        drive.upload(None, FOLDER, "file-BBBBBBBBBB", str(path), "r.bin", sha, size)
    assert (caught.value.code, caught.value.retryable) == ("unavailable", False)


def test_service_account_uses_the_drive_scope(home, state, monkeypatch):
    (home.secrets / "client_secret.json").unlink()
    (home.secrets / "token.json").unlink()
    write_private(home.secrets / "service-account.json", {"private_key": "SECRET-KEY"})
    seen = []
    monkeypatch.setattr(sys.modules["google.oauth2.service_account"].Credentials, "from_service_account_info",
                        lambda info, scopes: seen.append(scopes) or SimpleNamespace(kind="service_account"))
    drive.generate_id(None)
    assert seen == [[core.SCOPES[0]]]


# --- route B: the same module, run through an adapter -------------------------------------


def test_remote_route_runs_isolated_python_with_no_secret_in_command_or_input(home, state, source):
    adapter = RemoteAdapter()
    path, sha, size = make_file(source, b"payload")
    file_id = drive.generate_id(adapter)
    drive.upload(adapter, FOLDER, file_id, str(path), "r.bin", sha, size)
    drive.verify(adapter, FOLDER, file_id, sha, size)
    assert state.objects[file_id]["content"] == b"payload"
    assert len(adapter.calls) == 3
    for call in adapter.calls:
        assert call.command == "umask 077; cd / && exec python3 -I -B -"
        assert call.timeout >= 60
        request = call.input.splitlines()[-1]
        for secret in SECRET_VALUES + (".secrets", "token.json", "client_secret", "service-account", str(home.root)):
            assert secret not in call.command and secret not in request
        for secret in SECRET_VALUES + (str(home.root),):
            assert secret not in call.input
        assert "isolate_import_path()" in call.input.splitlines()[-2]
    assert str(path) in adapter.calls[1].input


def test_local_route_never_touches_an_adapter_and_remote_route_never_runs_locally(home, state, source, monkeypatch):
    path, sha, size = make_file(source, b"payload")
    drive.upload(None, FOLDER, "file-LOCALAAAAA", str(path), "r.bin", sha, size)
    adapter = RemoteAdapter()
    monkeypatch.setattr(core, "execute", lambda *a, **k: pytest.fail("route B must not run the core in the controller"))
    drive.verify(adapter, FOLDER, "file-LOCALAAAAA", sha, size)
    assert len(adapter.calls) == 1


def test_remote_errors_cross_the_boundary_as_fixed_codes(home, state, source):
    adapter = RemoteAdapter()
    path, sha, size = make_file(source, b"payload")
    state.objects["file-BBBBBBBBBB"] = {"name": "r.bin", "mimeType": "application/octet-stream", "parents": [FOLDER],
                                        "content": b"differ!", "trashed": False}
    with pytest.raises(drive.DriveTransferError) as caught:
        drive.upload(adapter, FOLDER, "file-BBBBBBBBBB", str(path), "r.bin", sha, size)
    assert (caught.value.code, caught.value.retryable) == ("conflict", False)
    (home.secrets / "token.json").chmod(0o644)
    with pytest.raises(drive.DriveTransferError) as caught:
        drive.verify(adapter, FOLDER, "file-BBBBBBBBBB", sha, size)
    assert caught.value.code == "credentials"
    clean(caught.value, home)


def test_remote_transient_failure_is_retryable_and_leaves_no_file(home, state, source):
    adapter = RemoteAdapter()
    path, sha, size = make_file(source, b"payload")
    state.fail_during_upload_after = 0
    with pytest.raises(drive.DriveTransferError) as caught:
        drive.upload(adapter, FOLDER, "file-BBBBBBBBBB", str(path), "r.bin", sha, size)
    assert caught.value.retryable and "file-BBBBBBBBBB" not in state.objects
    state.fail_during_upload_after = None
    drive.upload(adapter, FOLDER, "file-BBBBBBBBBB", str(path), "r.bin", sha, size)
    assert state.commits == 1


def test_transport_failures_never_forward_stderr(home):
    sha = "a" * 64
    cases = [(ScriptedAdapter(error=subprocess.TimeoutExpired("x", 1)), "transient", True),
             (ScriptedAdapter(error=OSError("SECRET-ACCESS")), "transient", True),
             (ScriptedAdapter(returncode=255), "transient", True),
             (ScriptedAdapter(returncode=127), "unavailable", False),
             (ScriptedAdapter(stdout="{not json\n", returncode=0), "transient", True)]
    for adapter, code, retryable in cases:
        with pytest.raises(drive.DriveTransferError) as caught:
            drive.verify(adapter, FOLDER, "file-BBBBBBBBBB", sha, 1)
        assert (caught.value.code, caught.value.retryable) == (code, retryable)
        clean(caught.value)


def test_remote_reply_is_untrusted(home):
    sha = "a" * 64

    def run(reply, noise=""):
        return drive.verify(ScriptedAdapter(stdout=noise + json.dumps(reply) + "\n"), FOLDER, "file-BBBBBBBBBB", sha, 1)

    run({"ok": True, "verified": True, "id": "file-BBBBBBBBBB"}, noise="warning line\n")
    for reply in ({"ok": True}, {"ok": True, "verified": True, "id": "file-OTHERAAAAA"}, {"ok": True, "verified": "yes", "id": "file-BBBBBBBBBB"}):
        with pytest.raises(drive.DriveTransferError) as caught:
            run(reply)
        assert caught.value.code == "verification"
    with pytest.raises(drive.DriveTransferError) as caught:
        run({"ok": False, "code": "bogus", "message": "SECRET-ACCESS\nline", "retryable": True})
    assert (caught.value.code, caught.value.retryable) == ("internal", False)
    clean(caught.value)
    with pytest.raises(drive.DriveTransferError) as caught:
        run({"ok": False, "code": "conflict", "message": "the Drive file id belongs to a different object", "retryable": True})
    assert (caught.value.code, caught.value.retryable) == ("conflict", False)


def test_timeouts_grow_with_size_and_are_capped(home):
    adapter = RemoteAdapter()
    sha = "a" * 64
    for size in (1, 10 * 1024 ** 4):
        with pytest.raises(drive.DriveTransferError):
            drive.verify(adapter, FOLDER, "file-BBBBBBBBBB", sha, size)
    small, large = (call.timeout for call in adapter.calls)
    assert small < large <= drive.TIMEOUT_CAP


# --- the remote program itself ------------------------------------------------------------


def test_remote_program_is_standalone_and_compatible_with_python_3_8():
    with open(core.__file__, encoding="utf-8") as handle:
        source = core_source = handle.read()
    ast.parse(source, feature_version=(3, 8))
    tree = ast.parse(source)
    imported = {alias.name.split(".")[0] for node in ast.walk(tree) if isinstance(node, ast.Import) for alias in node.names}
    imported |= {node.module.split(".")[0] for node in ast.walk(tree) if isinstance(node, ast.ImportFrom) and node.module}
    assert "controller" not in imported and "lib" not in imported
    top_level = {alias.name for node in tree.body if isinstance(node, ast.Import) for alias in node.names}
    assert not top_level & {"httplib2", "googleapiclient", "google", "google_auth_httplib2"}  # Google imports stay lazy
    assert core_source.startswith('"""') and "from __future__ import annotations" in core_source
    assert "os.environ" not in source and "getenv" not in source and "print(" not in source and "logging" not in source


def test_program_embeds_the_request_as_one_literal_and_ends_with_the_entry_call():
    program = drive._program("verify", {"file_id": "x'; import os; os.system('id') #"})
    ast.parse(program)
    assert program.rstrip().splitlines()[-1].startswith("raise SystemExit(run_request(")
    namespace = {}
    tail = program.rstrip().splitlines()[-1]
    assert ast.literal_eval(tail[len("raise SystemExit(run_request("):-2])  # a plain string literal
    assert isinstance(namespace, dict)


def test_no_credential_value_reaches_the_environment_or_stdout(home, state, source, capsys):
    path, sha, size = make_file(source, b"payload")
    drive.upload(RemoteAdapter(), FOLDER, "file-BBBBBBBBBB", str(path), "r.bin", sha, size)
    drive.upload(None, FOLDER, "file-CCCCCCCCCC", str(path), "r2.bin", sha, size)
    seen = capsys.readouterr()
    assert not any(secret in seen.out + seen.err for secret in SECRET_VALUES)
    assert not any(secret in value for secret in SECRET_VALUES for value in os.environ.values())


def test_credential_home_parent_alias_is_rejected(home, tmp_path, monkeypatch):
    alias = tmp_path / "alias"
    alias.symlink_to(home.root)
    monkeypatch.setattr(core.pwd, "getpwuid", lambda uid: SimpleNamespace(pw_dir=str(alias)))
    with pytest.raises(drive.DriveTransferError) as caught:
        core.credential_material()
    assert caught.value.code == "credentials"


def test_oauth_requires_matching_private_client(home):
    write_private(home.secrets / "client_secret.json", {"installed": {"client_id": "other", "client_secret": "x"}})
    with pytest.raises(drive.DriveTransferError):
        core.credential_material()
    (home.secrets / "client_secret.json").unlink()
    with pytest.raises(drive.DriveTransferError):
        core.credential_material()
