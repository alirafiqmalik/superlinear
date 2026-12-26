"""Cluster access: how the controller reaches the login node.

One SSH alias and identity, the agent that holds the unlocked key, a bounded
remote command, and file transfer. Two transports share one shape: `Ssh`
(OpenSSH and rsync) and `LocalShell` (this machine's bash and rsync, for
tests). `_login_options` limits every command to a cluster with a manual login.
`_connection_options` lets the Slurm protocol share one connection.
"""

from __future__ import annotations

import os
import re
import shlex
import subprocess
import tempfile
import threading
import time
from contextlib import contextmanager
from pathlib import Path
from typing import Sequence

from controller.campaign_contract import Unavailable

SSH_OPTIONS = ("-o", "BatchMode=yes", "-o", "ConnectTimeout=10", "-o", "ServerAliveInterval=15", "-o", "ServerAliveCountMax=3")
_CONNECT_OPTIONS = SSH_OPTIONS[:4]
# Some clusters need a person at each login. ssh uses the login that this person opened, which the alias names
# with ControlPath. Without an open login, ssh runs this ProxyCommand in place of a connection. ControlPersist=no
# keeps the message: ssh hides it when the alias sets ControlPersist.
_OPEN_LOGIN_ONLY = ("-o", "ControlMaster=no", "-o", "ControlPersist=no", "-o",
                    'ProxyCommand=echo "The SSH login to %n is closed. Run this command in a terminal: ssh %n" >&2')
SHARED_IDLE_S = 600
SHARED_DIRECTORY_MAX = 39  # ssh adds up to 68 characters, and a socket path has at most 107
PROBE_WAIT_S = 15
TRANSFER_WAIT_S = 300


def transfer_timeout(size_bytes):
    return min(7 * 86400, TRANSFER_WAIT_S + (size_bytes + 1048575) // 1048576)


_tracking = threading.local()


@contextmanager
def tracked(report):
    """Inside this block, each command and transfer of this thread starts in its own process
    group, and report(pid, start) gets the group id and the kernel start time as soon as the
    command starts. A command that raises or times out has its whole group killed and reaped
    before the exception leaves. The staging claim uses this to stop an upload's local
    writers that a crash left behind."""
    previous = getattr(_tracking, "report", None)
    _tracking.report = report
    try:
        yield
    finally:
        _tracking.report = previous


def process_start(pid):
    """The kernel start time of a live process (field 22 of /proc/<pid>/stat), else None."""
    try:
        text = Path(f"/proc/{pid}/stat").read_text()
    except OSError:
        return None
    fields = text[text.rindex(")") + 2:].split()
    return None if fields[0] == "Z" else int(fields[19])


def _group_alive(pid, start):
    """A process of the group that pid led when it started at start remains. While any member
    remains, the kernel does not give the number to a new process, so a live process with
    this pid and another start time means the group is gone."""
    current = process_start(pid)
    if current is not None:
        return current == start
    try:
        os.killpg(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def stop_group(pid, start, *, grace=5.0):
    """Stop the process group that pid leads (see _group_alive) and wait for it. Returns True
    when no process of it remains."""
    import signal
    for signum in (signal.SIGTERM, signal.SIGKILL):
        if not _group_alive(pid, start):
            return True
        try:
            os.killpg(pid, signum)
        except ProcessLookupError:
            return True
        except PermissionError:
            return False
        deadline = time.monotonic() + grace
        while time.monotonic() < deadline and _group_alive(pid, start):
            time.sleep(0.05)
    return not _group_alive(pid, start)


def _tracked_run(argv, report, *, input=None, stdin=None, timeout=None, env=None):
    if isinstance(input, str):
        stdin = subprocess.PIPE
    process = subprocess.Popen(argv, stdin=stdin, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                               text=True, env=env, start_new_session=True)
    try:
        report(process.pid, process_start(process.pid))
        stdout, stderr = process.communicate(input if isinstance(input, str) else None, timeout=timeout)
    except BaseException:
        import signal
        try:
            os.killpg(process.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        process.wait()
        raise
    return subprocess.CompletedProcess(argv, process.returncode, stdout, stderr)


def _run_command(argv, *, input, timeout, env):
    report = getattr(_tracking, "report", None)
    stdin = {"input": input} if isinstance(input, str) else {"stdin": input}
    if report is not None:
        return _tracked_run(argv, report, timeout=timeout, env=env, **stdin)
    return subprocess.run(argv, capture_output=True, text=True, timeout=timeout, env=env, **stdin)


def _run_transfer(argv, *, timeout, env):
    report = getattr(_tracking, "report", None)
    if report is not None:
        return _tracked_run(argv, report, timeout=timeout, env=env)
    return subprocess.run(argv, capture_output=True, text=True, timeout=timeout, env=env)


def _login_options(host: str, manual=None) -> tuple[str, ...]:
    """The limit on logins to this host. Every command that the controller runs uses these options. A host that
    no settings name any more, such as a removed cluster, follows `manual`: the frozen setting of its campaign."""
    from controller import campaigns, clusters
    if host not in clusters.names():
        return _OPEN_LOGIN_ONLY if manual else ()
    with clusters.lane(clusters.find(host)):
        return _OPEN_LOGIN_ONLY if campaigns.settings()["manual_login"] else ()


class LoginClosed(Unavailable):
    """A command did not run, because the manual login of its cluster is closed. It costs no attempt."""

    def __init__(self, host):
        super().__init__(closed_message(host))


_closed_hosts = set()


def closed_message(host):
    return f"The SSH login to {host} is closed. Run: ssh {host}"


def known_closed(host) -> bool:
    """What the last login check or command found for this host. It starts no process."""
    return host in _closed_hosts


# The exit codes of a failed connection: ssh uses 255, and rsync 12 or 255 when its ssh ends.
_COMMAND_LOST, _SCRIPT_LOST, _TRANSFER_LOST = (255,), (124, 255), (12, 255)


_pass = threading.local()


@contextmanager
def one_pass():
    """One pass of a loop. After the first closed login in it, each later remote call for that host refuses at
    once, without a process."""
    previous = getattr(_pass, "refused", None)
    previous_checks = getattr(_pass, "login_checks", None)
    _pass.refused = set()
    _pass.login_checks = {}
    try:
        yield
    finally:
        _pass.refused = previous
        _pass.login_checks = previous_checks


def require_login(host, manual=None):
    """Check access before local work that requires a remote command to finish."""
    refused = getattr(_pass, "refused", None)
    if refused is not None and host in refused:
        raise LoginClosed(host)
    checks = getattr(_pass, "login_checks", None)
    key = host, manual
    if checks is None or key not in checks:
        if manual and _laneless(host):
            closed = True
        else:
            closed = _manual(host, manual) and _closed_now(host)
            if closed and refused is not None:
                refused.add(host)
        if checks is not None:
            checks[key] = closed
    else:
        closed = checks[key]
    if closed:
        raise LoginClosed(host)


def _checked(run, host, manual, lost=_COMMAND_LOST):
    """Raise LoginClosed at once for a campaign without a lane (clusters.laneless) and for a host that refused
    in this pass (one_pass). Else run the command."""
    refused = getattr(_pass, "refused", None)
    if refused is not None and host in refused or manual and _laneless(host):
        raise LoginClosed(host)
    try:
        return _result(run, host, manual, lost)
    except LoginClosed:
        if refused is not None:
            refused.add(host)
        raise


def _laneless(host):
    """No configured cluster has this name. The first settings of a cluster run in its lane before they are saved."""
    from controller import clusters
    return host != clusters.current() and host not in clusters.names()


def _result(run, host, manual, lost):
    """Raise LoginClosed when the connection failed or did not end in time, and the manual login of the host is
    closed: before the command (the ProxyCommand) or during it (the login expired). A command that failed by
    itself keeps its result, and a timeout at an open login stays a timeout."""
    try:
        result = run()
    except subprocess.TimeoutExpired:
        if _manual(host, manual) and _closed_now(host):
            raise LoginClosed(host) from None
        raise
    if result.returncode not in lost:
        _closed_hosts.discard(host)
    elif _manual(host, manual) and _closed_now(host):
        raise LoginClosed(host)
    return result


def _manual(host, manual):
    from controller import campaigns, clusters
    if host not in clusters.names():
        return bool(manual)
    with clusters.lane(clusters.find(host)):
        return campaigns.settings()["manual_login"]


def _closed_now(host) -> bool:
    """Ask the local ssh process if the login to host is open. It starts no connection."""
    try:
        closed = subprocess.run(["ssh", "-O", "check", host], capture_output=True, timeout=5).returncode != 0
    except (OSError, subprocess.TimeoutExpired):
        closed = True
    (_closed_hosts.add if closed else _closed_hosts.discard)(host)
    return closed


def login_closed() -> bool:
    """True when this thread's cluster needs a person at each login, and no login is open. The lane then waits,
    so the closed login uses up no attempt."""
    from controller import campaigns
    live = campaigns.settings()
    return live["manual_login"] and _closed_now(live["ssh_host"])


def _connection_options(host: str, manual=None) -> tuple[str, ...]:
    """One connection for all commands and transfers: the first one opens it, and it ends after
    SHARED_IDLE_S without use. ssh fails when it cannot create the socket, so without a usable
    runtime directory each command opens its own connection."""
    directory = os.environ.get("XDG_RUNTIME_DIR", "")
    shareable = len(directory) <= SHARED_DIRECTORY_MAX and os.access(directory, os.W_OK)
    shared = ("-o", "ControlMaster=auto", "-o", f"ControlPath={directory}/unity-hpc-%C", "-o", f"ControlPersist={SHARED_IDLE_S}")
    return _login_options(host, manual) or (shared if shareable else ())


def _ssh_words(identity: str, options=SSH_OPTIONS, *, identity_first: bool = True) -> list[str]:
    """`ssh`, the pinned identity, and the options; the host and command follow."""
    pinned = ["-i", identity] if identity else []
    return ["ssh", *pinned, *options] if identity_first else ["ssh", *options, *pinned]


def _rsync_words(include: Sequence[str]) -> list[str]:
    filters: list[str] = []
    if include:
        for pattern in include:
            filters.extend(["--include", pattern])
        filters.extend(["--exclude", "*"])
    return ["rsync", "-a", "--safe-links", "--protect-args", *filters]


def ssh_argv(host, identity="") -> list[str]:
    return [*_ssh_words(clean_ssh_identity(identity), ()), clean_ssh_host(host)]


def rsync_rsh(host: str, identity: str) -> str:
    """The `ssh` command that the telemetry pull's rsync and remote prune use."""
    ident = clean_ssh_identity(identity)
    return shlex.join(_ssh_words(str(Path(ident).expanduser()) if ident else "", (*SSH_OPTIONS, *_login_options(host))))


_HOST_OK = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]*$")
_restore_lock = threading.Lock()
_last_restore_attempt: dict[str, float] = {}
_RESTORE_RETRY_S = 30


def clean_ssh_host(value) -> str:
    """An SSH config alias such as `unity`. Empty becomes the default."""
    text = str(value or "").strip()
    if not text:
        return "unity"
    if len(text) > 64 or not _HOST_OK.fullmatch(text):
        raise ValueError("ssh_host must be an SSH config alias")
    return text


def clean_ssh_identity(value) -> str:
    """A path to an identity file, or empty to use the SSH config as written."""
    text = str(value or "").strip()
    if not text:
        return ""
    if any(ch in text for ch in "\n\r\t\0"):
        raise ValueError("ssh_identity must be one line")
    if len(text) > 512:
        raise ValueError("ssh_identity is too long")
    return text


def ssh_command(host: str, identity: str = "") -> str:
    """The command that a person would type for the same access."""
    return " ".join(ssh_argv(host, identity))


def _ssh_config(host: str) -> tuple[str, dict[str, str]]:
    """The first existing identity file and the agent selected by the alias."""
    env = dict(os.environ)
    try:
        proc = subprocess.run(
            ["ssh", "-G", clean_ssh_host(host)],
            capture_output=True, text=True, timeout=5,
        )
    except (OSError, subprocess.TimeoutExpired):
        return "", env
    key = ""
    agent_seen = False
    for line in proc.stdout.splitlines():
        if not key and line.lower().startswith("identityfile "):
            path = str(Path(line.split(" ", 1)[1].strip()).expanduser())
            if Path(path).is_file():
                key = path
        if not agent_seen and line.lower().startswith("identityagent "):
            agent_seen = True
            socket = line.split(" ", 1)[1].strip()
            if socket.startswith("/") or socket.startswith("~/"):
                env["SSH_AUTH_SOCK"] = str(Path(socket).expanduser())
    return key, env


def _first_fp(text: str) -> str:
    for part in str(text or "").split():
        if part.startswith("SHA256:"):
            return part
    return ""


def identity_status(host: str, identity: str = "") -> dict:
    """Whether the alias key is loaded. A missing load is a passphrase prompt."""
    key, env = _ssh_config(host)
    ident = clean_ssh_identity(identity)
    path = str(Path(ident).expanduser()) if ident else key
    exists = bool(path) and Path(path).is_file()
    empty = {
        "key_path": path, "unlocked": False,
        "needs_passphrase": False, "agent": False,
    }
    try:
        listed = subprocess.run(["ssh-add", "-l"], capture_output=True, text=True, env=env, timeout=5)
    except (OSError, subprocess.TimeoutExpired):
        empty["needs_passphrase"] = exists
        return empty
    agent = listed.returncode in (0, 1)
    loaded = set()
    if listed.returncode == 0:
        for line in (listed.stdout or "").splitlines():
            fp = _first_fp(line)
            if fp:
                loaded.add(fp)
    unlocked = False
    if exists and loaded:
        try:
            shown = subprocess.run(["ssh-keygen", "-l", "-f", path], capture_output=True, text=True, timeout=5)
            key_fp = _first_fp(shown.stdout or "")
            unlocked = bool(key_fp) and key_fp in loaded
        except (OSError, subprocess.TimeoutExpired):
            unlocked = False
    return {
        "key_path": path,
        "unlocked": unlocked,
        "needs_passphrase": exists and not unlocked,
        "agent": agent,
    }


def _wipe(path: str) -> None:
    try:
        size = os.path.getsize(path)
        with open(path, "r+b") as fh:
            fh.write(b"\0" * size)
            fh.flush()
            os.fsync(fh.fileno())
        os.unlink(path)
    except OSError:
        pass


def _ensure_agent(env: dict[str, str] | None = None) -> bool:
    """Reuse an agent, including an empty one; start one only if absent."""
    env = env if env is not None else os.environ
    try:
        listed = subprocess.run(
            ["ssh-add", "-l"], capture_output=True, text=True, timeout=5,
            env=env,
        )
    except (OSError, subprocess.TimeoutExpired):
        listed = None
    # ssh-add returns 1 when the agent is healthy but contains no keys.
    if listed is not None and listed.returncode in (0, 1):
        return True
    if env.get("SSH_AUTH_SOCK") and env is not os.environ:
        return False
    try:
        proc = subprocess.run(
            ["ssh-agent", "-s"], capture_output=True, text=True, timeout=5,
        )
    except (OSError, subprocess.TimeoutExpired):
        return False
    for line in (proc.stdout or "").splitlines():
        if line.startswith("SSH_AUTH_SOCK="):
            env["SSH_AUTH_SOCK"] = line.split("=", 1)[1].split(";")[0]
        elif line.startswith("SSH_AGENT_PID="):
            env["SSH_AGENT_PID"] = line.split("=", 1)[1].split(";")[0]
    if env is not os.environ:
        os.environ.update({k: env[k] for k in ("SSH_AUTH_SOCK", "SSH_AGENT_PID") if k in env})
    return bool(env.get("SSH_AUTH_SOCK"))


def _identity_fingerprint(path: str) -> str:
    try:
        proc = subprocess.run(
            ["ssh-keygen", "-l", "-f", path],
            capture_output=True, text=True, timeout=5,
        )
    except (OSError, subprocess.TimeoutExpired):
        return ""
    return _first_fp(proc.stdout) if proc.returncode == 0 else ""


def _keyring_args(fingerprint: str) -> list[str]:
    # libsecret attributes are not encrypted, so they identify only a public key.
    return ["application", "unity-hpc", "ssh-key-fingerprint", fingerprint]


def keyring_unlocked() -> bool:
    """Do not let an unattended lookup open a desktop unlock prompt."""
    try:
        proc = subprocess.run([
            "busctl", "--user", "get-property", "org.freedesktop.secrets",
            "/org/freedesktop/secrets/aliases/default",
            "org.freedesktop.Secret.Collection", "Locked",
        ], capture_output=True, text=True, timeout=3)
    except (OSError, subprocess.TimeoutExpired):
        return False
    return proc.returncode == 0 and proc.stdout.strip() == "b false"


def _keyring_lookup(fingerprint: str) -> str:
    try:
        proc = subprocess.run(
            ["secret-tool", "lookup", *_keyring_args(fingerprint)],
            capture_output=True, text=True, timeout=5,
        )
    except (OSError, subprocess.TimeoutExpired):
        return ""
    return proc.stdout.rstrip("\n") if proc.returncode == 0 else ""


def _keyring_store(fingerprint: str, passphrase: str) -> bool:
    if not keyring_unlocked():
        return False
    try:
        proc = subprocess.run(
            ["secret-tool", "store", "--label=Unity HPC SSH key",
             *_keyring_args(fingerprint)],
            input=passphrase, capture_output=True, text=True, timeout=10,
        )
    except (OSError, subprocess.TimeoutExpired):
        return False
    return proc.returncode == 0


def restore_identity(host: str, identity: str = "") -> dict:
    """Load a remembered key after an agent or controller restart."""
    with _restore_lock:
        status = identity_status(host, identity)
        if status["unlocked"]:
            return status
        path = status["key_path"]
        if not path or not Path(path).is_file() or not keyring_unlocked():
            return status
        fingerprint = _identity_fingerprint(path)
        if not fingerprint:
            return status
        now = time.monotonic()
        if now - _last_restore_attempt.get(fingerprint, float("-inf")) < _RESTORE_RETRY_S:
            return status
        _last_restore_attempt[fingerprint] = now
        phrase = _keyring_lookup(fingerprint)
        if not phrase:
            return status
        if not unlock_identity(path, phrase, host=host, remember=False).get("ok"):
            return status
        return identity_status(host, identity)


def unlock_identity(identity: str, passphrase: str, host: str = "unity",
                    remember: bool = True) -> dict:
    """Load the key into the agent. The passphrase is never returned."""
    phrase = str(passphrase or "").split("\n", 1)[0].strip("\r")
    if not phrase:
        raise ValueError("passphrase is empty")
    if "\x00" in phrase:
        raise ValueError("passphrase is invalid")
    ident = clean_ssh_identity(identity)
    if ident:
        path = str(Path(ident).expanduser())
        if not Path(path).is_file():
            return {"ok": False, "error": "identity file is missing",
                    "key_path": path, "unlocked": False}
        env = _ssh_config(host)[1]
    else:
        path, env = _ssh_config(host)
        if not path or not Path(path).is_file():
            return {"ok": False, "error": "identity file is missing",
                    "key_path": path or "", "unlocked": False}
    if not _ensure_agent(env):
        return {"ok": False, "error": "configured SSH agent is unavailable",
                "key_path": path, "unlocked": False}
    secret = None
    helper = None
    try:
        memory_dir = "/dev/shm" if Path("/dev/shm").is_dir() else None
        fd, secret = tempfile.mkstemp(prefix="unity-askpass-", dir=memory_dir)
        os.write(fd, phrase.encode())
        os.close(fd)
        os.chmod(secret, 0o600)
        fd, helper = tempfile.mkstemp(prefix="unity-askpass-sh-")
        os.write(fd, (
            b"#!/bin/sh\n"
            b"case \"$*\" in\n"
            b"  *[Bb]ad*|*try\\ again*) exit 1 ;;\n"
            b"esac\n"
            b"cat \"$UNITY_HPC_ASKPASS_FILE\"\n"
        ))
        os.close(fd)
        os.chmod(helper, 0o700)
        env["UNITY_HPC_ASKPASS_FILE"] = secret
        env["SSH_ASKPASS"] = helper
        env["SSH_ASKPASS_REQUIRE"] = "force"
        env.setdefault("DISPLAY", ":0")
        proc = subprocess.run(
            ["ssh-add", path],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            env=env,
            timeout=15,
            start_new_session=True,
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        return {"ok": False, "error": str(exc), "key_path": path,
                "unlocked": False}
    finally:
        if secret:
            _wipe(secret)
        if helper:
            try:
                os.unlink(helper)
            except OSError:
                pass
    ok = proc.returncode == 0
    out = ((proc.stdout or "") + (proc.stderr or "")).strip()
    if not ok and not out:
        out = "bad passphrase or the agent refused the key"
    remembered = False
    if ok and remember:
        fingerprint = _identity_fingerprint(path)
        remembered = bool(fingerprint) and _keyring_store(fingerprint, phrase)
        if fingerprint:
            _last_restore_attempt.pop(fingerprint, None)
    return {
        "ok": ok,
        "key_path": path,
        "unlocked": ok,
        "remembered": remembered,
        "output": out[-300:],
    }


class Ssh:
    """Production transport through one alias and identity.

    The Slurm protocol's commands and transfers put the options before `-i`
    and use the agent socket that the alias names. The Cluster session's
    scripts put `-i` first and inherit this process's environment. Both forms
    are kept so that no command line changed; reorder only after a live check.
    """

    def __init__(self, host, identity="", manual=None):
        self.host = clean_ssh_host(host)
        self.identity = clean_ssh_identity(identity)
        self.manual = manual
        self._env = None

    def _agent(self):
        if self._env is None:
            self._env = _ssh_config(self.host)[1]
        return self._env

    def _words(self):
        return _ssh_words(self.identity, (*SSH_OPTIONS, *_connection_options(self.host, self.manual)), identity_first=False)

    def run(self, command, *, timeout, input=None):
        return _checked(lambda: _run_command([*self._words(), self.host, command], input=input, timeout=timeout, env=self._agent()),
                        self.host, self.manual)

    def run_script(self, script, *, timeout):
        words = _ssh_words(self.identity, (*SSH_OPTIONS, *_login_options(self.host, self.manual)))
        return _checked(lambda: subprocess.run(["timeout", "--foreground", str(int(timeout)), *words, self.host, "bash", "-s"],
                                               input=script, capture_output=True, text=True), self.host, self.manual, _SCRIPT_LOST)

    def transfer(self, local, remote, *, pull=False, include=(), timeout=TRANSFER_WAIT_S):
        remote_spec = self.host + ":" + remote
        endpoints = [remote_spec, str(local)] if pull else [str(local), remote_spec]
        return _checked(lambda: _run_transfer([*_rsync_words(include), "-e", shlex.join(self._words()), *endpoints],
                                              timeout=timeout, env=self._agent()), self.host, self.manual, _TRANSFER_LOST)


class LocalShell:
    """Test transport: the login node is this machine (see the module docstring)."""

    def __init__(self, path=()):
        self.path = [str(p) for p in path]

    def _env(self):
        if not self.path:
            return None
        return {**os.environ, "PATH": os.pathsep.join([*self.path, os.environ.get("PATH", "")])}

    def run(self, command, *, timeout, input=None):
        return _run_command(["bash", "-c", command], input=input, timeout=timeout, env=self._env())

    def run_script(self, script, *, timeout):
        return subprocess.run(["timeout", "--foreground", str(int(timeout)), "bash", "-s"], input=script, capture_output=True, text=True, env=self._env())

    def transfer(self, local, remote, *, pull=False, include=(), timeout=TRANSFER_WAIT_S):
        endpoints = [remote, str(local)] if pull else [str(local), remote]
        return _run_transfer([*_rsync_words(include), *endpoints], timeout=timeout, env=self._env())


def check_access(host: str, identity: str = "") -> dict:
    """One `echo` on the alias, to test the saved access."""
    dest = clean_ssh_host(host)
    ident = clean_ssh_identity(identity)
    argv = [
        "timeout", "--foreground", str(PROBE_WAIT_S),
        *_ssh_words(ident, (*_CONNECT_OPTIONS, *_login_options(dest))), dest,
        "echo", "unity-ok",
    ]
    try:
        proc = subprocess.run(argv, capture_output=True, text=True)
    except OSError as exc:
        return {
            "ok": False, "command": ssh_command(dest, ident),
            "error": str(exc), "output": str(exc), "rc": -1,
        }
    out = ((proc.stdout or "") + (proc.stderr or "")).strip()
    ok = proc.returncode == 0 and "unity-ok" in (proc.stdout or "")
    return {
        "ok": ok,
        "command": ssh_command(dest, ident),
        "output": out[-500:],
        "rc": proc.returncode,
    }
