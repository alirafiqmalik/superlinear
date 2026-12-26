"""Command lines recorded before Cluster access: literals are the contract."""

import shlex
import subprocess
from pathlib import Path

import pytest

from controller import campaigns, cluster_access, cluster_session, telemetry
from controller.campaign_slurm import SlurmAdapter


O = ["-o", "BatchMode=yes", "-o", "ConnectTimeout=10", "-o", "ServerAliveInterval=15", "-o", "ServerAliveCountMax=3"]
SHARED = ["-o", "ControlMaster=auto", "-o", "ControlPath=/tmp/unity-hpc-%C", "-o", "ControlPersist=600"]
MANUAL = ["-o", "ControlMaster=no", "-o", "ControlPersist=no", "-o",
          'ProxyCommand=echo "The SSH login to %n is closed. Run this command in a terminal: ssh %n" >&2']


@pytest.fixture
def recorded(ssh_tools, monkeypatch, tmp_path, tmp_data_dir):
    ssh_tools.record("timeout", "rsync")
    ssh_tools.respond("ssh -G", {"stdout": "identityagent /tmp/rec-agent.sock\n"})
    ssh_tools.respond("ssh", {"rc": 0})
    monkeypatch.setenv("SSH_AUTH_SOCK", "/tmp/rec-inherited.sock")
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    seen = []
    real_run = subprocess.run

    def spy(argv, **kw):
        seen.append({"tool": argv[0], "timeout": kw.get("timeout"),
                     "env": "agent" if kw.get("env") is not None else "inherited",
                     "input": kw.get("input")})
        return real_run(argv, **kw)

    monkeypatch.setattr(subprocess, "run", spy)
    return ssh_tools, seen


@pytest.mark.parametrize("operation", ["collect", "close", "check", "slurm_input", "slurm_cancel", "push", "pull", "pull_env"])
@pytest.mark.parametrize("identity", ["", "~/.ssh/k x"], ids=["config-identity", "saved-identity"])
@pytest.mark.parametrize("connection", ["separate", "shared", "manual"])
def test_command_line_is_unchanged(recorded, operation, identity, connection, tmp_path, monkeypatch):
    """Only the Slurm protocol shares a connection. A manual login limits every command."""
    ssh_tools, seen = recorded
    if connection != "separate":
        monkeypatch.setenv("XDG_RUNTIME_DIR", "/tmp")
    if connection == "manual":
        campaigns.configure({"ssh_host": "alias-x", "manual_login": True})
    M = MANUAL if connection == "manual" else []
    S = M or (SHARED if connection == "shared" else [])
    P = ["-i", identity] if identity else []
    inherited = "/tmp/rec-inherited.sock"
    agent = "/tmp/rec-agent.sock"
    ssh_tools.clear()
    seen.clear()
    expected = []
    spies = []
    if operation == "collect":
        cluster_session.collect({"ssh_host": "alias-x", "ssh_identity": identity, "interval_minutes": 30, "session_name": "unity-hpc"}, "src-host:/work/x/telemetry/")
        script = cluster_session.remote_invocation("unity-hpc", "/work/x", 2700)
        expected = [(["timeout", "--foreground", "630", "ssh", *P, *O, *M, "alias-x", "bash", "-s"], script, inherited)]
        spies = [("timeout", None, "inherited", script)]
    elif operation == "close":
        cluster_session.close_session("src-host:/work/x/telemetry/", host="alias-x", identity=identity)
        script = "tmux kill-session -t unity-hpc 2>/dev/null || true\nrm -f /tmp/unity-hpc-sample.rc /tmp/unity-hpc-sample.log\n"
        expected = [(["timeout", "--foreground", "30", "ssh", *P, *O, *M, "alias-x", "bash", "-s"], script, inherited)]
        spies = [("timeout", None, "inherited", script)]
    elif operation == "check":
        cluster_access.check_access("alias-x", identity)
        expected = [(["timeout", "--foreground", "15", "ssh", *P, *O[:4], *M, "alias-x", "echo", "unity-ok"], "", inherited)]
        spies = [("timeout", None, "inherited", None)]
    elif operation == "pull_env":
        stub = tmp_path / "sync"
        stub.write_text('printf "rsh=%s\\nsrc=%s\\n" "$RSYNC_RSH" "$UNITY_TELEMETRY_SRC"\n')
        monkeypatch.setattr(telemetry, "SYNC_SCRIPT", stub)
        telemetry.save_settings(source="src-host:/work/x/telemetry/", ssh_host="alias-x", ssh_identity=identity)
        ssh_tools.clear()
        seen.clear()
        report = telemetry.start_sync(background=False)
        output = report["run"]["output"].splitlines()
        assert output == [
            "rsh=" + shlex.join(["ssh", *(["-i", str(Path(identity).expanduser())] if identity else []), *O, *M]),
            "src=alias-x:/work/x/telemetry/",
        ]
        return
    else:
        adapter = SlurmAdapter({"ssh_host": "alias-x", "ssh_identity": identity})
        assert ssh_tools.calls() == []
        assert seen == []
        expected = [(["ssh", "-G", "alias-x"], "", inherited)]
        spies = [("ssh", 5, "inherited", None)]
        if operation == "slurm_input":
            adapter.command("echo hi", timeout=7, input="BODY")
            expected.append((["ssh", *O, *S, *P, "alias-x", "export PAGER=NONE TZ=UTC LC_ALL=C; echo hi"], "BODY", agent))
            spies.append(("ssh", 7, "agent", "BODY"))
        elif operation == "slurm_cancel":
            adapter.cancel(["1", "2"])
            expected.append((["ssh", *O, *S, *P, "alias-x", "export PAGER=NONE TZ=UTC LC_ALL=C; timeout 20 scancel 1 2"], "", agent))
            spies.append(("ssh", 30, "agent", None))
        elif operation == "push":
            adapter.transfer(tmp_path / "f", "/r/x")
            expected.append((["rsync", "-a", "--safe-links", "--protect-args", "-e", shlex.join(["ssh", *O, *S, *P]), str(tmp_path / "f"), "alias-x:/r/x"], "", agent))
            spies.append(("rsync", 300, "agent", None))
        elif operation == "pull":
            adapter.transfer(tmp_path / "d", "/r/out/", pull=True, include=["/a/", "/a/b.json"])
            expected.append((["rsync", "-a", "--safe-links", "--protect-args", "--include", "/a/", "--include", "/a/b.json", "--exclude", "*", "-e", shlex.join(["ssh", *O, *S, *P]), "alias-x:/r/out/", str(tmp_path / "d")], "", agent))
            spies.append(("rsync", 300, "agent", None))
    calls = ssh_tools.calls()
    assert [(c["argv"], c["stdin"], c["env"].get("SSH_AUTH_SOCK")) for c in calls] == expected
    assert [(c["tool"], c["timeout"], c["env"], c["input"]) for c in seen] == spies
    assert all("src-host" not in c["argv"] for c in calls)


@pytest.mark.parametrize("directory", ["", "/no/such/directory", "/tmp/" + "x" * 35])
def test_a_directory_that_cannot_hold_the_socket_gives_separate_connections(monkeypatch, tmp_data_dir, directory):
    if len(directory) == 40:
        monkeypatch.setattr(cluster_access.os, "access", lambda path, mode: True)
    monkeypatch.setenv("XDG_RUNTIME_DIR", directory)
    assert cluster_access._connection_options("alias-x") == ()


@pytest.mark.parametrize("code, stderr, manual, login, closed", [
    (255, "The SSH login to delta is closed. Run this command in a terminal: ssh delta\n", True, 255, True),
    (255, "Connection to delta closed by remote host.\n", True, 255, True),
    (255, "Connection to delta closed by remote host.\n", True, 0, False),
    (1, "The SSH login to delta is closed. Run this command in a terminal: ssh delta\n", True, 255, False),
    (255, "Connection to delta closed by remote host.\n", None, 255, False)],
    ids=["proxy-command", "expired", "network-error", "remote-text", "automatic"])
def test_a_closed_login_is_known_from_a_lost_connection(monkeypatch, tmp_data_dir, ssh_tools, code, stderr, manual, login, closed):
    monkeypatch.setattr(cluster_access, "_laneless", lambda host: False)  # delta has a lane here.
    failed = subprocess.CompletedProcess([], code, "", stderr)
    monkeypatch.setattr(cluster_access, "_run_command", lambda *args, **kwargs: failed)
    monkeypatch.setattr(cluster_access, "_ssh_config", lambda host: ({}, None))
    ssh_tools.respond("ssh -O", {"rc": login})
    transport = cluster_access.Ssh("delta", manual=manual)
    if closed:
        with pytest.raises(cluster_access.LoginClosed, match="The SSH login to delta is closed. Run: ssh delta"):
            transport.run("true", timeout=5)
    else:
        assert transport.run("true", timeout=5).returncode == code
    assert cluster_access.known_closed("delta") is closed


@pytest.mark.parametrize("login", [255, 0], ids=["closed", "open"])
@pytest.mark.parametrize("step", ["run", "run_script", "transfer"])
def test_a_timeout_at_a_manual_login_checks_the_login_once(monkeypatch, tmp_data_dir, ssh_tools, step, login):
    monkeypatch.setattr(cluster_access, "_laneless", lambda host: False)  # delta has a lane here.
    def late(argv, **kwargs):
        raise subprocess.TimeoutExpired(argv, 5)
    monkeypatch.setattr(cluster_access, "_run_command", late)
    monkeypatch.setattr(cluster_access, "_run_transfer", late)
    monkeypatch.setattr(cluster_access.subprocess, "run", lambda argv, **kwargs: (
        subprocess.CompletedProcess(argv, login) if argv[:2] == ["ssh", "-O"] else subprocess.CompletedProcess(argv, 124, "", "")))
    monkeypatch.setattr(cluster_access, "_ssh_config", lambda host: ({}, None))
    transport = cluster_access.Ssh("delta", manual=True)
    call = {"run": lambda: transport.run("true", timeout=5), "run_script": lambda: transport.run_script("true", timeout=5),
            "transfer": lambda: transport.transfer("/tmp/example", "/work/example", timeout=5)}[step]
    if login:
        with pytest.raises(cluster_access.LoginClosed):
            call()
    elif step == "run_script":
        assert call().returncode == 124
    else:
        with pytest.raises(subprocess.TimeoutExpired):
            call()


def test_after_a_closed_login_the_same_pass_refuses_at_once(monkeypatch, tmp_data_dir, ssh_tools):
    monkeypatch.setattr(cluster_access, "_laneless", lambda host: False)  # delta has a lane here.
    started = []
    monkeypatch.setattr(cluster_access, "_run_command", lambda *args, **kwargs: started.append(1) or subprocess.CompletedProcess([], 255, "", ""))
    monkeypatch.setattr(cluster_access, "_ssh_config", lambda host: ({}, None))
    ssh_tools.respond("ssh -O", {"rc": 255})
    transport = cluster_access.Ssh("delta", manual=True)
    with cluster_access.one_pass():
        for _ in range(3):
            with pytest.raises(cluster_access.LoginClosed):
                transport.run("true", timeout=5)
    assert started == [1]
    with pytest.raises(cluster_access.LoginClosed):
        transport.run("true", timeout=5)
    assert started == [1, 1]
