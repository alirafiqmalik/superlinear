"""hpc-controller CLI — background + Tailscale by default, stop/status, unit."""

import errno
import json
import os
import signal
import subprocess
import sys
import threading
import time
from pathlib import Path

import pytest

from controller import serve
from lib import paths


def test_tailscale_url_matches_the_controller_proxy(monkeypatch):
    status = {
        "Web": {
            "box.tailnet.ts.net:10000": {
                "Handlers": {"/": {"Proxy": "http://127.0.0.1:6080"}},
            },
            "box.tailnet.ts.net:443": {
                "Handlers": {"/": {"Proxy": "http://127.0.0.1:8300"}},
            },
        },
    }
    monkeypatch.setattr(serve.shutil, "which", lambda _name: "/usr/bin/tailscale")
    monkeypatch.setattr(serve.subprocess, "run", lambda *_a, **_k: (
        type("P", (), {"returncode": 0, "stdout": json.dumps(status)})()
    ))
    assert serve._tailscale_https_url(8300) == "https://box.tailnet.ts.net"


def test_help_documents_background_tailscale_default():
    script = Path(__file__).resolve().parent.parent / "scripts" / "hpc-controller"
    result = subprocess.run(
        ["bash", str(script), "--help"],
        capture_output=True, text=True,
    )
    assert result.returncode == 0, result.stderr
    out = result.stdout + result.stderr
    assert "--tailscale" in out
    assert "--no-tailscale" in out
    assert "--fg" in out
    assert "--stop" in out
    assert "--status" in out
    assert "--port" in out
    assert "8300" in out
    assert "background" in out.lower()


def test_in_use_port(tmp_data_dir, monkeypatch, capsys):
    def occupied(*_args, **_kwargs):
        raise OSError(errno.EADDRINUSE, "address already in use")

    monkeypatch.setattr(serve, "ThreadingHTTPServer", occupied)
    assert serve.main(["--fg", "--no-tailscale", "--port", "8301"]) == 2
    err = capsys.readouterr().err
    assert "8301" in err and "already in use" in err


def test_fg_binds_localhost_and_publishes_tailscale_on_request(tmp_data_dir, monkeypatch, capsys):
    bound = {}

    class FakeSrv:
        def __init__(self, addr, _handler):
            bound["addr"] = addr

        def serve_forever(self):
            raise KeyboardInterrupt

    monkeypatch.setattr(serve, "ThreadingHTTPServer", FakeSrv)
    monkeypatch.setattr(
        serve, "_tailscale_serve", lambda port: "https://box.tailnet.ts.net/"
    )
    assert serve.main(["--fg", "--tailscale", "--port", "8300"]) == 0
    assert bound["addr"] == ("127.0.0.1", 8300)
    out = capsys.readouterr().out
    assert "https://box.tailnet.ts.net/" in out


def test_no_tailscale_skips_serve(tmp_data_dir, monkeypatch, capsys):
    calls = []

    class FakeSrv:
        def __init__(self, addr, _handler):
            pass

        def serve_forever(self):
            raise KeyboardInterrupt

    monkeypatch.setattr(serve, "ThreadingHTTPServer", FakeSrv)
    monkeypatch.setattr(serve, "_tailscale_serve", lambda port: calls.append(port))
    monkeypatch.setattr(
        serve, "_tailscale_https_url", lambda *_a: "https://should-not-print.ts.net"
    )
    monkeypatch.setattr(serve, "_tailscale_ip", lambda: None)
    assert serve.main(["--fg", "--no-tailscale", "--port", "8300"]) == 0
    assert calls == []
    out = capsys.readouterr().out
    assert "https://should-not-print.ts.net" not in out
    assert "serve :" not in out


def test_background_start_passes_tailscale_through(tmp_data_dir, monkeypatch, capsys):
    class FakeProc:
        pid = 4242

        def poll(self):
            return None

    spawned = {}
    real_popen = subprocess.Popen

    def fake_popen(cmd, **kwargs):
        if isinstance(cmd, list) and "controller.serve" in cmd:
            spawned["cmd"] = cmd
            spawned["kwargs"] = kwargs
            return FakeProc()
        return real_popen(cmd, **kwargs)

    monkeypatch.setattr(serve.subprocess, "Popen", fake_popen)
    monkeypatch.setattr(serve, "_wait_healthy", lambda **_k: True)
    monkeypatch.setattr(
        serve, "_tailscale_https_url", lambda *_a: "https://box.tailnet.ts.net/"
    )
    monkeypatch.setattr(serve, "_tailscale_ip", lambda: None)
    assert serve.main(["--tailscale", "--port", "8300"]) == 0
    assert "--fg" in spawned["cmd"] and "--tailscale" in spawned["cmd"]
    assert spawned["kwargs"].get("start_new_session") is True
    runtime = json.loads(paths.controller_runtime().read_text())
    assert runtime["pid"] == 4242
    assert runtime["port"] == 8300
    out = capsys.readouterr().out
    assert "https://box.tailnet.ts.net/" in out
    assert "4242" in out


def test_already_running_is_idempotent(tmp_data_dir, monkeypatch, capsys):
    paths.controller_dir().mkdir(parents=True, exist_ok=True)
    paths.controller_runtime().write_text(json.dumps({
        "pid": 7, "port": 8300, "host": "127.0.0.1",
    }))
    monkeypatch.setattr(serve, "_pid_alive", lambda pid: pid == 7)
    monkeypatch.setattr(serve, "_health_ok", lambda **_k: True)
    monkeypatch.setattr(
        serve, "_tailscale_https_url", lambda *_a: "https://box.tailnet.ts.net/"
    )

    def boom(*_a, **_k):
        raise AssertionError("should not spawn a second controller")

    monkeypatch.setattr(serve, "_spawn_background", boom)
    monkeypatch.setattr(serve, "ThreadingHTTPServer", boom)
    monkeypatch.setattr(serve, "_tailscale_ip", lambda: None)
    assert serve.main([]) == 0
    out = capsys.readouterr().out
    assert "already" in out.lower()
    assert "https://box.tailnet.ts.net/" in out


def test_stop_ends_a_background_controller(tmp_data_dir):
    proc = subprocess.Popen(
        [sys.executable, "-c", "import time; time.sleep(30)"],
        start_new_session=True,
    )
    threading.Thread(target=proc.wait, daemon=True).start()
    paths.controller_dir().mkdir(parents=True, exist_ok=True)
    paths.controller_runtime().write_text(json.dumps({
        "pid": proc.pid, "port": 8300, "host": "127.0.0.1",
    }))
    try:
        assert serve.main(["--stop"]) == 0
        proc.wait(timeout=3)
        assert proc.poll() is not None
        assert not paths.controller_runtime().exists()
    finally:
        if proc.poll() is None:
            os.kill(proc.pid, signal.SIGKILL)
            proc.wait(timeout=2)


def test_stop_reports_a_controller_that_does_not_end(tmp_data_dir, monkeypatch, capsys):
    paths.controller_dir().mkdir(parents=True, exist_ok=True)
    paths.controller_runtime().write_text(json.dumps({"pid": 4242, "port": 8300, "host": "127.0.0.1"}))
    monkeypatch.setattr(serve, "STOP_SECONDS", 0.2)
    monkeypatch.setattr(serve, "_pid_alive", lambda pid: True)
    monkeypatch.setattr(serve.os, "kill", lambda pid, sig: None)
    assert serve.main(["--stop"]) == 1
    assert "did not stop" in capsys.readouterr().out
    assert paths.controller_runtime().exists()


@pytest.mark.parametrize("moment", ["serving", "threads started", "thread not started"])
def test_sigterm_ends_the_worker_pass_before_the_process(tmp_data_dir, tmp_path, moment):
    """A service restart during a submission must not lose the reply of sbatch, also after a second SIGTERM."""
    done = tmp_path / "pass-ended"
    program = f"""
import os, signal, socket, sys, threading, time
from pathlib import Path
from controller import campaigns, serve
class Slow:
    def __init__(self): self.stop = threading.Event()
    def run(self):
        print("in a pass", flush=True)
        time.sleep(1.5)
        Path({str(done)!r}).write_text("ended")
campaigns.Worker = Slow
if {moment!r} == "threads started":
    serve._print_urls = lambda *args, **kwargs: os.kill(os.getpid(), signal.SIGTERM)
elif {moment!r} == "thread not started":
    class Thread(threading.Thread):
        def start(self):
            if self._target.__name__ == "run":
                os.kill(os.getpid(), signal.SIGTERM)
            super().start()
    campaigns.threading.Thread = Thread
with socket.socket() as free:
    free.bind(("127.0.0.1", 0))
    port = free.getsockname()[1]
sys.exit(serve.main(["--fg", "--port", str(port)]))
"""
    proc = subprocess.Popen([sys.executable, "-u", "-c", program], stdout=subprocess.PIPE, text=True, start_new_session=True)
    try:
        for line in proc.stdout:
            if "Ctrl-C" in line:
                proc.send_signal(signal.SIGTERM)
                break
        time.sleep(0.3)
        proc.send_signal(signal.SIGTERM)
        assert proc.wait(timeout=20) == 0
        assert done.read_text() == "ended" and not paths.controller_runtime().exists()
    finally:
        if proc.poll() is None:
            proc.kill()


def test_sigterm_does_not_wait_for_a_quota_probe(tmp_data_dir, tmp_path):
    entered = tmp_path / "quota-started"
    program = f"""
import socket, sys, threading, time
from pathlib import Path
from controller import campaigns, managed_storage, serve, storage_index, telemetry
from lib import paths

def hang(*args):
    Path({str(entered)!r}).touch()
    threading.Event().wait(15)

def start_probe(*args, **kwargs):
    members = {{"example": ({{"ssh_host": "example"}}, {{"quota_pool": "work"}}, "scratch")}}
    storage_index._schedule_quota(paths.controller_dir(), "work", members, True, time.monotonic() + 2)

for service in (campaigns, storage_index):
    service.start = service.stop = lambda: None
telemetry.start_scheduler = telemetry.stop_scheduler = lambda: None
managed_storage._quota = hang
serve._print_urls = start_probe
with socket.socket() as free:
    free.bind(("127.0.0.1", 0))
    port = free.getsockname()[1]
sys.exit(serve.main(["--fg", "--no-tailscale", "--port", str(port)]))
"""
    with subprocess.Popen([sys.executable, "-c", program], stdout=subprocess.DEVNULL) as proc:
        try:
            deadline = time.monotonic() + 5
            while not entered.exists() and proc.poll() is None and time.monotonic() < deadline:
                time.sleep(0.01)
            assert entered.exists()
            proc.send_signal(signal.SIGTERM)
            assert proc.wait(timeout=1) == 0
        finally:
            if proc.poll() is None:
                proc.kill()


def test_status_when_not_running(tmp_data_dir, capsys):
    assert serve.main(["--status"]) == 0
    out = capsys.readouterr().out.lower()
    assert "not running" in out


def test_install_user_service_is_foreground_and_tailscale_ready(
    tmp_path, monkeypatch, capsys,
):
    monkeypatch.setenv("HOME", str(tmp_path))
    assert serve.main(["--install-user-service", "--port", "8310"]) == 0
    unit = tmp_path / ".config" / "systemd" / "user" / "unity-hpc-controller.service"
    text = unit.read_text()
    assert "8310" in text
    assert "controller.serve" in text
    assert "--fg" in text
    out = capsys.readouterr().out
    assert "enable --now" in out
    assert "hpc-controller --tailscale" not in out


def test_isolated_service_preserves_backend_paths_and_mode(tmp_path, monkeypatch):
    monkeypatch.setenv("HOME", str(tmp_path))
    data = tmp_path / "backend data%"
    monkeypatch.setenv("UNITY_HPC_DATA", str(data))
    assert serve.main(["--install-user-service", "--service-name", "unity-refinement",
                       "--port", "8301", "--host", "127.0.0.2", "--no-tailscale"]) == 0
    units = tmp_path / ".config" / "systemd" / "user"
    assert not (units / "unity-hpc-controller.service").exists()
    text = (units / "unity-refinement.service").read_text()
    assert 'Environment="UNITY_HPC_DATA=' + str(data).replace("%", "%%") + '"' in text
    assert '"127.0.0.2"' in text and '"8301"' in text
    assert '"--tailscale"' not in text
    assert "--legacy-projects" not in text and "--no-build-ui" not in text
    assert "Restart=on-failure" in text and "CPUSchedulingPolicy=other" in text


def test_service_installer_rejects_path_as_unit_name(tmp_path, monkeypatch):
    import pytest
    monkeypatch.setenv("HOME", str(tmp_path))
    with pytest.raises(SystemExit) as error:
        serve.main(["--install-user-service", "--service-name", "../other"])
    assert error.value.code == 2
    assert not (tmp_path / ".config" / "systemd" / "other.service").exists()
