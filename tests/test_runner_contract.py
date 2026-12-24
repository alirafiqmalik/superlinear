"""Runner contract, schema 1 (docs/runner-contract.md), with the shared synthetic fixture, offline.

Each test uses the in-process HTTP handler or a loopback server on port 0 with its explicit URL, never
the default controller URL. Scratch, home and PI are temporary directories with synthetic quota
readings. No test reaches Drive: every Drive entry point is replaced by a recorder, and a test fails when
the recorder has a call. The login node is this machine through the local shell transport. Shims for the scheduler and
the container runtime record each call and reply as the test tells them; ssh, scp, sftp and rclone
record each call and always fail. The fixture asset is not a runnable image, so the apptainer shim
records its arguments and runs the command after `env` on the host.
"""
import contextlib
import hashlib
import io
import json
import re
import shutil
import socket
import subprocess
import threading
import time
from http.server import ThreadingHTTPServer
from pathlib import Path

import pytest

import worker_pass
from controller import campaign_cli, campaign_slurm, campaigns, cluster_access, http, managed_storage
from controller import drive_layout, drive_transfer, drive_transfer_remote, mcp_tools, result_archive, serve
from controller import storage_placement
from controller.drive_layout import deliver as deliver_to_layout
from controller import campaign_store as store

FIXTURE = Path(__file__).resolve().parent / "fixtures" / "runner-contract-v1"
MANIFEST_SHA256 = "cad3bf1f8a3b2e555c88d5151b8bde0aaf044e31aaad841444b35797e49afaf4"
IMAGE = "SYNTHETIC_IMAGE"
QUOTA = (10_000_000, 0, 10_000_000)

_SCHEDULER = r'''
import json
import os
import subprocess
import sys
from pathlib import Path

here = Path(__file__).resolve().parent
name, args = sys.argv[1], sys.argv[2:]
with (here / "calls.jsonl").open("a") as log:
    log.write(json.dumps([name, *args]) + "\n")
if name not in ("sbatch", "squeue", "sacct", "scancel"):
    print(f"{name}: not available in this test", file=sys.stderr)
    sys.exit(97)
jobs_file, plan_file = here / "jobs.json", here / "plan.json"
jobs = json.loads(jobs_file.read_text()) if jobs_file.exists() else {}
plan = json.loads(plan_file.read_text()) if plan_file.exists() else []


def selected():
    value = next(arg for arg in args if arg.startswith("--name="))[len("--name="):]
    return set(value.split(","))


if name == "sbatch":
    assert args[:2] == ["--parsable", "--export=NIL"], args
    script = Path(args[2])
    outcome = plan.pop(0) if plan else "run"
    plan_file.write_text(json.dumps(plan))
    job = str(100 + len(jobs) + 1)
    state = {"node_fail": "NODE_FAIL", "hold": "RUNNING"}.get(outcome)
    if outcome == "run":
        # --export=NIL: the job gets no controller environment, only a site PATH.
        with (here / f"job-{job}.log").open("w") as log:
            code = subprocess.run(["bash", str(script)], env={"PATH": f"{here}:/usr/bin:/bin"},
                                  stdout=log, stderr=log, stdin=subprocess.DEVNULL).returncode
        state = "COMPLETED" if code == 0 else "FAILED"
    jobs[job] = {"name": script.stem, "state": state, "script": str(script)}
    jobs_file.write_text(json.dumps(jobs))
    print(job)
elif name == "squeue":
    for job, item in jobs.items():
        if item["name"] in selected() and item["state"] in ("PENDING", "RUNNING"):
            print(f"{job}|{item['name']}|{item['state']}|None|node-1|N/A")
elif name == "sacct":
    for job, item in jobs.items():
        if item["name"] in selected() and item["state"] not in ("PENDING", "RUNNING"):
            code = "1:0" if item["state"] == "FAILED" else "0:0"
            stamp = "2026-01-01T00:00:00"
            print(f"{job}|{item['name']}|{item['state']}|{code}|node-1|1|{stamp}|{stamp}|{stamp}|cpu=1|1K|00:00:01|")
else:
    for job in args:
        if job in jobs and jobs[job]["state"] in ("PENDING", "RUNNING"):
            jobs[job]["state"] = "CANCELLED"
    jobs_file.write_text(json.dumps(jobs))
'''

_APPTAINER = r'''
import json
import os
import sys
from pathlib import Path

with (Path(__file__).resolve().parent / "apptainer-calls.jsonl").open("a") as log:
    log.write(json.dumps(sys.argv[1:]) + "\n")
os.execvp("env", sys.argv[sys.argv.index("env"):])
'''


class Shell(cluster_access.LocalShell):
    """The login node is this machine. Records each command. Can lose one reply after the command ran."""

    def __init__(self, path):
        super().__init__(path=path)
        self.commands, self.lose_reply_of = [], None

    def run(self, command, *, timeout, input=None):
        self.commands.append(command)
        result = super().run(command, timeout=timeout, input=input)
        if self.lose_reply_of and self.lose_reply_of in command:
            self.lose_reply_of = None
            return subprocess.CompletedProcess(command, 255, "", "Connection to login node closed.")
        return result


class Cluster:
    def __init__(self, root, monkeypatch):
        self.root, self.bin = root, root / "bin"
        self.bin.mkdir()
        (self.bin / "scheduler.py").write_text(_SCHEDULER)
        (self.bin / "apptainer.py").write_text(_APPTAINER)
        for name in ("sbatch", "squeue", "sacct", "scancel", "ssh", "scp", "sftp", "rclone"):
            self._stub(name, f'exec python3 -I -B "{self.bin}/scheduler.py" {name} "$@"')
        self._stub("apptainer", f'exec python3 -I -B "{self.bin}/apptainer.py" "$@"')
        self.fixture = root / "fixture"
        shutil.copytree(FIXTURE, self.fixture)
        for path in [self.fixture, *self.fixture.rglob("*")]:
            path.chmod(0o755 if path.is_dir() else 0o644)  # the bundle digest includes file modes
        self.quota = {"scratch": QUOTA, "home": QUOTA, "pi": QUOTA}
        self.shell = Shell([self.bin])
        shell = self.shell

        class Adapter(campaign_slurm.SlurmAdapter):
            def __init__(self, settings):
                super().__init__(settings, shell)

        original = managed_storage._location

        def localize(value, role):
            location = original(value, role)
            (root / "roots" / role / "controller").mkdir(parents=True, exist_ok=True)
            return {**location, "path": str(root / "roots" / role / "controller"),
                    "quota_anchor": str(root / "roots" / role)}

        monkeypatch.setattr(managed_storage, "_location", localize)
        monkeypatch.setattr(managed_storage, "_quota", lambda command, location, kind: self.quota[kind])
        monkeypatch.setattr(campaigns.planner, "select", lambda *a, **kw: {
            "warnings": [], "selected_partitions": ["cpu"], "partitions": [], "qos": "normal", "qos_limits": {},
            "account_limits": {}})
        monkeypatch.setattr(campaigns, "SlurmAdapter", Adapter)
        self.catalog = json.loads((self.fixture / "catalog.json").read_text())["assets"]
        for entry in self.catalog.values():
            entry["path"] = str(self.fixture / entry["path"])
        self.lease = int(time.time()) + 90000
        self.configure()

    def _stub(self, name, line):
        (self.bin / name).write_text("#!/bin/sh\n" + line + "\n")
        (self.bin / name).chmod(0o755)

    def policy(self):
        def location(anchor, pool):
            return {"path": anchor + "/controller", "quota_anchor": anchor, "quota_pool": pool,
                    "headroom_bytes": 0, "eligible": True}
        return {"scratch": {**location("/scratch/workspace", "scratch"), "expires_at": self.lease, "margin_seconds": 60},
                "home": location("/home/operator", "home"), "pi": location("/work/allocation/operator", "pi"),
                "assets": self.catalog}

    def configure(self, **changes):
        campaigns.configure({"account": "pi_test", "retry_backoff_seconds": 1, "managed_storage": self.policy(),
                             **changes})

    def declaration(self, name, **changes):
        value = json.loads((self.fixture / f"{name}.campaign.json").read_text())
        value["bundle"]["path"] = str(self.fixture / value["bundle"]["path"])
        value.update(changes)
        return value

    def calls(self, name=None):
        log = self.bin / "calls.jsonl"
        rows = [json.loads(line) for line in log.read_text().splitlines()] if log.exists() else []
        return [row for row in rows if name is None or row[0] == name]

    def plan(self, *outcomes):
        (self.bin / "plan.json").write_text(json.dumps(list(outcomes)))

    def jobs(self):
        path = self.bin / "jobs.json"
        return json.loads(path.read_text()) if path.exists() else {}

    def apptainer(self):
        log = self.bin / "apptainer-calls.jsonl"
        return [json.loads(line) for line in log.read_text().splitlines()] if log.exists() else []


@pytest.fixture
def cluster(tmp_data_dir, tmp_path, monkeypatch):
    # Drive credentials come from the account's password-database home, not from $HOME, so stop every
    # Drive entry point here. The result archive catches exceptions, so the check is at teardown.
    drive_calls = []

    def no_drive(name):
        def record(*args, **kwargs):
            drive_calls.append(name)
            raise drive_transfer_remote.DriveTransferError("unavailable", "Drive is not available in tests", False)
        return record

    for module, names in ((drive_transfer, ("generate_id", "upload", "verify")),
                          (drive_transfer_remote, ("execute", "credential_material", "open_drive")),
                          (drive_layout, ("deliver", "verify"))):
        for name in names:
            monkeypatch.setattr(module, name, no_drive(f"{module.__name__}.{name}"))
    yield Cluster(tmp_path, monkeypatch)
    assert drive_calls == [], f"a runner contract test reached Drive: {drive_calls}"


def call(method, path, payload=None, query=None):
    response = http.handle(http.Request(method=method, path=path, query={k: [v] for k, v in (query or {}).items()},
                                        body=json.dumps(payload).encode() if payload is not None else b""))
    if response.file_stream is not None:
        with response.file_stream as source:
            return response.status, source.read()
    if response.file_path is not None:
        return response.status, Path(response.file_path).read_bytes()
    return response.status, json.loads(response.body or b"{}")


def plan(declaration):
    return call("POST", "/api/v1/campaigns/plan", declaration)


def submit(declaration):
    return call("POST", "/api/v1/campaigns", declaration)


def detail(identity):
    return call("GET", f"/api/v1/campaigns/{identity}")


def run(identity, clock=None):
    """Worker passes until the campaign is final: stage and submit, observe, archive results, deliver."""
    for _ in range(6):
        worker_pass.tick(identity, clock=clock)
        result_archive.process(campaigns.slurm_adapter)
        if store.read(identity)["state"] in ("completed", "failed", "cancelled"):
            break
    return detail(identity)[1]["campaign"]


def sha256(data):
    return hashlib.sha256(data).hexdigest()


def pin(cluster, name=IMAGE):
    return cluster.catalog[name]["sha256"]


class Advancing:
    """A Worker clock that moves 10 seconds at each reading, so a retry backoff passes between readings."""

    def __init__(self):
        self.offset = 0

    def wall(self):
        self.offset += 10
        return time.time() + self.offset

    def monotonic(self):
        return time.monotonic()


# 1 ------------------------------------------------------------------------------------------------

def test_fixture_copy_matches_its_manifest():
    manifest = FIXTURE / "MANIFEST.sha256"
    assert sha256(manifest.read_bytes()) == MANIFEST_SHA256
    rows = dict(reversed(line.split("  ", 1)) for line in manifest.read_text().splitlines())
    files = {str(p.relative_to(FIXTURE)) for p in FIXTURE.rglob("*") if p.is_file()} - {"MANIFEST.sha256"}
    assert set(rows) == files and len(files) == 18
    assert all(sha256((FIXTURE / name).read_bytes()) == digest for name, digest in rows.items())
    assert not [p for p in FIXTURE.rglob("*") if p.is_symlink()]
    catalog = json.loads((FIXTURE / "catalog.json").read_text())["assets"][IMAGE]
    for name in ("prepare", "search"):
        declaration = json.loads((FIXTURE / f"{name}.campaign.json").read_text())
        assert declaration["asset_sha256"] == {IMAGE: catalog["sha256"]}
        assert not Path(declaration["bundle"]["path"]).is_absolute()


# 2, 3, 12, 13 -------------------------------------------------------------------------------------

def test_two_campaign_pipeline_runs_once_with_pinned_assets_and_verified_receipts(cluster):
    accepted = {}
    for name in ("prepare", "search"):
        status, planned = plan(cluster.declaration(name))
        assert status == 200, planned
        assert planned["assets"] == [{"name": IMAGE, "kind": "image", "size_bytes": 4096, "sha256": pin(cluster)}]
        assert "path" not in json.dumps(planned["assets"])
        status, body = submit(cluster.declaration(name))
        assert status == 202, body
        campaign = body["campaign"]
        assert campaign["idempotent"] is False and campaign["assets"] == planned["assets"]
        status, again = submit(cluster.declaration(name))
        assert status == 200 and again["campaign"]["idempotent"] is True
        assert again["campaign"]["request_hash"] == campaign["request_hash"]
        accepted[name] = campaign
    assert len({c["spec"]["bundle_manifest"]["sha256"] for c in accepted.values()}) == 2

    for name in ("prepare", "search"):
        identity = accepted[name]["id"]
        final = run(identity)
        task = final["tasks"][0]
        assert final["state"] == "completed" and task["artifacts"]["complete"], final.get("error")
        staged, = [e["payload"] for e in store.results(identity)["events"] if e["kind"] == "source_staged"]
        assert staged["scratch_assets_reused"] == (0 if name == "prepare" else 1)
        assert task["artifacts"]["missing"] == []
        assert [(a["task_id"], a["attempt"]) for a in final["attempts"]] == [(name, 1)]
        assert final["assets"] == accepted[name]["assets"]
        expected = cluster.fixture / "expected" / name
        wanted = {str(p.relative_to(expected)): (p.stat().st_size, sha256(p.read_bytes()))
                  for p in expected.rglob("*") if p.is_file()}
        receipts = {item["path"]: (item["size_bytes"], item["sha256"]) for item in task["artifacts"]["files"]}
        assert receipts == wanted
        for item in task["artifacts"]["files"]:
            status, data = call("GET", f"/api/v1/campaigns/{identity}/artifacts", query={"task_id": name, "path": item["path"]})
            assert status == 200 and (len(data), sha256(data)) == receipts[item["path"]]
    assert len(cluster.calls("sbatch")) == 2
    assert not cluster.calls("ssh") + cluster.calls("scp") + cluster.calls("sftp") + cluster.calls("rclone")

    # 12: managed container mode, as the recording apptainer shim saw it.
    argv = cluster.apptainer()[0]
    assert argv[:7] == ["exec", "--containall", "--cleanenv", "--no-eval", "--no-mount", "home,cwd,hostfs,bind-paths", "--pwd"]
    source = argv[7]
    binds = [argv[i + 1] for i, word in enumerate(argv) if word == "--bind"]
    assert binds[0] == f"{source}:{source}:ro"
    output = next(b for b in binds if b.endswith(":rw") and "/outputs/" in b).split(":")[0]
    assert any(b.endswith(":rw") and "/runtime/" in b for b in binds)
    image = argv[argv.index("env") - 1]
    assert image.endswith("/asset-cache/" + pin(cluster)) and f"{image}:{image}:ro" in binds
    command = argv[argv.index("env") + 2:]
    names = [word.split("=", 1)[0] for word in command if re.fullmatch(r"[A-Z_][A-Z0-9_]*=.*", word)]
    assert names.index("PYTHONHASHSEED") < names.index("HPC_OUTPUT_DIR")  # controller values win
    assert f"HPC_OUTPUT_DIR={output}" in command and command[-4:] == ["python3", "task.py", "prepare", output]


# 4 ------------------------------------------------------------------------------------------------

def test_catalog_entry_replaced_under_the_same_name(cluster):
    old = pin(cluster)
    status, body = submit(cluster.declaration("prepare"))
    assert status == 202, body
    replacement = cluster.root / "replacement.img"
    replacement.write_bytes(b"\x01" * 4096)
    new = sha256(replacement.read_bytes())
    cluster.catalog[IMAGE] = {**cluster.catalog[IMAGE], "path": str(replacement), "sha256": new}
    cluster.configure()

    for route in (plan, submit):
        status, body = route(cluster.declaration("prepare", campaign_id="synthetic-prepare-v2"))
        assert (status, body["status"]) == (409, 409) and "differs from asset_sha256" in body["error"]
    assert detail("synthetic-prepare-v2")[0] == 404
    status, body = submit(cluster.declaration("prepare"))
    assert status == 200 and body["campaign"]["idempotent"] is True
    assert [a["sha256"] for a in body["campaign"]["assets"]] == [old]
    status, body = submit(cluster.declaration("prepare", campaign_id="synthetic-prepare-v2", asset_sha256={IMAGE: new}))
    assert status == 202 and [a["sha256"] for a in body["campaign"]["assets"]] == [new]


def test_mcp_tools_carry_status_and_path_free_assets(cluster, tmp_path):
    def tool(name, declaration):
        path = tmp_path / f"{name}.json"
        path.write_text(json.dumps(declaration))
        status, text = mcp_tools.call(name, {"specification_path": str(path)})
        return status, json.loads(text)

    status, planned = tool("unity_campaign_plan", cluster.declaration("prepare"))
    assert status == 200 and planned["assets"][0]["sha256"] == pin(cluster)
    status, body = tool("unity_campaign_submit", cluster.declaration("prepare", asset_sha256={IMAGE: "0" * 64}))
    assert (status, body["status"]) == (409, 409)
    status, body = mcp_tools.call("unity_campaign_plan", {"specification_path": "relative.json"})
    assert (status, json.loads(body)["status"]) == (400, 400)


# 5, 6, 7 ------------------------------------------------------------------------------------------

def _with_env(cluster, name, value):
    declaration = cluster.declaration("prepare")
    declaration["tasks"][0]["env"][name] = value
    return declaration


def _with_output(cluster, output):
    declaration = cluster.declaration("prepare")
    declaration["tasks"][0]["outputs"] = [output]
    return declaration


@pytest.mark.parametrize("change", [
    pytest.param({"assets": ["OTHER"], "asset_sha256": {"OTHER": "0" * 64}}, id="unknown-asset"),
    pytest.param({"asset_sha256": {IMAGE: "0" * 64, "OTHER": "0" * 64}}, id="pin-for-undeclared-name"),
    pytest.param({"asset_sha256": {}}, id="declared-asset-without-pin"),
    pytest.param({"asset_sha256": {IMAGE: "A" * 64}}, id="bad-hex"),
    pytest.param({"asset_sha256": [IMAGE]}, id="pins-not-a-map"),
])
def test_invalid_asset_declaration_is_400_before_any_remote_command(cluster, change):
    for route in (plan, submit):
        status, body = route(cluster.declaration("prepare", **change))
        assert (status, body["status"]) == (400, 400), body
    without = cluster.declaration("prepare")
    del without["asset_sha256"]
    assert plan(without)[0] == 400
    assert cluster.shell.commands == [] and cluster.calls() == []
    assert plan(cluster.declaration("prepare"))[0] == 200


@pytest.mark.parametrize("name", ["HOME", "HF_HOME", "APPTAINER_BIND", "HPC_OUTPUT_DIR"])
def test_controller_owned_variable_is_400_before_any_remote_command(cluster, name):
    for route in (plan, submit):
        assert route(_with_env(cluster, name, "/tmp/x"))[0] == 400
    assert cluster.shell.commands == [] and cluster.calls() == []
    assert submit(_with_env(cluster, "PYTHONPATH", "."))[0] == 202


@pytest.mark.parametrize("output", ["../x", "/x", ".controller/x", "token.json"])
def test_unsafe_output_path_is_400(cluster, output):
    for route in (plan, submit):
        assert route(_with_output(cluster, output))[0] == 400
    assert cluster.calls() == []
    assert submit(_with_output(cluster, "prepared/chunks.jsonl"))[0] == 202


# 8, 9 ---------------------------------------------------------------------------------------------

def _refused(cluster, routes=(plan, submit)):
    for route in routes:
        status, body = route(cluster.declaration("prepare"))
        assert (status, body["status"]) == (503, 503), body
    assert detail("synthetic-prepare-v1")[0] == 404
    assert store.storage_reservations() == {} and cluster.calls("sbatch") == []


def test_missing_or_wrong_size_asset_source_is_503_until_it_is_restored(cluster):
    image = Path(cluster.catalog[IMAGE]["path"])
    content = image.read_bytes()
    image.unlink()
    _refused(cluster)
    image.write_bytes(content[:-1])
    _refused(cluster)
    image.unlink()
    (cluster.root / "elsewhere.img").write_bytes(content)
    image.symlink_to(cluster.root / "elsewhere.img")
    _refused(cluster)
    image.unlink()
    image.write_bytes(content)
    image.chmod(0o644)
    assert submit(cluster.declaration("prepare"))[0] == 202


@pytest.mark.parametrize("refusal", ["scratch-quota", "no-result-pool", "lease"])
def test_managed_placement_refusal_is_503_and_reserves_nothing(cluster, refusal):
    small = (10_000_000, 9_999_000, 1_000)
    if refusal == "scratch-quota":
        cluster.quota["scratch"] = small
    elif refusal == "no-result-pool":
        cluster.quota.update(home=small, pi=small)
    else:
        cluster.lease = int(time.time()) + 300
        cluster.configure()
    _refused(cluster, routes=(submit,))
    cluster.quota = {"scratch": QUOTA, "home": QUOTA, "pi": QUOTA}
    cluster.lease = int(time.time()) + 90000
    cluster.configure()
    assert submit(cluster.declaration("prepare"))[0] == 202


def _older_mode(cluster, declaration):
    for key in ("assets", "asset_sha256"):
        declaration.pop(key, None)
    for task in declaration["tasks"]:
        task.pop("container", None)
    return declaration


def test_ordered_location_refusal_is_503(cluster, monkeypatch):
    locations = [{"path": "/scratch/workspace/controller", "quota_anchor": "/scratch/workspace",
                  "quota_pool": "scratch", "headroom_bytes": 0, "job_io": True}]
    campaigns.configure({"managed_storage": {}, "storage_locations": locations})
    monkeypatch.setattr(storage_placement, "_free_bytes", lambda command, location: 1000)
    status, body = submit(_older_mode(cluster, cluster.declaration("prepare")))
    assert (status, body["status"]) == (503, 503) and "no storage location" in body["error"]
    monkeypatch.setattr(storage_placement, "_free_bytes", lambda command, location: 10_000_000)
    assert submit(_older_mode(cluster, cluster.declaration("prepare")))[0] == 202


# 10 -----------------------------------------------------------------------------------------------

@pytest.mark.parametrize("field", ["assets", "asset_sha256", "container"])
def test_older_mode_rejects_asset_fields(cluster, field):
    campaigns.configure({"managed_storage": {}, "remote_root": "/work/allocation/operator/controller"})
    declaration = _older_mode(cluster, cluster.declaration("prepare"))
    if field == "container":
        declaration["tasks"][0]["container"] = IMAGE
    else:
        declaration[field] = cluster.declaration("prepare")[field]
    for route in (plan, submit):
        status, body = route(declaration)
        assert (status, body["status"]) == (400, 400) and "require managed storage" in body["error"]
    assert plan(_older_mode(cluster, cluster.declaration("prepare")))[0] == 200
    assert submit(_older_mode(cluster, cluster.declaration("prepare")))[0] == 202


# 11 -----------------------------------------------------------------------------------------------

def test_shell_mode_job_gets_bindings_and_literal_task_env(cluster):
    bundle = cluster.root / "probe"
    bundle.mkdir()
    (bundle / "probe.py").write_text(
        "import json, os, sys\n"
        "names = ('HPC_OUTPUT_DIR', 'HPC_ASSET_SYNTHETIC_IMAGE', 'HOME', 'TMPDIR', 'LITERAL')\n"
        "out = sys.argv[1]\n"
        "os.makedirs(out, exist_ok=True)\n"
        "with open(os.path.join(out, 'env.json'), 'w') as handle:\n"
        "    json.dump({'argv': sys.argv[1:], **{n: os.environ.get(n) for n in names}}, handle)\n")
    (bundle / "probe.py").chmod(0o644)
    declaration = cluster.declaration("prepare", campaign_id="shell-probe", bundle={"path": str(bundle)})
    literal = "$HOME;`echo changed`"
    declaration["tasks"][0].update(argv=["python3", "probe.py", "{output_dir}"], outputs=["env.json"],
                                   env={"LITERAL": literal})
    del declaration["tasks"][0]["container"]
    status, body = submit(declaration)
    assert status == 202, body
    final = run("shell-probe")
    assert final["state"] == "completed", final.get("error")
    status, data = call("GET", "/api/v1/campaigns/shell-probe/artifacts", query={"task_id": "prepare", "path": "env.json"})
    seen = json.loads(data)
    assert seen["argv"] == [seen["HPC_OUTPUT_DIR"]] and "/outputs/" in seen["HPC_OUTPUT_DIR"]
    assert seen["HPC_ASSET_SYNTHETIC_IMAGE"].endswith("/asset-cache/" + pin(cluster))
    assert sha256(Path(seen["HPC_ASSET_SYNTHETIC_IMAGE"]).read_bytes()) == pin(cluster)
    assert "/runtime/prepare/1/" in seen["HOME"] + "/" and seen["TMPDIR"].startswith(seen["HOME"].rsplit("/", 1)[0])
    assert seen["LITERAL"] == literal
    assert cluster.apptainer() == []


# 13 (paired failures) -----------------------------------------------------------------------------

def test_missing_output_fails_the_task_with_missing(cluster):
    declaration = cluster.declaration("prepare")
    declaration["tasks"][0]["outputs"].append("prepared/absent.jsonl")
    assert submit(declaration)[0] == 202
    final = run("synthetic-prepare-v1")
    task = final["tasks"][0]
    assert final["state"] == "failed" and task["state"] == "failed"
    assert task["artifacts"]["missing"] == ["prepared/absent.jsonl"]
    assert len(cluster.calls("sbatch")) == 1


def test_changed_local_result_is_a_conflict(cluster):
    assert submit(cluster.declaration("prepare"))[0] == 202
    worker_pass.tick("synthetic-prepare-v1")
    worker_pass.tick("synthetic-prepare-v1")
    result_archive.process(campaigns.slurm_adapter)
    local = store.root("synthetic-prepare-v1") / "archives" / "prepare" / "a1" / "receipt.json"
    local.chmod(0o600)
    local.write_text("{}\n")
    final = run("synthetic-prepare-v1")
    task = final["tasks"][0]
    assert task["state"] == "failed" and "differs from the verified snapshot" in task["error"]
    assert len(cluster.calls("sbatch")) == 1


# 14, 15, 16 ---------------------------------------------------------------------------------------

def _output_dir(job):
    script = Path(job["script"]).read_text()
    return re.search(r"HPC_OUTPUT_DIR=(\S+)", script)[1]


def test_node_failure_retries_once_in_the_same_output_directory(cluster):
    cluster.plan("node_fail", "run")
    assert submit(cluster.declaration("prepare"))[0] == 202
    final = run("synthetic-prepare-v1", clock=Advancing())
    assert final["state"] == "completed", final.get("error")
    assert [(a["attempt"], a["state"]) for a in final["attempts"]] == [(1, "NODE_FAIL"), (2, "completed")]
    jobs = cluster.jobs()
    assert len(cluster.calls("sbatch")) == 2 and len(jobs) == 2
    assert len({job["name"] for job in jobs.values()}) == 2
    assert len({_output_dir(job) for job in jobs.values()}) == 1


def test_uncertain_submission_is_not_submitted_again_after_a_restart(cluster):
    assert submit(cluster.declaration("prepare"))[0] == 202
    cluster.shell.lose_reply_of = "sbatch --parsable"
    worker_pass.tick("synthetic-prepare-v1")
    assert store.read("synthetic-prepare-v1")["tasks"][0]["state"] == "uncertain"
    final = run("synthetic-prepare-v1")  # a new Worker pass reads only the durable records
    assert final["state"] == "completed", final.get("error")
    assert len(cluster.calls("sbatch")) == 1 and [a["attempt"] for a in final["attempts"]] == [1]


def test_cancellation_ends_the_live_job_through_the_controller(cluster):
    cluster.plan("hold")
    assert submit(cluster.declaration("prepare"))[0] == 202
    worker_pass.tick("synthetic-prepare-v1")
    job = next(iter(cluster.jobs()))
    status, body = call("POST", "/api/v1/campaigns/synthetic-prepare-v1/cancel")
    assert status == 202 and body["campaign"]["assets"][0]["sha256"] == pin(cluster)
    assert cluster.calls("scancel") == [["scancel", job]]
    final = run("synthetic-prepare-v1")
    assert final["state"] == "cancelled" and final["tasks"][0]["state"] == "cancelled"
    assert len(cluster.calls("sbatch")) == 1


# 17 -----------------------------------------------------------------------------------------------

def _closed_port():
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


def _cli(*argv):
    out, err = io.StringIO(), io.StringIO()
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
        code = campaign_cli.main(list(argv))
    return code, out.getvalue(), err.getvalue()


def test_client_reports_an_unreachable_controller_and_reaches_an_explicit_loopback_url(cluster, tmp_path):
    path = tmp_path / "prepare.json"
    path.write_text(json.dumps(cluster.declaration("prepare")))
    code, out, err = _cli("--url", f"http://127.0.0.1:{_closed_port()}", "plan", str(path))
    assert code == 1 and out == "" and "refused" in err.lower()
    assert cluster.calls() == [] and cluster.shell.commands == []

    server = ThreadingHTTPServer(("127.0.0.1", 0), serve.Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        code, out, err = _cli("--url", f"http://127.0.0.1:{server.server_address[1]}", "plan", str(path))
    finally:
        server.shutdown()
        server.server_close()
    assert code == 0, err
    assert json.loads(out)["assets"][0]["sha256"] == pin(cluster)


def test_one_project_reads_drive_and_local_metrics_after_defaults_change(cluster, monkeypatch):
    from test_drive_layout import FakeDrive, ROOT

    remote = FakeDrive()
    remote.migrate()
    monkeypatch.setattr(drive_layout, "_run", remote.run)
    monkeypatch.setattr(drive_layout._Drive, "sha256", lambda drive, *args: remote.sha256(drive, *args))
    monkeypatch.setattr(drive_layout, "deliver", deliver_to_layout)
    drive = dict(folder_id=ROOT, rclone_remote="fixture", direct=False, retention_seconds=0)
    cluster.configure(managed_storage={**cluster.policy(), "drive": drive})
    project = "llm-retrival-rag"
    bundle = cluster.root / "experiment"
    bundle.mkdir()
    (bundle / "run.py").write_text(
        "import pathlib, sys\nout = pathlib.Path(sys.argv[1])\n"
        "out.mkdir(parents=True, exist_ok=True)\n"
        "(out / 'metrics.json').write_text(sys.argv[2])\n"
        "(out / 'checkpoint').write_bytes(b'weights')\n")
    for identity, options in (("first", {}), ("second", {"result_storage": "local"})):
        request = cluster.declaration("prepare", campaign_id=identity, project_id=project,
                                      bundle={"path": str(bundle)}, **options)
        task = request["tasks"][0]
        del task["container"]
        task.update(argv=["python3", "run.py", "{output_dir}", json.dumps(identity)],
                    outputs=["metrics.json"], checkpoints=["checkpoint"])
        assert submit(request)[0] == 202
        assert run(identity)["state"] == "completed"
        result_archive.process(campaigns.slurm_adapter, upload=True)
    cluster.configure()
    query = {"project_id": project}
    status, page = call("GET", "/api/v1/results", query={**query, "limit": "1"})
    assert status == 200
    first, = page["results"]
    second, = call("GET", "/api/v1/results", query={**query, "after": str(page["next_cursor"])})[1]["results"]
    assert [first["destination"], second["destination"]] == ["gdrive", "local"]
    assert call("GET", "/api/v1/results", query={"project_id": "other"})[1]["results"] == []
    remote.downloads.clear()
    for row in (first, second):
        assert {f["path"] for f in row["files"]} == {"metrics.json", "checkpoint"}, row
        status, data = call("GET", f"/api/v1/campaigns/{row['campaign_id']}/artifacts",
                            query={**query, "task_id": "prepare", "attempt": "1", "path": "metrics.json"})
        assert status == 200 and json.loads(data) == row["campaign_id"], data
    assert remote.downloads == ["metrics.json"]
    status, text = mcp_tools.call("unity_project_results", query)
    assert status == 200 and json.loads(text)["results"] == [first, second]


def durable_image(cluster):
    from controller import managed_assets

    asset, = managed_assets.resolve(cluster.catalog, {"assets": [IMAGE]})
    adapter = campaigns.slurm_adapter()
    root = managed_storage.parse(cluster.policy())["pi"]["path"]
    managed_assets.stage(adapter, root, [asset], "")
    Path(cluster.catalog[IMAGE].pop("path")).unlink()
    cluster.catalog[IMAGE]["source"] = "unity"
    cluster.configure()
    return Path(root) / "asset-cache" / asset["sha256"]


def test_unity_asset_survives_fresh_scratch_and_missing_local_source(cluster):
    image = durable_image(cluster)
    req = cluster.declaration("prepare")
    cluster.shell.commands.clear()
    status, planned = plan(req)
    assert status == 200 and planned["assets"][0]["sha256"] == pin(cluster)
    assert not cluster.shell.commands
    cluster.quota["scratch"] = (req["storage_bytes"], 0, req["storage_bytes"])
    status, response = submit(req)
    assert status == 202, response
    assert store.storage_reservations()["scratch"] == req["storage_bytes"]
    assert not store.active_assets(response["campaign"]["spec"]["backend"]["remote_root"])
    assert run(req["campaign_id"])["state"] == "completed"
    assert f"{image}:{image}:ro" in cluster.apptainer()[0]
    scratch = cluster.root / "roots/scratch/controller"
    assert not (scratch / "asset-cache").exists()
    scratch.rename(scratch.with_name("retired"))
    scratch.mkdir()
    again = cluster.declaration("prepare", campaign_id="prepare-again")
    assert submit(again)[0] == 202
    assert run(again["campaign_id"])["state"] == "completed"
    assert f"{image}:{image}:ro" in cluster.apptainer()[-1]
    assert not (scratch / "asset-cache").exists()
    assert image.is_file()
    image.unlink()
    assert submit(req)[0] == 200
    assert submit(cluster.declaration("search"))[0] == 503
    assert not store.storage_reservations()


def test_remote_asset_changed_after_acceptance_never_submits(cluster):
    image = durable_image(cluster)
    req = cluster.declaration("prepare")
    assert submit(req)[0] == 202
    image.chmod(0o600)
    image.write_bytes(b"x" * image.stat().st_size)
    image.chmod(0o400)
    worker_pass.tick(req["campaign_id"])
    assert "stage:" in store.read(req["campaign_id"])["error"]
    assert not cluster.calls("sbatch")
    assert submit(cluster.declaration("search"))[0] == 503


def test_lost_unity_stamp_is_rebuilt_only_for_verified_content(cluster):
    image = durable_image(cluster)
    stamp = image.with_suffix(".verified")
    stamp.unlink()
    req = cluster.declaration("prepare")
    assert plan(req)[0] == 200 and not stamp.exists()
    assert submit(req)[0] == 202
    assert stamp.is_file()
    assert run(req["campaign_id"])["state"] == "completed"
    stamp.unlink()
    image.chmod(0o600)
    image.write_bytes(b"x" * image.stat().st_size)
    image.chmod(0o400)
    assert submit(cluster.declaration("search"))[0] == 503
    assert not stamp.exists() and not store.storage_reservations()


def test_publish_activate_recover_without_a_local_input(cluster, monkeypatch):
    from controller import asset_store, drive_layout
    from test_drive_layout import FakeDrive, ROOT

    drive = FakeDrive()
    monkeypatch.setattr(drive_layout, "_run", drive.run)
    monkeypatch.setattr(drive_layout._Drive, "sha256", lambda client, *args, **kw: drive.sha256(client, *args, **kw))
    cluster.configure(managed_storage={**cluster.policy(), "drive": {
        "folder_id": ROOT, "rclone_remote": "fixture", "direct": False}})
    local = Path(cluster.catalog[IMAGE]["path"])
    original = local.read_bytes()
    req = cluster.declaration("prepare", result_storage="local")
    asset_store.publish([IMAGE], backup="synthetic-study", activate=False)
    assert campaigns.settings()["managed_storage"]["assets"][IMAGE]["path"] == str(local)
    writes = drive.writes.copy()
    asset_store.publish([IMAGE], backup="synthetic-study", activate=True)
    assert drive.writes == writes
    pin_record = campaigns.settings()["managed_storage"]["assets"][IMAGE]
    assert pin_record["source"] == "unity" and "path" not in pin_record
    assert drive.content[pin_record["backup"]["file_id"]] == original
    local.unlink()
    assert pin_record["location"] == "home"
    assert not (cluster.root / "roots/pi/controller/asset-cache" / pin(cluster)).exists()
    cached = cluster.root / "roots/home/controller/asset-cache" / pin(cluster)
    assert cached.read_bytes() == original
    cached.unlink()
    assert plan(req)[0] == 200
    assert not cached.exists()
    drive.content[pin_record["backup"]["file_id"]] = b"x" * len(original)
    assert submit(req)[0] == 503
    assert not cached.exists() and not store.storage_reservations()
    drive.content[pin_record["backup"]["file_id"]] = original
    assert submit(req)[0] == 202
    assert cached.read_bytes() == original and not local.exists()
    assert run(req["campaign_id"])["state"] == "completed"
    assert not list(cached.parent.glob(".upload-*"))


def test_asset_cutover_refuses_low_quota_and_keeps_catalog(cluster):
    from controller import asset_store
    cluster.quota["home"] = cluster.quota["pi"] = (100, 80, 20)
    with pytest.raises(ValueError, match="insufficient"):
        asset_store.publish([IMAGE], activate=True)
    assert campaigns.settings()["managed_storage"]["assets"] == cluster.catalog
    assert not store.storage_reservations()


def test_publication_skips_even_the_cache_probe_for_ineligible_locations(cluster):
    from controller import asset_store
    config = cluster.policy()
    config["home"]["eligible"] = config["pi"]["eligible"] = False
    cluster.configure(managed_storage=config)
    cluster.shell.commands.clear()
    with pytest.raises(ValueError, match="ineligible"):
        asset_store.publish([IMAGE], activate=True)
    assert not cluster.shell.commands
    assert campaigns.settings()["managed_storage"]["assets"] == cluster.catalog


def test_queued_job_rehashes_unity_pin_before_starting_container(cluster):
    image = durable_image(cluster)
    req = cluster.declaration("prepare")
    assert submit(req)[0] == 202
    cluster.plan("hold")
    worker_pass.tick(req["campaign_id"])
    job, = cluster.jobs().values()
    image.chmod(0o600)
    image.write_bytes(b"x" * image.stat().st_size)
    image.chmod(0o400)
    result = subprocess.run(["bash", job["script"]], env={"PATH": f"{cluster.bin}:/usr/bin:/bin"},
                            capture_output=True, text=True)
    assert result.returncode != 0
    assert not cluster.apptainer()


def test_asset_copy_does_not_hold_campaign_lock_or_spend_result_capacity(cluster, monkeypatch):
    from controller import asset_store, managed_assets
    from concurrent.futures import ThreadPoolExecutor

    started, proceed = threading.Event(), threading.Event()
    original = managed_assets.publish

    def paused(*args, **kwargs):
        started.set()
        assert proceed.wait(timeout=10)
        return original(*args, **kwargs)

    monkeypatch.setattr(managed_assets, "publish", paused)
    with ThreadPoolExecutor(1) as pool:
        transfer = pool.submit(asset_store.publish, [IMAGE], activate=True)
        try:
            assert started.wait(timeout=5)
            assert submit(cluster.declaration("prepare"))[0] == 202
            # The running copy keeps its 4096 bytes in home, so the next result reservation does not fit there.
            search = cluster.declaration("search")
            cluster.quota["home"] = (10_000_000, 0, 2 * search["result_bytes"] + 4095)
            cluster.quota["pi"] = (100, 80, 20)
            assert submit(search)[0] == 503
            cluster.quota["home"] = (10_000_000, 0, 2 * search["result_bytes"] + 4096)
            assert submit(search)[0] == 202
            cluster.catalog[IMAGE]["path"] = str(cluster.root / "new.img")
            cluster.configure()
        finally:
            proceed.set()
        with pytest.raises(ValueError, match="settings changed"):
            transfer.result()
    assert campaigns.settings()["managed_storage"]["assets"] == cluster.catalog


def test_ineligible_pi_only_blocks_declarations_using_unity_assets(cluster):
    durable_image(cluster)
    config = cluster.policy()
    config["pi"]["eligible"] = False
    cluster.configure(managed_storage=config)
    req = cluster.declaration("prepare")
    assert plan(req)[0] == submit(req)[0] == 503
    del req["assets"], req["asset_sha256"], req["tasks"][0]["container"]
    assert plan(req)[0] == 200 and submit(req)[0] == 202


def test_pinned_unity_origin_cannot_be_overridden_or_repointed_by_a_runner(cluster):
    image = durable_image(cluster)
    req = cluster.declaration("prepare")
    req["asset_sha256"][IMAGE] = "0" * 64
    cluster.shell.commands.clear()
    assert plan(req)[0] == submit(req)[0] == 409
    assert not cluster.shell.commands
    for field in ("path", "unity_root", "url"):
        config = cluster.policy()
        config["assets"] = {IMAGE: {**cluster.catalog[IMAGE], field: str(image)}}
        with pytest.raises(ValueError):
            cluster.configure(managed_storage=config)
