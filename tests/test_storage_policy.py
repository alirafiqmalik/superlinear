import json
import shlex
import subprocess
import threading
from http.server import ThreadingHTTPServer
from pathlib import Path

import pytest

from controller import campaigns, managed_storage, serve, storage_policy
from controller.campaign_contract import CampaignError

GB = 10**9


@pytest.fixture
def backend(tmp_data_dir):
    def location(pool, anchor):
        return dict(path=anchor + "/controller", quota_anchor=anchor, quota_pool=pool,
                    headroom_bytes=0, eligible=True)

    home = location("personal", "/home/operator")
    pi = location("pi", "/work/group/operator")
    scratch = dict(location("scratch", "/scratch4/workspace/operator-template"),
                   eligible=False, expires_at=1, margin_seconds=86400)
    pools = {"pi": {"roots": [pi["quota_anchor"]], "remote_root": pi["path"]},
             "personal": {"roots": [home["path"]], "kind": "personal", "headroom_bytes": 10 * GB}}
    return campaigns.configure({"automatic_scratch": True, "storage_index": {"pools": pools},
                                "managed_storage": {"home": home, "pi": pi, "scratch": scratch,
                                                    "drive": {"folder_id": "fixture_folder", "retention_seconds": 0}}})


def test_policy_cli_changes_live_placement_and_preserves_unrelated_settings(backend, tmp_path):
    def quotas(command, *, timeout):
        # A large home pool distinguishes a fixed 30 GB floor from a 10% floor.
        values = {"home": (500, 400, 100), "pi": (1000, 700, 300), "scratch": (1000, 0, 1000)}
        line = " ".join(str(n * GB) for n in values[shlex.split(command)[-1]])
        return subprocess.CompletedProcess(command, 0, line, "")

    def placement(size):
        config = managed_storage.parse(campaigns.settings()["managed_storage"])
        config["scratch"].update(eligible=True, expires_at=2**40)
        selected = managed_storage.select(config, 1, size, [], {"personal": 5 * GB}, {}, quotas)
        return selected["results"]["quota_pool"]

    with ThreadingHTTPServer(("127.0.0.1", 0), serve.Handler) as server:
        def cli(*args):
            script = Path(__file__).resolve().parents[1] / "scripts/hpc-storage"
            return json.loads(subprocess.check_output(
                [script, "--url", f"http://127.0.0.1:{server.server_port}", "policy", *args], timeout=10))

        thread = threading.Thread(target=server.serve_forever)
        thread.start()
        try:
            before = cli()
            assert before["home_buffer_percent"] == 10
            assert before["scratch_idle_seconds"] == before["reclaim_grace_hours"] == 0
            assert placement(65 * GB) == "pi"
            fixed = cli("--home-buffer-gb", "30")
            assert fixed == dict(before, home_buffer_percent=0, home_headroom_bytes=30 * GB)
            assert placement(65 * GB) == "personal"
            assert placement(65 * GB + 1) == "pi"
            current = campaigns.settings()
            assert current["storage_index"]["pools"]["personal"]["headroom_bytes"] == 30 * GB
            assert current["managed_storage"]["scratch"] == backend["managed_storage"]["scratch"]
            assert current["managed_storage"]["drive"] == backend["managed_storage"]["drive"]
            assert cli("--home-buffer-percent", "10") == before
            config = tmp_path / "policy.json"
            config.write_text(json.dumps(dict(fixed, scratch_idle_seconds=90, reclaim_grace_hours=2)))
            edited = cli("--file", config)
            assert edited == cli() == json.loads(config.read_text())
            assert cli("--idle-seconds", "0", "--cache-grace-hours", "0", "--retention-seconds", "0") == fixed
        finally:
            server.shutdown()
            thread.join()


@pytest.mark.parametrize("change", [
    {"reclaim_grace_hours": -1}, {"scratch_idle_seconds": True},
    {"home_buffer_percent": 100}, {"result_retention_seconds": 2**32},
    {"scratch_margin_seconds": 300}, {"poll_seconds": 0}, {"unknown": 5},
])
def test_invalid_partial_update_is_atomic(backend, change):
    previous = storage_policy.read(campaigns.settings())
    with pytest.raises(CampaignError):
        campaigns.update_storage_policy({"home_headroom_bytes": 30 * GB, **change})
    assert storage_policy.read(campaigns.settings()) == previous
