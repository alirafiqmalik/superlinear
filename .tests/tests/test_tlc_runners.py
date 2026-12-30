"""The command line and the output reader of the TLC runners. These tests need no Java and no TLC."""

import hashlib
import importlib.util
import io
import os
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
FORMAL = ROOT / ".tests" / "formal-verification"
WORKER_CONFIG = (FORMAL / "campaign_worker" / "MCCampaignWorker.cfg").read_text()
LANES_CONFIG = (FORMAL / "campaign_worker" / "MCClusterLanes.cfg").read_text()


@pytest.fixture
def runner():
    spec = importlib.util.spec_from_file_location("check_campaign_worker", FORMAL / "check_campaign_worker.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.mark.parametrize("script", ["check_campaign_worker.py", "check_campaign_storage.py"])
def test_keep_refuses_an_existing_directory_and_deletes_nothing(script, tmp_path):
    kept = tmp_path / "kept"
    kept.mkdir()
    (kept / "notes.txt").write_text("keep me")
    env = {**os.environ, "JAVA": str(tmp_path / "no-java"), "TLA2TOOLS_JAR": str(tmp_path / "no-jar")}
    result = subprocess.run([sys.executable, "-B", str(FORMAL / script), "--keep", str(kept)],
                            env=env, capture_output=True, text=True)
    assert result.returncode == 2
    assert "--keep must be a new directory" in result.stderr
    assert (kept / "notes.txt").read_text() == "keep me"


@pytest.mark.parametrize("line, config, expected", [
    ("Error: Invariant CapacityHeld is violated.", WORKER_CONFIG, ["CapacityHeld"]),
    ("Error: Invariant TypeOK is violated by the initial state:", WORKER_CONFIG, ["TypeOK"]),
    ("Error: Action property StagedWhileOpen is violated.", WORKER_CONFIG, ["StagedWhileOpen"]),
    ("Error: Property CancelFence is violated by the initial state:", WORKER_CONFIG, ["CancelFence"]),
    ("Error: Temporal properties were violated.", LANES_CONFIG, ["OthersDoNotWait"]),
    ("Error: Temporal properties were violated.", "PROPERTY Ends \\* a comment\nINVARIANT TypeOK\n", ["Ends"]),
    ("Model checking completed. No error has been found.", LANES_CONFIG, []),
])
def test_a_broken_rule_gets_its_own_name(runner, line, config, expected):
    assert runner.violated(f"Starting...\n{line}\nState 1: <Initial predicate>\n", config) == expected


def test_an_unnamed_property_among_several_matches_no_expected_rule(runner):
    broken = runner.violated("Error: Temporal properties were violated.\n", WORKER_CONFIG)
    assert broken == ["CancelFence or StagedWhileOpen"]


def test_a_cached_jar_with_a_wrong_checksum_is_replaced(runner, tmp_path, monkeypatch):
    good = b"the pinned jar"
    monkeypatch.delenv("TLA2TOOLS_JAR", raising=False)
    monkeypatch.setenv("XDG_CACHE_HOME", str(tmp_path))
    monkeypatch.setattr(runner, "TLC_SHA256", hashlib.sha256(good).hexdigest())
    monkeypatch.setattr(runner.urllib.request, "urlopen", lambda *args, **kwargs: io.BytesIO(good))
    cached = tmp_path / "unity-hpc" / f"tla2tools-{runner.TLC_VERSION}.jar"
    cached.parent.mkdir()
    cached.write_bytes(b"half a download")
    assert runner.tlc_jar().read_bytes() == good
    assert [path.name for path in cached.parent.iterdir()] == [cached.name]
