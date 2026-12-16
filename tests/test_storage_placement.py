import shlex
import subprocess
import threading
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace

import pytest

from controller import campaigns, campaign_contract, campaign_store as store, cluster_access
from controller.campaign_contract import CampaignError
from controller.campaign_slurm import SlurmAdapter


def location(path, *, anchor=None, pool="shared", headroom=10, job_io=True):
    return {"path": path, "quota_anchor": anchor or path, "quota_pool": pool,
            "headroom_bytes": headroom, "job_io": job_io}


@pytest.fixture
def declaration(tmp_data_dir, tmp_path):
    source = tmp_path / "source"
    source.mkdir()
    (source / "input.txt").write_text("0123456789")
    campaigns.configure({"account": "pi_test", "remote_root": "/work/legacy"})
    return {"schema_version": 1, "campaign_id": "study", "bundle": {"path": str(source)},
            "tasks": [{"task_id": "task", "argv": ["true"], "outputs": ["result"]}]}


class QuotaTransport:
    def __init__(self, replies):
        self.replies = replies
        self.probes = []

    def run(self, command, *, timeout, input=None):
        assert 0 < timeout <= 15 and input is None
        anchor, path = shlex.split(command)[-2:]
        self.probes.append((anchor, path))
        reply = self.replies[path]
        if isinstance(reply, Exception):
            raise reply
        if reply == "permission":
            return subprocess.CompletedProcess(command, 1, "", "permission denied")
        return subprocess.CompletedProcess(command, 0, str(reply) + "\n", "")


def use_transport(monkeypatch, transport):
    monkeypatch.setattr(campaigns, "SlurmAdapter", lambda settings: SlurmAdapter(settings, transport=transport))


def test_acceptance_uses_the_first_fitting_job_io_location(declaration, monkeypatch):
    transport = QuotaTransport({"/work/a/too-small": 69, "/work/denied": "permission",
                                "/work/timed-out": subprocess.TimeoutExpired("probe", 12),
                                "/work/unknown": "-", "/work/fit": 70})
    use_transport(monkeypatch, transport)
    campaigns.configure({"remote_root": "", "storage_locations": [
        location("/work/disabled", job_io=False),
        location("/work/a/too-small", anchor="/work/a"),
        location("/work/denied"),
        location("/work/timed-out"),
        location("/work/unknown"),
        location("/work/fit", pool="fit"),
        location("/work/later", pool="later"),
    ]})
    accepted = campaigns.create({**declaration, "storage_bytes": 60})
    assert accepted["spec"]["backend"]["remote_root"] == "/work/fit"
    assert accepted["spec"]["backend"]["quota_pool"] == "fit"
    assert accepted["spec"]["storage_bytes"] == 60
    assert transport.probes == [
        ("/work/a", "/work/a/too-small"), ("/work/denied", "/work/denied"),
        ("/work/timed-out", "/work/timed-out"), ("/work/unknown", "/work/unknown"),
        ("/work/fit", "/work/fit"),
    ]


def test_shared_pool_reservations_survive_config_change_and_release_on_cancel(declaration, monkeypatch):
    transport = QuotaTransport({"/work/first": 100, "/work/alias": 100, "/work/separate": 100})
    use_transport(monkeypatch, transport)
    campaigns.configure({"storage_locations": [location("/work/first")]})
    first = {**declaration, "storage_bytes": 60}
    campaigns.create(first)
    campaigns.configure({"storage_locations": [location("/work/alias"), location("/work/separate", pool="other")]})

    retry = campaigns.create(first)
    assert retry["idempotent"] and retry["spec"]["backend"]["remote_root"] == "/work/first"
    assert transport.probes == [("/work/first", "/work/first")]
    second = campaigns.create({**first, "campaign_id": "second", "storage_bytes": 30})
    assert second["spec"]["backend"]["remote_root"] == "/work/alias"
    fallback = campaigns.create({**first, "campaign_id": "fallback"})
    assert fallback["spec"]["backend"]["remote_root"] == "/work/separate"
    assert campaigns.cancel("study", adapter=SimpleNamespace(cancel=lambda _: None))["state"] == "cancelled"
    released = campaigns.create({**first, "campaign_id": "after-cancel"})
    assert released["spec"]["backend"]["remote_root"] == "/work/alias"


def test_policy_preserves_legacy_retries_and_planning_stays_read_only(declaration, monkeypatch):
    assert campaigns.create(declaration)["spec"]["backend"]["remote_root"] == "/work/legacy"
    transport = QuotaTransport({})
    use_transport(monkeypatch, transport)
    campaigns.configure({"remote_root": "", "storage_locations": [location("/work/a")]})
    retry = campaigns.create(declaration)
    assert retry["idempotent"] and retry["spec"]["backend"]["remote_root"] == "/work/legacy"
    assert campaigns.plan({**declaration, "campaign_id": "plan", "storage_bytes": 60})["campaign_id"] == "plan"
    assert not store.root("plan").exists()
    for budget in ({}, {"storage_bytes": 9}):
        with pytest.raises(CampaignError, match="cover the 10-byte bundle"):
            campaigns.create({**declaration, **budget, "campaign_id": "new"})
    assert transport.probes == []
    assert not store.root("new").exists()


def test_legacy_metadata_named_storage_bytes_does_not_prevent_a_retry(declaration, monkeypatch):
    request = {**declaration, "storage_bytes": "estimate to be supplied"}
    spec = campaign_contract.validate(request, check_storage=False)
    bundle = campaign_contract.inventory(spec["bundle"])
    fingerprint = campaign_contract.digest({"spec": spec, "source_sha256": bundle["sha256"]})
    spec.update(bundle_manifest=bundle, backend=campaigns.settings())
    store.accept("study", spec, fingerprint, [], {"source_sha256": bundle["sha256"], "task_count": 1})

    use_transport(monkeypatch, QuotaTransport({}))
    campaigns.configure({"storage_locations": [location("/work/first")]})
    assert campaigns.create(request)["idempotent"]
    with pytest.raises(CampaignError, match="storage_bytes"):
        campaigns.create({**request, "campaign_id": "new"})


@pytest.mark.parametrize("budget", [0, -1, True, None, 1.5, "60"])
def test_storage_budget_must_be_a_positive_integer(declaration, budget):
    with pytest.raises(CampaignError, match="storage_bytes"):
        campaigns.create({**declaration, "storage_bytes": budget})


@pytest.mark.parametrize("locations", [
    {},
    [{"path": "/work/a"}],
    [{**location("/work/a"), "typo": True}],
    [location("//work/a")],
    [location("/work//a")],
    [location("/work/a/")],
    [location("/work/./a")],
    [location("/work/a/../b")],
    [location("/work/a b")],
    [location("work/a")],
    [location("/")],
    [location("/work/abc", anchor="/work/a")],
    [location("/work/a", pool="")],
    [location("/work/a", headroom=-1)],
    [location("/work/a", headroom=True)],
    [location("/work/a", job_io=1)],
    [location("/work/a"), location("/work/a", pool="other")],
    [location("/work/a/first", anchor="/work/a"), location("/work/a/second", anchor="/work/a", pool="other")],
    [location("/work/a"), location("/work/b", headroom=1)],
])
def test_invalid_location_policy_is_rejected(declaration, locations):
    with pytest.raises(CampaignError, match="storage_locations"):
        campaigns.configure({"storage_locations": locations})
    assert campaigns.settings()["storage_locations"] == []


def test_no_fit_leaves_no_campaign_or_bundle(declaration, monkeypatch):
    transport = QuotaTransport({"/work/a": 69, "/work/b": "permission"})
    use_transport(monkeypatch, transport)
    campaigns.configure({"storage_locations": [location("/work/a"), location("/work/b")]})
    with pytest.raises(CampaignError, match=r"/work/a: 59 bytes available.*?/work/b: could not verify"):
        campaigns.create({**declaration, "storage_bytes": 60})
    assert not store.root("study").exists()
    assert store.listing() == []


def test_concurrent_acceptance_cannot_overbook_a_pool(declaration, monkeypatch):
    first_probe = threading.Event()
    second_probe = threading.Event()
    release = threading.Event()

    class BlockingQuotaTransport(QuotaTransport):
        def run(self, *args, **kwargs):
            reply = super().run(*args, **kwargs)
            if len(self.probes) == 1:
                first_probe.set()
                assert release.wait(5)
            else:
                second_probe.set()
            return reply

    use_transport(monkeypatch, BlockingQuotaTransport({"/work/a": 100}))
    campaigns.configure({"storage_locations": [location("/work/a")]})
    with ThreadPoolExecutor(max_workers=2) as executor:
        first = executor.submit(campaigns.create, {**declaration, "storage_bytes": 60})
        assert first_probe.wait(5)
        started = threading.Event()

        def accept_second():
            started.set()
            return campaigns.create({**declaration, "campaign_id": "second", "storage_bytes": 60})

        second = executor.submit(accept_second)
        try:
            assert started.wait(5)
            assert not second_probe.wait(0.1)
        finally:
            release.set()
        assert first.result()["id"] == "study"
        with pytest.raises(CampaignError, match="30 bytes available"):
            second.result()
    assert not store.root("second").exists()


def test_local_probe_rejects_symlinks_and_accepts_missing_base_without_creating_it(declaration, tmp_path, monkeypatch):
    anchor = tmp_path / "anchor"
    anchor.mkdir()
    outside = tmp_path / "outside"
    outside.mkdir()
    (anchor / "escape").symlink_to(outside, target_is_directory=True)
    (anchor / "dangling").symlink_to(outside / "missing", target_is_directory=True)
    (anchor / "file").touch()
    alias = tmp_path / "alias"
    alias.symlink_to(anchor, target_is_directory=True)
    use_transport(monkeypatch, cluster_access.LocalShell())
    campaigns.configure({"storage_locations": [
        location(str(alias / "nested"), anchor=str(alias)),
        location(str(anchor / "escape" / "nested"), anchor=str(anchor)),
        location(str(anchor / "dangling"), anchor=str(anchor)),
        location(str(anchor / "file" / "nested"), anchor=str(anchor)),
        location(str(anchor / "new" / "nested"), anchor=str(anchor)),
    ]})
    accepted = campaigns.create({**declaration, "storage_bytes": 60})
    assert accepted["spec"]["backend"]["remote_root"] == str(anchor / "new" / "nested")
    assert sorted(p.name for p in anchor.iterdir()) == ["dangling", "escape", "file"]
    assert list(outside.iterdir()) == []


def test_staging_rechecks_a_selected_location_before_creating_remote_files(declaration, tmp_path, monkeypatch):
    anchor = tmp_path / "owned"
    anchor.mkdir()
    candidate = anchor / "campaign-data"
    outside = tmp_path / "outside"
    outside.mkdir()

    use_transport(monkeypatch, cluster_access.LocalShell())
    campaigns.configure({"storage_locations": [location(str(candidate), anchor=str(anchor))]})
    accepted = campaigns.create({**declaration, "storage_bytes": 60})
    candidate.symlink_to(outside, target_is_directory=True)

    with pytest.raises(RuntimeError, match="remote source cache readiness failed"):
        campaigns.slurm_adapter(accepted).stage(accepted)
    assert list(outside.iterdir()) == []
