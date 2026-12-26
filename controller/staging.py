"""Stagers: upload the source and the assets of accepted campaigns to Unity, apart from the Worker pass.

An upload can take from seconds to an hour, so it never runs under the campaign lock. The journal
row "staging claim" is the only shared state. It keeps the campaign's storage counted and its
snapshot pinned while anything can still write, also after a cancel.

Each Stager owns one slot, a lock file. The slot bounds the uploads that run at once, also across
controller processes, and a claim whose slot lock is free has no living owner. The next holder of the
slot stops the local processes that are left and abandons the claim. Any Stager releases an abandoned
claim when its remote writers ended, so a claim never waits for the next upload of its slot.
"""

from __future__ import annotations

import fcntl
from contextlib import contextmanager
from functools import partial

from controller import campaign_lifecycle as lifecycle, campaign_store as store, campaigns, cluster_access, clusters, events, managed_storage
from controller.campaign_contract import CampaignError
from controller.campaign_slurm import stage_fences

BACKOFF_CAP_SECONDS = 600
REASONS = ("scratch capacity", "upload timed out", "asset verification failed", "lease unavailable", "upload failed")


def reason(error):
    """One of REASONS for a stored "stage: <detail>" error. Never the detail, which can name files."""
    text = error or ""
    if not text.startswith("stage: "):
        return "upload failed"
    text = text.lower()
    if any(word in text for word in ("quota", "capacity", "no space", "disk full")):
        return "scratch capacity"
    if "timed out" in text or "timeout" in text:
        return "upload timed out"
    if "lease" in text:
        return "lease unavailable"
    return "asset verification failed" if "asset" in text else "upload failed"


@contextmanager
def _owned(slot):
    """True while this caller holds the slot, or the "recovery" lock; False when another Stager has it."""
    directory = clusters.directory() / "locks"
    directory.mkdir(parents=True, exist_ok=True)
    with (directory / f"staging-{slot}.lock").open("a+b") as handle:
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            yield False
        else:
            yield True


def _recover(slot, adapter):
    """Abandon the claims that earlier uploads of this slot left, once their local processes ended.
    Then release each abandoned claim, of any slot, whose remote writers ended too."""
    def claims():
        return {identity: claim for identity, claim in store.staging_claims().items() if claim["mine"]}

    for identity, claim in claims().items():
        if claim["slot"] == slot and all(cluster_access.stop_group(*process) for process in claim["processes"]):
            store.abandon_staging(identity)
    if not any(claim["slot"] == store.ABANDONED for claim in claims().values()):
        return
    with _owned("recovery") as owned:
        for identity, claim in claims().items() if owned else ():
            if claim["slot"] != store.ABANDONED:
                continue
            try:
                stopped = (adapter or campaigns.slurm_adapter(store.read(identity))).writers_stopped(claim["fences"])
            except cluster_access.LoginClosed:
                continue  # The claim waits for the login. Other campaigns can upload.
            except Exception as exc:
                events.record("campaign-error", f"{identity}: staging claim: {exc}", ok=False, campaign_id=identity)
                continue
            if stopped:
                store.release_staging(identity)
                events.record("staging-claim-cleared", f"{identity}: every writer of a failed upload ended", campaign_id=identity)


def _next(slot, live, now):
    """Claim the first campaign in the queue that can use its upload, or None."""
    for identity in store.staging_queue(now):
        campaign = store.worker_read(identity)
        walltimes = [task["spec"]["resources"]["walltime_seconds"] for task in campaign["tasks"] if task["state"] == lifecycle.WAITING]
        if not walltimes:
            continue
        try:
            managed_storage.refresh_lease(campaign["spec"]["backend"], live["managed_storage"], now, min(walltimes))
        except CampaignError as exc:
            campaigns._campaign_failed(identity, "stage", exc)
            continue
        if store.claim_staging(identity, slot, now, stage_fences(campaign)):
            return campaign
    return None


def _failed(campaign, error, now):
    identity = campaign["id"]
    line = f"{identity}: stage: {error}"
    try:
        changed = store.record_stage_failure(identity, error, now, campaign["spec"]["backend"]["retry_backoff_seconds"],
                                             BACKOFF_CAP_SECONDS)
    except Exception:
        events.record("campaign-error", line, ok=False, campaign_id=identity)
        raise
    if changed or changed is None:
        events.record("campaign-error", line + (" (after a cancel)" if changed is None else ""), ok=False, campaign_id=identity)


def stage_next(slot=0, adapter=None, clock=None):
    """Recover this slot, then upload one campaign. Returns its id, or None when nothing was uploaded.
    A failure stays with its campaign, which waits for its backoff."""
    if cluster_access.login_closed():
        return None
    clock = campaigns.Clock() if clock is None else clock
    with _owned(slot) as owned:
        if not owned:
            return None
        _recover(slot, adapter)
        live = campaigns.settings()
        campaign = _next(slot, live, clock.wall()) if slot < live["max_concurrent_stagings"] else None
        if campaign is None:
            return None
        identity, started = campaign["id"], clock.monotonic()
        slurm = adapter or campaigns.slurm_adapter(campaign, live)
        try:
            with cluster_access.tracked(partial(store.add_staging_process, identity)):
                receipt = slurm.stage(campaign)
        except cluster_access.LoginClosed:
            _recover(slot, adapter)  # No backoff: the upload starts again when the login opens.
            return None
        except Exception as exc:
            _failed(campaign, str(exc) or type(exc).__name__, clock.wall())
            _recover(slot, adapter)
            return identity
        if store.record_staged(identity, {"elapsed_seconds": round(clock.monotonic() - started, 3), **receipt}):
            campaigns.pass_wanted.set()
        return identity


def run(stop, slot):
    """One Stager thread. It looks for work when a campaign is accepted, after each upload, and at each poll."""
    while not stop.is_set():
        seen = campaigns.upload_wanted.seen()
        try:
            uploaded = stage_next(slot)
        except Exception as exc:
            events.record("campaign-error", f"staging: {exc}", ok=False)
            uploaded = None
        if uploaded:
            campaigns.upload_wanted.set()
        else:
            campaigns.upload_wanted.wait(seen, campaigns.settings()["poll_seconds"])
