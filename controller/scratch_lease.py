"""Scratch transitions run under campaigns.lock. One rename publishes lease and index."""

import json
import re
import secrets
import shlex
import subprocess
import time
from pathlib import Path

from lib import paths
from controller import campaign_contract as contract, campaign_lifecycle as lifecycle
from controller import campaign_store as store, clusters, events, gpu_idle, hardware_class, storage_index

DAY = 86400


def record():
    try:
        return json.loads((clusters.directory() / "backend.json").read_text()).get("_lease", {})
    except FileNotFoundError:
        return {}


def status():
    state = record()
    return {k: state[k] for k in ("phase", "name", "reason", "idle_since", "proof") if k in state}


def _publish(settings, state):
    storage_index.parse(settings["storage_index"])
    paths.write_json(clusters.directory() / "backend.json", {**settings, "_lease": state})


def configure(settings, previous):
    state = record()
    enabled = settings["automatic_scratch"]
    if state.get("phase") == "manual":
        old = previous["managed_storage"]["scratch"]
        current = settings["managed_storage"].get("scratch", {})
        changed = any(current.get(k) != old[k] for k in ("path", "quota_pool", "quota_anchor", "eligible"))
        if changed or not enabled or any(settings[k] != previous[k] for k in ("ssh_host", "ssh_identity", "account")):
            _, reason = _inventory(previous, time.time(), manual=True)
            if reason:
                raise contract.CampaignError("protected manual scratch: " + reason)
    if state.get("phase") in ("active", "allocating", "releasing"):
        if not enabled or any(settings[k] != previous[k] for k in ("ssh_host", "ssh_identity", "account")):
            raise contract.CampaignError("cannot detach an automatic scratch lease")
        if settings["managed_storage"].get("scratch") != previous["managed_storage"]["scratch"]:
            raise contract.CampaignError("automatic scratch identity is controller-owned")
    if enabled:
        scratch = settings["managed_storage"].get("scratch")
        pools = settings["storage_index"].get("pools", {})
        if not scratch or scratch["margin_seconds"] < DAY:
            raise contract.CampaignError("automatic scratch needs managed storage and a 24-hour margin")
        key = scratch["quota_pool"]
        if not any(p.get("remote_root") for n, p in pools.items() if n != key):
            raise contract.CampaignError("automatic scratch requires a persistent index root")
        pool = pools.get(key)
        if scratch["eligible"]:
            if (not pool or pool.get("roots") != [scratch["path"]] or pool.get("kind") != "personal"
                    or pool.get("remote_root") != scratch["path"] or pool.get("quota_path") != scratch["quota_anchor"]):
                raise contract.CampaignError("scratch index differs from the lease")
        elif pool:
            raise contract.CampaignError("remove the inactive scratch pool from the index")
        if not re.fullmatch(r"/scratch[0-9]*/workspace/[^/]+", scratch["quota_anchor"]):
            raise contract.CampaignError("automatic scratch needs a site workspace anchor")
        if state.get("phase") not in ("active", "allocating", "releasing"):
            protected = state.get("protected")
            state = {"retired": state.get("retired", []), "phase": "manual" if scratch["eligible"] else "idle"}
            if scratch["eligible"]:
                state["reason"] = "existing manual allocation protected"
                state["protected"] = store.at_root(scratch["path"]) if protected is None else protected
    else:
        state = {"retired": state["retired"]} if state.get("retired") else {}
    if state:
        settings["_lease"] = state


def _call(command, action, state, **extra):
    request = {k: state[k] for k in ("name", "token", "parent", "proof", "approved_expiry") if k in state}
    program = Path(__file__).with_name("scratch_site.py").read_text()
    args = ["python3", "-I", "-B", "-S", "-c", program, action]
    try:
        result = command(shlex.join(args), timeout=75, input=json.dumps({**request, **extra}))
        if result.returncode:
            raise contract.Unavailable("scratch " + action + " unconfirmed: " + result.stderr.strip()[-180:])
        return json.loads(result.stdout)
    except contract.Unavailable:
        raise
    except (OSError, ValueError, subprocess.SubprocessError) as exc:
        raise contract.Unavailable("scratch " + action + " unconfirmed, retry to reconcile") from exc


def _ended_by_site(settings, command):
    """The site removes an expired workspace. The proof of absence ends the lease here, so new work can start.
    The caller holds storage_index._lock."""
    scratch = settings["managed_storage"]["scratch"]
    if (scratch["expires_at"] > time.time() or storage_index.busy()
            or _call(command, "absent", {}, anchor=scratch["quota_anchor"]) != {"absent": True}):
        return False
    _retire(settings, "the site removed the expired workspace")
    events.record("scratch-expiry", "the site removed the expired workspace, so its lease ended", ok=False)
    return True


def _retire(settings, reason):
    scratch = settings["managed_storage"]["scratch"]
    retired_leases = record().get("retired", []) + [[scratch[k] for k in ("path", "quota_anchor", "quota_pool")]]
    scratch.update(eligible=False, expires_at=1)
    settings["storage_index"]["pools"].pop(scratch["quota_pool"], None)
    _publish(settings, {"phase": "idle", "retired": retired_leases, "reason": reason})


def ensure(settings, command):
    state = record()
    scratch = settings["managed_storage"]["scratch"]
    phase = state.get("phase")
    if phase == "manual":
        if time.time() < scratch["expires_at"]:
            return scratch
        inventory, reason = _inventory(settings, time.time(), manual=True)
        if reason:
            raise contract.Unavailable("protected manual scratch: " + reason)
        with storage_index._lock:
            if not _ended_by_site(settings, command):
                raise contract.Unavailable("check the existing manual workspace and its expiry")
    elif phase == "active" and scratch["expires_at"] <= time.time():
        with storage_index._lock:
            _ended_by_site(settings, command)
    state = record()
    phase = state.get("phase")
    if phase == "releasing":
        raise contract.Unavailable("scratch release in progress, retry after reconciliation")
    if phase == "idle":
        state.update(phase="allocating", name="unityctl-" + secrets.token_hex(10),
                     token=secrets.token_hex(32), parent=str(Path(scratch["quota_anchor"]).parent))
        _publish(settings, state)
    elif phase not in ("allocating", "active"):
        raise contract.Unavailable("automatic scratch state missing")
    result = _call(command, "allocate" if state["phase"] == "allocating" else "inspect", state)
    proof = result["proof"]
    anchor = proof["anchor"]
    if anchor != state["parent"] + "/" + proof["owner"] + "-" + state["name"] or proof != state.get("proof", proof):
        raise contract.Unavailable("scratch ownership changed")
    scratch.update(path=anchor + "/controller", quota_anchor=anchor, eligible=True, expires_at=result["expires_at"])
    settings["storage_index"]["pools"][scratch["quota_pool"]] = {
        "kind": "personal", "roots": [scratch["path"]], "remote_root": scratch["path"],
        "quota_path": anchor, "headroom_bytes": scratch["headroom_bytes"]}
    state.update(phase="active", proof=proof, reason="awaiting idle check")
    if scratch["expires_at"] > time.time() + scratch["margin_seconds"] + DAY:
        state.pop("warned", None)
    state.pop("idle_since", None)
    _publish(settings, state)
    return scratch


def _inventory(settings, now, *, manual=False):
    scratch = settings["managed_storage"]["scratch"]
    grace = storage_index.parse(settings["storage_index"])["reclaim_grace_hours"] * 3600
    inventory = {"campaigns": {}, "outputs": {}, "jobs": {}, "attempts": {}, "sources": [], "assets": [], "grace": grace}
    copies = []
    claims = store.staging_claims()
    for identity in store.at_root(scratch["path"]):
        if identity in claims:
            return None, f"{identity} upload in progress"
        campaign = store.read(identity)
        backend = campaign["spec"]["backend"]
        policy = backend.get("managed_storage")
        if not policy or campaign["state"] not in lifecycle.CAMPAIGN_TERMINAL:
            return None, f"{identity} unfinished or unmanaged"
        if any(t["state"] not in lifecycle.TERMINAL for t in campaign["tasks"]):
            return None, f"{identity} task unresolved"
        records = {(r["task_id"], r["attempt"]): r for r in campaign["result_archives"]}
        files = {t["task_id"]: {} for t in campaign["tasks"]}
        inventory["outputs"][identity] = files
        inventory["attempts"][identity] = {t["task_id"]: t["attempt"] for t in campaign["tasks"]}
        inventory["jobs"][identity] = [a["job_name"] for a in campaign["attempts"]]
        for attempt in campaign["attempts"]:
            number = attempt["attempt"]
            for path in (hardware_class.hardware_evidence(number), hardware_class.gpu_samples(number), gpu_idle.evidence(number)):
                files[attempt["task_id"]][path] = None
            record = records.get((attempt["task_id"], attempt["attempt"]))
            if attempt["state"] in (lifecycle.REJECTED, lifecycle.CANCELLED) and not attempt["job_id"]:
                continue
            retry_ended = (attempt["state"] in lifecycle.SLURM_TERMINAL
                           and (attempt.get("observation") or {}).get("state") == attempt["state"])
            if not record or (attempt["state"] not in lifecycle.TERMINAL and not retry_ended):
                return None, f"{identity} unresolved attempt or missing receipt"
        for item in records.values():
            local = policy.get("result_storage") == "local"
            published = "local_verified" if local else "verified"
            if item["state"] not in (published, "reclaimed", "empty"):
                return None, f"{identity} archive {item['state']}"
            if not local and any(f.get("recovery") for f in item["manifest"]):
                return None, f"{identity} recovery copy needs review"
            if item["state"] == published:
                if manual or now < item["updated"] + policy["drive"]["retention_seconds"]:
                    return None, f"{identity} result retention"
                for entry in item["manifest"]:
                    if local:
                        copies.append((item, entry))
                    files[item["task_id"]][entry["path"]] = entry["sha256"]
        digest = campaign["spec"]["bundle_manifest"]["sha256"]
        inventory["campaigns"][identity] = digest
        inventory["sources"].append(digest)
        inventory["assets"].extend(a["sha256"] for a in backend.get("assets", []) if "unity_root" not in a)
    return {**inventory, "copies": copies}, ""


def _damaged(copies):
    """The first campaign whose local result no longer matches its receipt. This reads every byte of the
    results, so the caller asks only when nothing else holds the lease."""
    from controller import result_archive
    for item, entry in copies:
        try:
            result_archive._verify(result_archive._local(item) / entry["path"], entry)
        except (ValueError, OSError):
            return item["campaign_id"]
    return None


def retired(scratch):
    return [scratch[k] for k in ("path", "quota_anchor", "quota_pool")] in record().get("retired", [])


def maintain(*, working=False):
    """One check of the lease in each Worker pass. status() shows the reason that holds it.
    A failure raises once, and again only when its text changes."""
    from controller import asset_store, campaigns, result_archive
    if not campaigns.settings()["automatic_scratch"]:
        return
    with campaigns.lock():
        settings = campaigns.settings()
        state = record()
        if not settings["automatic_scratch"] or state.get("phase") == "idle":
            return
        scratch = settings["managed_storage"]["scratch"]
        command = campaigns.slurm_adapter(live=settings).command
        now = time.time()

        def hold(reason):
            if state.get("reason") != reason:
                state["reason"] = reason
                _publish(settings, state)

        try:
            if state["phase"] == "allocating":
                if working:
                    return
                ensure(settings, command)
                return
            if state["phase"] == "manual":
                if now + scratch["margin_seconds"] + DAY >= scratch["expires_at"] and not state.get("warned"):
                    events.record("scratch-expiry", "check protected manual scratch and its cleanup obligations", ok=False)
                    state["warned"] = True
                    hold("manual allocation approaching expiry")
                return
            if state["phase"] not in ("active", "releasing"):
                raise contract.Unavailable("missing scratch state")
            if now + scratch["margin_seconds"] + DAY >= scratch["expires_at"] and not state.get("warned"):
                state["warned"] = True
                _publish(settings, state)
                events.record("scratch-expiry", "renew the same workspace before expiry", ok=False)
            if working:
                state.pop("idle_since", None)
                return hold("unfinished campaigns")
            inventory, reason = _inventory(settings, now)
            if reason:
                state.pop("idle_since", None)
                return hold(reason)
            if state["phase"] == "active" and now + scratch["margin_seconds"] + DAY < scratch["expires_at"]:
                if asset_store.waiting(settings, set(inventory["assets"])):
                    return hold("assets wait for their persistent copy")
                idle = settings["scratch_idle_seconds"]
                if idle and now < state.setdefault("idle_since", now) + idle:
                    return hold("idle grace")
            with result_archive._exclusive("staging.lock") as staging, result_archive._exclusive("drive.lock") as drive, \
                    result_archive._exclusive("checkpoints.lock") as checkpoints, storage_index._lock:
                if not (staging and drive and checkpoints) or storage_index.busy():
                    return hold("transfer or storage operation in progress")
                copies = inventory.pop("copies")
                if state["phase"] == "active":
                    if _ended_by_site(settings, command):
                        return
                    check = _call(command, "check", state, inventory=inventory)
                    if check == {"hold": "source cache grace"}:
                        return hold(check["hold"])
                    if check != {"ready": True}:
                        raise contract.Unavailable("scratch preflight unconfirmed")
                damaged = _damaged(copies)
                if damaged and _call(command, "absent", {}, anchor=scratch["quota_anchor"]) != {"absent": True}:
                    return hold(f"{damaged} local result failed verification")
                if state["phase"] == "active":
                    state.update(phase="releasing", reason="release pending")
                    _publish(settings, state)
                if _call(command, "release", state, inventory=inventory) != {"released": True}:
                    raise contract.Unavailable("scratch release unconfirmed")
                _retire(settings, "released")
        except contract.Unavailable as exc:
            if state.get("reason") != str(exc):
                hold(str(exc))
                raise


def approve_manual(anchor, inode, expiry, required):
    """Explicit operator handover after external cleanup. No release in this call."""
    from controller import campaigns
    with campaigns.lock():
        settings = campaigns.settings()
        state = record()
        scratch = settings["managed_storage"]["scratch"]
        if not settings["automatic_scratch"] or state.get("phase") != "manual":
            raise contract.CampaignError("expected a protected manual lease")
        if (anchor != scratch["quota_anchor"] or anchor + "/controller" != scratch["path"]
                or expiry != scratch["expires_at"] or expiry <= time.time()):
            raise contract.CampaignError("manual scratch identity changed")
        owner, sep, suffix = Path(anchor).name.partition("-unityctl-")
        if not sep or not owner or not suffix:
            raise contract.CampaignError("expected a named controller workspace")
        if not required or not set(state.get("protected", [])).issubset(required):
            raise contract.CampaignError("manual handover omits protected campaigns")
        claims = store.staging_claims()
        if any(claim["remote_root"] == scratch["path"] for claim in claims.values()):
            raise contract.CampaignError("an upload claim on this scratch root is still held")
        for identity in required:
            campaign = store.read(identity)
            if (identity in claims or campaign["spec"]["backend"]["remote_root"] != scratch["path"]
                    or campaign["state"] not in lifecycle.CAMPAIGN_TERMINAL
                    or not campaign.get("result_archives")
                    or any(item["state"] != "reclaimed" for item in campaign["result_archives"])):
                raise contract.CampaignError(f"{identity} cleanup incomplete")
        state.update(name="unityctl-" + suffix, parent=str(Path(anchor).parent), approved_expiry=expiry,
                     proof={"owner": owner, "anchor": anchor, "inode": inode})
        reply = _call(campaigns.slurm_adapter(live=settings).command, "inspect", state)
        if reply != {"proof": state["proof"], "expires_at": expiry}:
            raise contract.Unavailable("manual scratch handover unconfirmed")
        state.update(phase="active", reason="manual cleanup confirmed, pending idle checks")
        _publish(settings, state)


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser(description="Authorize idle release of one verified manual lease")
    parser.add_argument("--approve-manual", required=True, metavar="ANCHOR")
    parser.add_argument("--inode", type=int, required=True)
    parser.add_argument("--expiry", type=int, required=True)
    parser.add_argument("--reclaimed", nargs="+", required=True, metavar="CAMPAIGN")
    args = parser.parse_args()
    approve_manual(args.approve_manual, args.inode, args.expiry, args.reclaimed)
