"""Editable numeric settings for managed placement and cleanup."""

from controller import campaign_contract as contract, managed_storage, storage_index


def read(settings):
    managed = managed_storage.parse(settings["managed_storage"])
    if not managed:
        raise contract.CampaignError("configure managed storage before editing its policy")
    return {
        "home_headroom_bytes": managed["home"]["headroom_bytes"],
        "home_buffer_percent": managed["home"]["buffer_percent"],
        "pi_headroom_bytes": managed["pi"]["headroom_bytes"],
        "scratch_headroom_bytes": managed["scratch"]["headroom_bytes"],
        "scratch_margin_seconds": managed["scratch"]["margin_seconds"],
        "result_retention_seconds": managed["drive"]["retention_seconds"],
        "reclaim_grace_hours": storage_index.parse(settings["storage_index"])["reclaim_grace_hours"],
        "scratch_idle_seconds": settings["scratch_idle_seconds"],
        "asset_idle_seconds": settings["asset_idle_seconds"],
        "poll_seconds": settings["poll_seconds"],
    }


def update(settings, changes):
    """Edit a fresh settings snapshot under campaigns.lock. The backend validates before saving."""
    current = read(settings)
    if not changes or changes.keys() - current.keys():
        raise contract.CampaignError("provide only the numeric fields listed by hpc-storage policy")
    if any(type(v) is not int or v < 0 for v in changes.values()):
        raise contract.CampaignError("storage limits must be nonnegative integers")
    managed = settings["managed_storage"]
    index = settings["storage_index"]
    for role in ("home", "pi", "scratch"):
        key = role + "_headroom_bytes"
        if key in changes:
            location = managed[role]
            location["headroom_bytes"] = changes[key]
            pool = index.get("pools", {}).get(location["quota_pool"])
            if pool is not None:
                pool["headroom_bytes"] = changes[key]
    if "home_buffer_percent" in changes:
        managed["home"]["buffer_percent"] = changes["home_buffer_percent"]
    if "scratch_margin_seconds" in changes:
        managed["scratch"]["margin_seconds"] = changes["scratch_margin_seconds"]
    if "result_retention_seconds" in changes:
        managed.setdefault("drive", {})["retention_seconds"] = changes["result_retention_seconds"]
    if "reclaim_grace_hours" in changes:
        index["reclaim_grace_hours"] = changes["reclaim_grace_hours"]
    for key in ("scratch_idle_seconds", "asset_idle_seconds", "poll_seconds"):
        if key in changes:
            settings[key] = changes[key]
