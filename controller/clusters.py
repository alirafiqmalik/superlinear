"""The configured clusters, and the one that this thread serves.

Each cluster has a lane: its own settings, hardware catalog, limits, locks, Worker, Stagers, and result
threads. A cluster that does not answer holds back only its own lane.

A thread serves one cluster at a time. Its settings, catalog, locks, and journal queries are those of
this cluster, so no function passes the cluster on. Outside a lane() block a thread serves the default
cluster, whose files are in the controller directory. Each other cluster has a directory below `clusters`.
"""

from __future__ import annotations

import threading
from contextlib import contextmanager

from lib import paths
from controller.campaign_contract import CampaignError

_lane = threading.local()


def current():
    """The name of the cluster that this thread serves, or None for the default cluster."""
    return getattr(_lane, "cluster", None)


def directory():
    """The settings, catalog, and locks of this thread's cluster."""
    return paths.controller_dir() / "clusters" / current() if current() else paths.controller_dir()


def others():
    """The configured clusters without the default one."""
    return sorted(path.parent.name for path in (paths.controller_dir() / "clusters").glob("*/backend.json"))


@contextmanager
def lane(cluster=None):
    """Serve this cluster inside the block: a name from others(), or None for the default cluster."""
    previous = current()
    _lane.cluster = cluster
    try:
        yield
    finally:
        _lane.cluster = previous


def names():
    """Every configured cluster, the default one first."""
    from controller import campaigns
    with lane():
        return [campaigns.settings()["ssh_host"], *others()]


def find(name):
    """The lane() argument for a configured cluster that a caller names."""
    configured = names()
    if name not in configured:
        raise CampaignError(f"cluster {name!r} is not configured; this controller uses {', '.join(map(repr, configured))}")
    return None if name == configured[0] else name


def of(backend):
    """The cluster that serves a campaign, from its frozen backend. The default cluster also serves an SSH
    alias that is not configured any more. It runs no laneless campaign: the queries of its lane skip them."""
    host = backend["ssh_host"]
    return host if host in others() else None


def laneless(backend):
    """True when the campaign needs a manual login to a cluster that is not configured any more. No lane runs it.
    It waits, and goes on when the cluster is configured again."""
    return bool(backend.get("manual_login")) and backend["ssh_host"] not in names()
