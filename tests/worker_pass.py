"""One upload round and one Worker pass, in the order that the controller's threads reach by themselves."""
from unittest.mock import patch

from controller import campaign_store as store, campaigns, staging


def tick(identity=None, adapter=None, clock=None):
    queue = store.staging_queue
    with patch.object(store, "staging_queue", lambda now: [c for c in queue(now) if identity in (None, c)]):
        while staging.stage_next(adapter=adapter, clock=clock):
            pass
    return campaigns.tick(identity, adapter, clock)
