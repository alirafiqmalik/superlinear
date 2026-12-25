"""A declaration names its cluster; the controller fits it to the configured cluster."""
import copy
import json

import pytest

from controller import campaign_store as store, campaigns
from controller.campaign_contract import CampaignError
from controller.http import Request, handle
from test_campaigns import setup  # noqa: F401


@pytest.mark.parametrize("operation", [campaigns.plan, campaigns.create])
@pytest.mark.parametrize("cluster", ["deltaai", "", None, ["unity"]])
def test_an_unknown_cluster_is_refused_with_the_configured_name(setup, operation, cluster):
    spec, _ = setup
    with pytest.raises(CampaignError, match="is not configured; this controller uses 'unity'"):
        operation({**spec, "cluster": cluster})
    with pytest.raises(FileNotFoundError):
        store.read("study")


def test_the_configured_cluster_is_accepted_and_the_plan_names_it(setup):
    spec, _ = setup
    assert campaigns.plan(spec)["cluster"] == "unity"
    assert campaigns.create({**spec, "cluster": "unity"})["spec"]["cluster"] == "unity"


def test_a_resend_returns_the_accepted_campaign_after_the_configured_cluster_changed(setup):
    spec, _ = setup
    named = {**copy.deepcopy(spec), "campaign_id": "named", "cluster": "unity"}
    first, second = campaigns.create(spec), campaigns.create(named)
    assert "cluster" not in first["spec"]
    campaigns.configure({"ssh_host": "other"})
    for declaration, accepted in ((spec, first), (named, second)):
        again = campaigns.create(declaration)
        assert again["idempotent"] and again["request_hash"] == accepted["request_hash"]


def test_health_tells_clients_about_the_field(tmp_data_dir):
    capabilities = json.loads(handle(Request("GET", "/api/v1/health")).body)["capabilities"]
    assert "cluster" in capabilities


@pytest.mark.parametrize("changes, message", [
    ({"manual_login_hosts": "delta"}, "manual_login_hosts must be a list"),
    ({"manual_login_hosts": [""]}, "manual_login_hosts must be a list"),
    ({"manual_login_hosts": ["user@delta"]}, "SSH config alias"),
])
def test_the_new_backend_settings_are_validated(tmp_data_dir, changes, message):
    with pytest.raises(ValueError, match=message):
        campaigns.configure(changes)
