"""A declaration names its cluster and what it needs; the controller fits it to the configured cluster."""
import copy
import json

import pytest

from controller import campaign_planner as planner, campaign_store as store, campaigns, hardware_class
from controller.campaign_contract import CampaignError, Conflict
from controller.campaign_slurm import script
from controller.http import Request, handle
from test_campaigns import setup  # noqa: F401


def neutral(spec, **resources):
    spec["tasks"][0]["resources"] = {"gpu_count": 1, "min_gpu_memory_mb": 48000, **resources}
    return spec


def models(resources):
    return [option["gpu_type"] for option in resources["gpu_options"]]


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


def test_health_tells_clients_about_both_fields(tmp_data_dir):
    capabilities = json.loads(handle(Request("GET", "/api/v1/health")).body)["capabilities"]
    assert {"cluster", "min_gpu_memory_mb"} <= set(capabilities)


def test_a_minimum_memory_becomes_the_gpu_models_of_the_cluster(setup):
    spec, _ = setup
    spec = neutral(spec)
    planned = campaigns.plan(spec)
    expected = ["a100", "h100", "h200_nvl", "rtx_pro_6000_blackwell_server_edition"]
    assert planned["ready"] and models(planned["tasks"][0]["resources"]) == expected
    campaign = campaigns.create(spec)
    task = campaigns._intent(campaign, campaign["tasks"][0])
    text = script(campaign["spec"]["backend"], campaign, task, {"selected_partitions": ["gpu"], "qos": "normal"})
    assert "#SBATCH --gres=gpu:1\n" in text
    assert "#SBATCH --constraint=(a100-80g|h100|h200_nvl|rtx_pro_6000_blackwell_server_edition)\n" in text
    stored = store.read("study")["spec"]["tasks"][0]["resources"]
    assert stored["min_gpu_memory_mb"] == 48000 and models(stored) == expected
    assert not {"gpu_models", "manual_login_hosts"} & campaign["spec"]["backend"].keys()


def test_the_model_class_locks_the_request_and_not_the_models_of_one_cluster(setup):
    spec, _ = setup
    first = campaigns.create(neutral(spec))
    campaigns.configure({"gpu_models": [{"gpu_type": "h200", "expected_gpu_name": "NVIDIA H200", "expected_gpu_memory_mb": 143771}]})
    assert campaigns.create(spec)["request_hash"] == first["request_hash"]
    second = campaigns.create({**copy.deepcopy(spec), "campaign_id": "later"})
    assert models(second["spec"]["tasks"][0]["resources"]) == ["h200"]
    changed = neutral({**copy.deepcopy(spec), "campaign_id": "changed"}, min_gpu_memory_mb=40000)
    with pytest.raises(Conflict, match="model_class"):
        campaigns.create(changed)


@pytest.mark.parametrize("extra", [
    {"gpu_type": "a100"}, {"expected_gpu_name": "NVIDIA L40S"}, {"expected_gpu_memory_mb": 46068}, {"expected_gpu_uuid": "GPU-a"},
    {"constraint": "avx512"}, {"partitions": ["gpu"]}, {"nodelist": "gpu013"}, {"qos": "short"},
    {"gpu_options": [{"gpu_type": "l40s", "expected_gpu_name": "NVIDIA L40S", "expected_gpu_memory_mb": 46068}]},
], ids=lambda extra: next(iter(extra)))
def test_a_neutral_request_cannot_name_hardware_of_one_cluster(setup, extra):
    spec, _ = setup
    with pytest.raises(CampaignError, match="lets the cluster choose the hardware; remove " + next(iter(extra))):
        campaigns.plan(neutral(spec, **extra))


@pytest.mark.parametrize("changes, message", [
    ({"gpu_count": 0}, "requires gpu_count"),
    ({"min_gpu_memory_mb": 0}, "min_gpu_memory_mb"),
    ({"min_gpu_memory_mb": "48000"}, "min_gpu_memory_mb"),
    ({"min_gpu_memory_mb": 200000}, "no GPU of cluster 'unity' has 200000 MiB; the largest has 143771 MiB"),
])
@pytest.mark.parametrize("operation", [campaigns.plan, campaigns.create])
def test_a_request_that_no_gpu_satisfies_is_refused(setup, operation, changes, message):
    spec, _ = setup
    with pytest.raises(CampaignError, match=message):
        operation(neutral(spec, **changes))
    with pytest.raises(FileNotFoundError):
        store.read("study")


def test_the_shipped_models_are_valid_options(tmp_data_dir):
    assert campaigns.contract.gpu_models(copy.deepcopy(planner.UNITY_GPU_MODELS), "shipped") == planner.UNITY_GPU_MODELS


def test_an_exact_request_keeps_its_fingerprint(setup):
    spec, _ = setup
    resources = campaigns.contract.validate(spec)["tasks"][0]["resources"]
    assert set(hardware_class.fingerprint(resources)) == set(hardware_class.FINGERPRINT_KEYS)


@pytest.mark.parametrize("changes, message", [
    ({"gpu_models": "a100"}, "gpu_models must list 1 to 32"),
    ({"gpu_models": None}, "gpu_models must list 1 to 32"),
    ({"manual_login_hosts": "delta"}, "manual_login_hosts must be a list"),
    ({"manual_login_hosts": [""]}, "manual_login_hosts must be a list"),
    ({"manual_login_hosts": ["user@delta"]}, "SSH config alias"),
])
def test_the_new_backend_settings_are_validated(tmp_data_dir, changes, message):
    with pytest.raises(ValueError, match=message):
        campaigns.configure(changes)
