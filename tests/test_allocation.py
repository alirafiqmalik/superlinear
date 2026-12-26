"""Remaining hours: read from Slurm, shown to agents, and used for the cost in a plan."""
import copy
import json

import pytest

from controller import allocation, campaigns, catalog, clusters, mcp_tools
from controller.http import Request, handle
from test_campaigns import setup  # noqa: F401
from test_clusters import DELTA, delta, neutral, on  # noqa: F401

ACCOUNT = """Current Association Manager state

Association Records

ClusterName=example Account=example-gpu UserName= Partition= Priority=0 ID=60684
    GrpTRES=cpu=N(0),mem=N(0),billing=N(0),gres/gpu=N(0)
    GrpTRESMins=cpu=N(12),mem=N(24576),billing=N(6000),gres/gpu=N(6),gres/gpu:a100=N(6)
    GrpTRESRunMins=cpu=N(0),mem=N(0),billing=N(0),gres/gpu=N(0)
    MaxTRESMinsPJ=
ClusterName=example Account=example-gpu UserName=someone(101) Partition= Priority=0 ID=62204
    GrpTRESMins=cpu=N(0),billing=99(5)
    GrpTRESRunMins=cpu=N(0),billing=N(1)
"""
QOS = """QOS Records

QOS=example-gpu(6693)
    UsageRaw=0.000000
    GrpTRESMins=cpu=N(0),mem=N(0),billing=15000000(600000),gres/gpu=N(0)
    GrpTRESRunMins=cpu=N(0),mem=N(0),billing=N(120000),gres/gpu=N(0)
"""
FLAGS = "PriorityFlags           = MAX_TRES\n"
PRICES = {"gpuA100x4": "CPU=62.5,Mem=16G,GRES/gpu=1000", "gpuA40x4": "CPU=31.25,Mem=8G,GRES/gpu=500"}


def read(text):
    return allocation.parse(text.splitlines(), "example-gpu", "example-gpu")


@pytest.mark.parametrize("text, limits", [
    (ACCOUNT + QOS + FLAGS, [{"owner": "qos", "resource": "billing", "limit": 15e6, "used": 6e5, "reserved": 1.2e5}]),
    (ACCOUNT.replace("gres/gpu=N(6)", "gres/gpu=600(6)").replace("gres/gpu=N(0)", "gres/gpu=N(30)"),
     [{"owner": "account", "resource": "gres/gpu", "limit": 600, "used": 6, "reserved": 30}]),
    (ACCOUNT + QOS.replace("QOS=example-gpu", "QOS=other"), []),
], ids=["qos-billing", "account-gpu", "limit-of-another-qos-or-user"])
def test_the_limits_of_the_account_and_its_qos(text, limits):
    assert read(text)["limits"] == limits
    assert read(text)["largest_only"] is ("MAX_TRES" in text)


@pytest.mark.parametrize("text", ["", "scontrol: error\n", FLAGS], ids=["empty", "error", "only-flags"])
def test_no_answer_is_unknown_and_not_unlimited(text):
    assert read(text) is None
    assert allocation.report({"allocation": None}, campaigns.DEFAULTS)[0]["remaining_hours"] is None


@pytest.mark.parametrize("changes, largest_only, expected", [
    ({}, True, 1000), ({}, False, 1000 + 2 * 62.5 + 4 * 16), ({"cpus": 32}, True, 2000), ({"memory_mb": 131072}, True, 2048),
    ({"gpu_count": 4}, True, 4000), ({"gpu_count": 0}, True, 125),
], ids=["gpu", "sum", "many-cpus", "much-memory", "four-gpus", "no-gpu"])
def test_the_price_of_a_minute(changes, largest_only, expected):
    resources = {"cpus": 2, "memory_mb": 4096, "gpu_count": 1, **changes}
    assert allocation.billing(resources, allocation.weights(PRICES["gpuA100x4"]), largest_only) == pytest.approx(expected)


def test_a_memory_price_without_a_unit_is_for_each_mb():
    assert allocation.weights("Mem=2") == {"mem": 2048}


@pytest.fixture
def limited(delta):
    """Delta with 250 hours, of which 10 are used and 2 reserved."""
    campaigns.configure({"billing_units_per_hour": 1000}, "delta")
    path = on("delta", catalog.path)
    value = json.loads(path.read_text())
    for name, price in PRICES.items():
        value["partitions"][name]["billing_weights"] = price
    campaigns.paths.write_json(path, {**value, "allocation": read(QOS + FLAGS)})
    unity = json.loads(catalog.path().read_text())
    campaigns.paths.write_json(catalog.path(), {**unity, "allocation": {"limits": [], "largest_only": False}})
    return delta


def tool(**args):
    status, text = mcp_tools.call("hpc_allocations", args)
    assert status == 200
    return json.loads(text)["allocations"]


def test_agents_see_the_hours_of_clusters_with_a_limit(limited):
    row, = tool()
    assert {key: row[key] for key in ("cluster", "total_hours", "used_hours", "reserved_hours", "remaining_hours")} == {
        "cluster": "delta", "total_hours": 250, "used_hours": 10, "reserved_hours": 2, "remaining_hours": 238}
    assert row["hours_for_each_gpu_hour"] == {"gpuA100x4": 1, "gpuA40x4": 0.5}


def test_a_cluster_without_a_limit_is_minus_one_on_request(limited):
    assert [(row["cluster"], row["remaining_hours"]) for row in tool(all=True)] == [("unity", -1), ("delta", 238)]


def test_a_new_limit_appears_without_a_code_change(limited):
    unity = json.loads(catalog.path().read_text())
    unity["allocation"] = read(ACCOUNT.replace("gres/gpu=N(6)", "gres/gpu=600(60)"))
    campaigns.paths.write_json(catalog.path(), unity)
    assert [(row["cluster"], row["resource"], row["remaining_hours"]) for row in tool()] == [("unity", "gres/gpu", 9), ("delta", "billing", 238)]


def test_refresh_asks_only_the_clusters_that_can_have_a_limit(limited, monkeypatch):
    asked = []

    def probe(adapter=None):
        asked.append(clusters.current())
        raise RuntimeError("the login is closed")
    monkeypatch.setattr(campaigns, "probe", probe)
    row, = tool(refresh=True)
    assert asked == ["delta"] and row["remaining_hours"] == 238 and "the login is closed" in row["note"]


def test_a_plan_shows_the_highest_cost(limited):
    second = copy.deepcopy(limited["tasks"][0])
    second["resources"]["cpus"] = 32
    limited["tasks"].append({**second, "task_id": "many-cpus"})
    plan = campaigns.plan(limited)
    first, many = ({p["partition"]: p["maximum_charge_hours"] for p in task["placement"]["partitions"]} for task in plan["tasks"])
    assert first == {"gpuA100x4": 1, "gpuA40x4": 0.5} and many == {"gpuA100x4": 2, "gpuA40x4": 1}
    assert plan["allocation"] == {"maximum_charge_hours": 3, "remaining_hours": 238}


def test_a_plan_for_a_cluster_without_a_limit_has_no_cost(limited, setup):
    plan = campaigns.plan(setup[0])
    assert "allocation" not in plan
    assert {p["maximum_charge_hours"] for p in plan["tasks"][0]["placement"]["partitions"]} == {None}


def test_the_price_unit_is_not_part_of_a_campaign(limited, setup):
    campaigns.create(setup[0])
    assert "billing_units_per_hour" not in campaigns.store.read(setup[0]["campaign_id"])["spec"]["backend"]


def test_the_route_of_the_tool(limited):
    response = handle(Request("GET", "/api/v1/allocations", {"all": ["true"]}, b""))
    assert response.status == 200 and len(json.loads(response.body)["allocations"]) == 2
