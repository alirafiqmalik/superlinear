"""Status reads stay small even when old declarations contain large inventories."""
import json

from controller import campaign_store as store
from controller.http import Request, handle


def get(path, **query):
    response = handle(Request("GET", path, {key: [str(value)] for key, value in query.items()}))
    return response.status, json.loads(response.body), len(response.body)


def seed(identity):
    source = {"files": [{"path": "frozen-input", "sha256": "a" * 64, "extra": "x" * (256 * 1024)}]}
    task = {"task_id": "evaluation", "outputs": ["result.json"]}
    store.accept(identity, {"tasks": [task], "bundle_manifest": source}, identity, [], {"task_count": 1})


def test_campaign_pages_preserve_order_and_legacy_inventories_are_opt_in(tmp_data_dir, monkeypatch):
    monkeypatch.setattr(store, "now", lambda: "2026-01-01T00:00:00+00:00")
    for identity in ("old", "middle", "latest"):
        seed(identity)
    route = "/api/v1/campaigns"
    status, first, size = get(route, limit=2)
    assert status == 200
    assert [row["id"] for row in first["campaigns"]] == ["old", "middle"]
    assert size < 4096 and all("spec" not in row for row in first["campaigns"])
    status, last, _ = get(route, limit=2, after=first["next_cursor"])
    assert status == 200
    assert [row["id"] for row in last["campaigns"]] == ["latest"]
    assert last["next_cursor"] is None
    status, detail, size = get(route + "/old")
    assert status == 200 and size < 4096
    assert "files" not in detail["campaign"]["spec"]["bundle_manifest"]
    status, detail, _ = get(route + "/old", include_files="true")
    assert status == 200
    assert detail["campaign"]["spec"]["bundle_manifest"]["files"][0]["path"] == "frozen-input"


def test_campaign_pages_apply_filters_at_the_controller(tmp_data_dir):
    seed("active")
    seed("finished")
    store.record_transition("finished", "evaluation", "completed", job_id="7")
    store.roll_up("finished")
    route = "/api/v1/campaigns"
    assert [row["id"] for row in get(route, task_state="waiting")[1]["campaigns"]] == ["active"]
    assert [row["id"] for row in get(route, state="completed")[1]["campaigns"]] == ["finished"]
    assert get(route, limit=0)[0] == 400
    assert get(route, state="waiting")[0] == 400
    assert get(route, after="unknown")[0] == 400
