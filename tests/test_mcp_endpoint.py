"""One MCP server for every agent: the controller's /mcp endpoint (ADR 0015)."""

import json
import threading
import urllib.error
import urllib.request
from http.server import ThreadingHTTPServer
from pathlib import Path

import pytest

from controller import mcp_tools, storage_index
from controller.http import DEFAULT_PORT, Request, handle

ROOT = Path(__file__).resolve().parent.parent
URL = "http://127.0.0.1:8300/mcp"


def rpc(method, params=None, ident=1, **request):
    message = {"jsonrpc": "2.0", "method": method}
    if ident is not None:
        message["id"] = ident
    if params is not None:
        message["params"] = params
    response = handle(Request("POST", "/mcp", body=json.dumps(message).encode(), **request))
    return response.status, json.loads(response.body) if response.body else None


def call(name, arguments=None):
    status, reply = rpc("tools/call", {"name": name, "arguments": arguments or {}})
    assert status == 200
    result = reply["result"]
    return result["isError"], json.loads(result["content"][0]["text"])


def test_initialize_names_the_server_and_negotiates_the_revision():
    status, reply = rpc("initialize", {"protocolVersion": "2025-06-18", "capabilities": {}, "clientInfo": {"name": "t", "version": "1"}})
    assert status == 200
    result = reply["result"]
    assert result["protocolVersion"] == "2025-06-18"
    assert result["serverInfo"] == {"name": "unity-hpc", "version": mcp_tools.version()}
    assert result["capabilities"] == {"tools": {"listChanged": False}}
    _, older = rpc("initialize", {"protocolVersion": "2024-11-05"})
    assert older["result"]["protocolVersion"] == mcp_tools.LATEST_PROTOCOL


def test_notifications_and_client_responses_get_202_without_body():
    assert rpc("notifications/initialized", ident=None) == (202, None)
    response = handle(Request("POST", "/mcp", body=json.dumps({"jsonrpc": "2.0", "id": 9, "result": {}}).encode()))
    assert response.status == 202 and response.body == b""


def test_tools_list_is_the_registered_set():
    _, reply = rpc("tools/list")
    names = {tool["name"] for tool in reply["result"]["tools"]}
    assert names == {"unity_campaign_plan", "unity_campaign_submit", "unity_campaign_status", "unity_campaign_results",
                     "unity_project_results", "unity_campaign_cancel", "unity_backend", "unity_accounting", "unity_project_usage",
                     "unity_gpu_usage_report", "unity_storage", "unity_doctor", "hpc_allocations"}
    for tool in reply["result"]["tools"]:
        assert tool["inputSchema"]["type"] == "object" and tool["description"]


def test_unknown_tool_and_method_are_json_rpc_errors():
    _, reply = rpc("tools/call", {"name": "unity_submit", "arguments": {}})
    assert reply["error"]["code"] == -32602
    _, reply = rpc("resources/list")
    assert reply["error"]["code"] == -32601


def test_batch_returns_only_request_replies():
    body = [{"jsonrpc": "2.0", "id": 1, "method": "ping"}, {"jsonrpc": "2.0", "method": "notifications/initialized"}]
    response = handle(Request("POST", "/mcp", body=json.dumps(body).encode()))
    assert response.status == 200 and json.loads(response.body) == [{"jsonrpc": "2.0", "id": 1, "result": {}}]


def test_malformed_body_is_a_parse_error():
    response = handle(Request("POST", "/mcp", body=b"{not json"))
    assert response.status == 400 and json.loads(response.body)["error"]["code"] == -32700


def test_only_loopback_clients_without_proxy_headers_may_call():
    assert rpc("ping", client="100.64.0.7")[0] == 403
    assert rpc("ping", client="127.0.0.1", headers={"origin": "https://evil.example"})[0] == 403
    assert rpc("ping", client="127.0.0.1", headers={"x-forwarded-for": "100.64.0.7"})[0] == 403
    assert rpc("ping", client="127.0.0.1", headers={"origin": "http://localhost:3000"})[0] == 200
    assert handle(Request("GET", "/mcp", client="127.0.0.1")).status == 405


def test_accounting_forwards_only_known_filters(monkeypatch):
    calls = []
    monkeypatch.setattr(mcp_tools, "_route", lambda *args: calls.append(args) or (200, "{}"))
    mcp_tools.call("unity_accounting", {"gpu_type": "a100", "limit": 5, "bogus": "x", "user": ""})
    assert calls == [("GET", "/api/v1/telemetry/accounting", {"gpu_type": "a100", "limit": 5})]


def test_results_keep_cursor_bounds(monkeypatch):
    calls = []
    monkeypatch.setattr(mcp_tools, "_route", lambda *args: calls.append(args) or (200, "{}"))
    mcp_tools.call("unity_campaign_results", {"campaign_id": "study", "after": 19, "limit": 50})
    assert calls == [("GET", "/api/v1/campaigns/study/results", {"after": 19, "limit": 50})]
    calls.clear()
    status, text = mcp_tools.call("unity_campaign_results", {"campaign_id": "study", "limit": 1001})
    assert status == 400 and json.loads(text)["ok"] is False and not calls


def test_runner_file_reaches_the_controller_route(tmp_path, tmp_data_dir):
    path = tmp_path / "campaign.json"
    path.write_text(json.dumps({"schema_version": 1, "campaign_id": "fixture"}))
    is_error, result = call("unity_campaign_plan", {"specification_path": str(path)})
    assert is_error and result["ok"] is False, "the controller must reject an incomplete declaration"


def test_bad_json_never_submits(tmp_path, monkeypatch):
    path = tmp_path / "campaign.json"
    path.write_text("[]")
    monkeypatch.setattr(mcp_tools, "_route", lambda *args: (_ for _ in ()).throw(AssertionError("must not submit")))
    is_error, result = call("unity_campaign_submit", {"specification_path": str(path)})
    assert is_error and result["ok"] is False
    is_error, result = call("unity_campaign_submit", {"specification_path": "relative.json"})
    assert is_error and "absolute" in result["error"]


def test_doctor_reports_health_version_and_storage(tmp_data_dir):
    is_error, report = call("unity_doctor")
    assert not is_error and report["ok"] is True
    assert report["version"] == mcp_tools.version()
    assert report["controller"]["mcp"] == "/mcp"
    assert "warnings" in report["storage"]


def test_storage_status_through_the_tool(tmp_data_dir):
    is_error, report = call("unity_storage", {"action": "status"})
    assert not is_error and report["configured"] is False
    assert "No finished storage scan" in report["summary"][0]


def test_a_real_socket_carries_headers_and_peer(tmp_data_dir):
    from controller.serve import Handler
    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        base = f"http://127.0.0.1:{server.server_address[1]}/mcp"
        body = json.dumps({"jsonrpc": "2.0", "id": 1, "method": "tools/list"}).encode()
        headers = {"Content-Type": "application/json", "Accept": "application/json, text/event-stream"}
        with urllib.request.urlopen(urllib.request.Request(base, body, headers), timeout=10) as response:
            assert response.status == 200 and response.headers["Content-Type"] == "application/json"
            assert len(json.loads(response.read())["result"]["tools"]) == len(mcp_tools.TOOLS)
        foreign = urllib.request.Request(base, body, {**headers, "Origin": "https://evil.example"})
        with pytest.raises(urllib.error.HTTPError) as refused:
            urllib.request.urlopen(foreign, timeout=10)
        assert refused.value.code == 403
    finally:
        server.shutdown()
        server.server_close()


def test_every_client_manifest_names_the_one_endpoint():
    assert URL == f"http://127.0.0.1:{DEFAULT_PORT}/mcp", "the manifests name the controller's default address"
    claude = json.loads((ROOT / ".claude-plugin" / "plugin.json").read_text())["mcpServers"]
    codex = json.loads((ROOT / ".codex-plugin" / "mcp.json").read_text())["mcpServers"]
    assert claude == {"unity-hpc": {"type": "http", "url": URL}}
    assert codex == {"unity-hpc": {"type": "streamable-http", "url": URL}}
    assert json.loads((ROOT / ".codex-plugin" / "plugin.json").read_text())["mcpServers"] == "./.codex-plugin/mcp.json"


def test_no_second_server_definition_ships():
    """A root .mcp.json would load a second `unity-hpc` next to the plugin's in this repo."""
    assert not (ROOT / ".mcp.json").exists()
    assert not (ROOT / "mcp").exists()


def test_campaign_replies_stay_small_with_many_source_files(tmp_data_dir, tmp_path):
    from controller import campaigns, campaign_store as store, catalog

    campaigns.configure({"account": "pi_test", "remote_root": "/work/pi_test/controller"})
    campaigns.paths.write_json(catalog.path(), {"nodes": [{"name": "cpu001", "partitions": ["cpu"],
                                                       "cpus": 16, "memory_mb": 65536}]})
    source = tmp_path / "source"
    source.mkdir()
    for index in range(512):
        (source / f"input-{index}").write_bytes(b"x")
    spec = {"schema_version": 1, "campaign_id": "study", "bundle": {"path": str(source)},
            "tasks": [{"task_id": "evaluate", "argv": ["true"], "outputs": ["result.json"]}]}
    path = tmp_path / "campaign.json"
    path.write_text(json.dumps(spec))
    by_path = {"specification_path": str(path)}
    by_id = {"campaign_id": "study"}
    route = "/api/v1/campaigns"
    audit = handle(Request("POST", route + "/plan", {"include_files": ["true"]}, path.read_bytes()))
    inventory = json.loads(audit.body)["bundle"]
    assert len(inventory["files"]) == 512
    summary = {key: inventory[key] for key in ("sha256", "size_bytes", "exclusions")}

    for action, args, method, suffix in [
        ("plan", by_path, "POST", "/plan"),
        ("submit", by_path, "POST", ""),
        ("status", {}, "GET", ""),
        ("status", by_id, "GET", "/study"),
        ("cancel", by_id, "POST", "/study/cancel"),
        ("results", by_id, "GET", "/study/results"),
    ]:
        response = handle(Request(method, route + suffix, body=path.read_bytes() if args == by_path else b""))
        assert response.status in (200, 202)
        assert len(response.body) < 16 * 1024, (method, route + suffix)
        name = "unity_campaign_" + action
        status, reply = rpc("tools/call", {"name": name, "arguments": args})
        assert status == 200 and not reply["result"]["isError"]
        assert len(json.dumps(reply).encode()) < 16 * 1024, (name, suffix)
        http_body = json.loads(response.body)
        tool_body = json.loads(reply["result"]["content"][0]["text"])
        if action == "plan":
            assert http_body["tasks"][0]["placement"]["partitions"][0]["matching_nodes"] == ["cpu001"]
            placement = tool_body["tasks"][0]["placement"]["partitions"][0]
            assert placement["matching_node_count"] == 1 and "matching_nodes" not in placement
        for body in (http_body, tool_body):
            if action == "plan":
                assert body["bundle"] == summary
            elif "campaign" in body:
                campaign = body["campaign"]
                assert campaign["spec"]["bundle_manifest"] == summary
                assert campaign["spec"]["tasks"] == [campaign["tasks"][0]["spec"]]

    assert store.bundle_files(summary["sha256"]) == inventory["files"]
    detail = handle(Request("GET", route + "/study", {"include_files": ["true"]}))
    assert json.loads(detail.body)["campaign"]["spec"]["bundle_manifest"] == inventory


@pytest.mark.parametrize("action", ["status", "probe"])
def test_backend_tool_summarizes_the_catalog(tmp_data_dir, monkeypatch, action):
    from controller import campaigns, catalog

    observed = {"observed_at": "2026-01-01T00:00:00+00:00",
                "nodes": [{"name": f"cpu{i}"} for i in range(2000)], "partitions": {"cpu": {}}}
    monkeypatch.setattr(catalog, "load", lambda: observed)
    monkeypatch.setattr(campaigns, "probe", lambda: observed)
    error, report = call("unity_backend", {"action": action})
    assert not error
    assert len(json.dumps(report).encode()) < 16 * 1024
    assert report["catalog"]["observed_at"] == observed["observed_at"]
    assert report["catalog"]["node_count"] == 2000
    assert report["catalog"]["partition_count"] == 1
    assert json.loads(handle(Request("GET", "/api/v1/backend")).body)["catalog"] == observed


def test_a_tool_error_repeats_the_http_status_in_its_text(tmp_data_dir):
    is_error, result = call("unity_campaign_status", {"campaign_id": "missing"})
    assert is_error and result["status"] == 404


def test_a_crashing_tool_answers_with_an_error_and_leaves_the_other_requests_answered(tmp_data_dir, monkeypatch):
    def crash():
        raise OSError("index is unreadable")

    monkeypatch.setattr(storage_index, "signal", crash)
    body = [{"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "unity_doctor"}},
            {"jsonrpc": "2.0", "id": 2, "method": "ping"}]
    response = handle(Request("POST", "/mcp", body=json.dumps(body).encode()))
    assert response.status == 200
    failed, ping = json.loads(response.body)
    assert failed["id"] == 1 and "index is unreadable" in failed["error"]["message"]
    assert ping == {"jsonrpc": "2.0", "id": 2, "result": {}}
