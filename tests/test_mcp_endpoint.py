"""One MCP server for every agent: the controller's /mcp endpoint (ADR 0015)."""

import json
import threading
import urllib.error
import urllib.request
from http.server import ThreadingHTTPServer
from pathlib import Path

import pytest

from controller import mcp_tools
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
                     "unity_campaign_cancel", "unity_backend", "unity_accounting", "unity_project_usage",
                     "unity_gpu_usage_report", "unity_storage", "unity_doctor"}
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
