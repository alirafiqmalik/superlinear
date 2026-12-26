"""The controller's MCP endpoint: one server at /mcp for every agent.

Every agent session (Claude Code, Codex, any MCP client) connects to the same
URL, so all of them see the tools of the running controller version. No
session starts its own server process, and no client configuration names a
file path. ADR 0015.

Transport: MCP Streamable HTTP, stateless. A POST carries one JSON-RPC
message (or a batch) and receives one JSON response; notifications receive
202. The server offers no SSE stream, so GET answers 405. Only loopback
clients without a proxy header may call it, because tools read local files.

Each tool is a request to the controller's own HTTP routes through
`http.handle`, so the HTTP contract stays the one interface.
"""

from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any
from urllib.parse import quote, urlsplit

SERVER_NAME = "unity-hpc"
LATEST_PROTOCOL = "2025-11-25"
_FIRST_HTTP_PROTOCOL = "2025-03-26"
_LOOPBACK = ("127.0.0.1", "::1", "localhost")
_PROXY_HEADERS = ("x-forwarded-for", "forwarded", "tailscale-user-login")
_REPO = Path(__file__).resolve().parent.parent
_MAX_SPEC_BYTES = 16 * 1024 * 1024

_IDENTITY = {"campaign_id": {"type": "string", "description": "Campaign identity from the accepted declaration."}}

TOOLS: list[dict[str, Any]] = [
    {"name": "unity_campaign_plan",
     "description": "Check an immutable experiment bundle and compatible hardware placement through the controller. Read-only; submits nothing.",
     "inputSchema": {"type": "object", "properties": {"specification_path": {"type": "string", "description": "Absolute path to runner-produced campaign JSON."}}, "required": ["specification_path"]}},
    {"name": "unity_campaign_submit",
     "description": "Accept a campaign JSON bundle into the controller journal. The service stages, schedules, reconciles, retries within budget, and retrieves declared results.",
     "inputSchema": {"type": "object", "properties": {"specification_path": {"type": "string", "description": "Absolute path to runner-produced campaign JSON; campaign_id is the idempotency identity."}}, "required": ["specification_path"]}},
    {"name": "unity_campaign_status",
     "description": "Read one campaign's detail, or list one page of campaign summaries. Pass next_cursor as after for another page.",
     "inputSchema": {"type": "object", "properties": {**_IDENTITY,
         "limit": {"type": "integer", "minimum": 1, "maximum": 100},
         "after": {"type": "string"}, "state": {"type": "string"}, "task_state": {"type": "string"}}}},
    {"name": "unity_campaign_results",
     "description": "Read a bounded page of durable result and state events. Save next_cursor and pass it as after on the next read.",
     "inputSchema": {"type": "object", "properties": {**_IDENTITY, "after": {"type": "integer", "minimum": 0}, "limit": {"type": "integer", "minimum": 1, "maximum": 1000}}, "required": ["campaign_id"]}},
    {"name": "unity_project_results",
     "description": "List managed attempt receipts for one project. Recheck publication by reading the chosen artifact.",
     "inputSchema": {"type": "object", "required": ["project_id"], "properties": {
         "project_id": {"type": "string"}, "after": {"type": "integer", "minimum": 0},
         "limit": {"type": "integer", "minimum": 1, "maximum": 100}}}},
    {"name": "unity_campaign_cancel",
     "description": "Request cancellation of only the named controller campaign and its recorded jobs.",
     "inputSchema": {"type": "object", "properties": _IDENTITY, "required": ["campaign_id"]}},
    {"name": "unity_backend",
     "description": "Read the settings and a catalog summary of one cluster and the names of all configured clusters (status), or refresh the Slurm catalog and return its timestamp and node and partition counts (probe).",
     "inputSchema": {"type": "object", "properties": {
         "action": {"type": "string", "enum": ["status", "probe"]},
         "cluster": {"type": "string", "description": "A configured cluster. Default: the default cluster."}}}},
    {"name": "hpc_allocations",
     "description": "Read the hours that remain on each cluster with an allocation: total, used, reserved by running jobs, remaining, and the price of a GPU hour in each partition.",
     "inputSchema": {"type": "object", "properties": {
         "refresh": {"type": "boolean", "description": "Ask Slurm now instead of using the last reading (observed_at). Takes some seconds for each cluster."},
         "all": {"type": "boolean", "description": "Include clusters without a limit, with remaining_hours -1."}}}},
    {"name": "unity_accounting",
     "description": "Read archived Slurm accounting rows: requested and allocated resources, nodes, timing, and step high-water marks. Allocation counts are not time-weighted utilization.",
     "inputSchema": {"type": "object", "properties": {
         "user": {"type": "string"}, "account": {"type": "string"}, "partition": {"type": "string"}, "gpu_type": {"type": "string"},
         "since": {"type": "string", "description": "ISO-8601 UTC lower bound."}, "until": {"type": "string", "description": "ISO-8601 UTC upper bound."},
         "limit": {"type": "integer", "minimum": 1, "maximum": 1000}, "offset": {"type": "integer", "minimum": 0}}}},
    {"name": "unity_project_usage",
     "description": "Read per-attempt resource requests, Slurm usage, and sizing feedback for the recorded project bundle path.",
     "inputSchema": {"type": "object", "properties": {
         "project_path": {"type": "string", "description": "Absolute bundle.path in the campaign declaration."},
         "days": {"type": "integer", "minimum": 1, "maximum": 90},
         "limit": {"type": "integer", "minimum": 1, "maximum": 50},
         "offset": {"type": "integer", "minimum": 0}}, "required": ["project_path"]}},
    {"name": "unity_gpu_usage_report",
     "description": "Fetch the latest account-wide Unity GPU Usage Report from the controller's configured mailbox.",
     "inputSchema": {"type": "object", "properties": {}}},
    {"name": "unity_storage",
     "description": ("Answer storage and quota questions without scanning the allocation. "
                     "status: total, used, reserved, and free bytes and measurement time for each configured quota pool, with its cluster names and any closed-login notes. "
                     "The default cluster also reports Storage index details. Add path to list an indexed folder. "
                     "scan: start a fresh scan of the default cluster's owned roots (minutes; poll status). "
                     "reclaim: list controller source snapshots that no unfinished campaign uses; with apply=true remove them on the cluster."),
     "inputSchema": {"type": "object", "properties": {
         "action": {"type": "string", "enum": ["status", "scan", "reclaim"]},
         "pool": {"type": "string", "description": "Limit status to one quota pool. Source reclamation accepts pools from the default cluster's Storage index."},
         "path": {"type": "string", "description": "status only: an absolute indexed folder to list."},
         "apply": {"type": "boolean", "description": "reclaim only: remove the listed items. Default false (plan only)."}}}},
    {"name": "unity_doctor",
     "description": "Read controller health, version, backend mode, SSH key state, and storage headroom. Call this first when a tool fails or behaviour disagrees with the source.",
     "inputSchema": {"type": "object", "properties": {}}},
]


def version() -> str | None:
    try:
        return json.loads((_REPO / ".claude-plugin" / "plugin.json").read_text()).get("version")
    except (OSError, ValueError):
        return None


def _route(method: str, path: str, query: dict | None = None, payload: Any = None) -> tuple[int, str]:
    from controller import http
    body = json.dumps(payload).encode() if payload is not None else b""
    response = http.handle(http.Request(method=method, path=path,
                                        query={k: [str(v)] for k, v in (query or {}).items()}, body=body))
    return response.status, response.body.decode(errors="replace")


def _campaign_file(value: Any, path: str, query: dict | None = None) -> tuple[int, str]:
    from controller import storage_scan
    try:
        source = Path(str(value)).expanduser()
        if not source.is_absolute():
            raise ValueError("specification_path must be absolute")
        if storage_scan.denied_path(str(source)) or storage_scan.denied_path(str(source.resolve())):
            raise ValueError("campaign JSON must be outside credential locations")
        if source.stat().st_size > _MAX_SPEC_BYTES:
            raise ValueError("campaign JSON exceeds 16 MiB")
        specification = json.loads(source.read_text())
        if not isinstance(specification, dict):
            raise ValueError("campaign JSON must be an object")
    except (OSError, ValueError, TypeError) as exc:
        return 400, json.dumps({"ok": False, "error": f"cannot read campaign JSON: {exc}", "status": 400})
    return _route("POST", path, query, payload=specification)


def _doctor() -> tuple[int, str]:
    status, raw = _route("GET", "/api/v1/health")
    try:
        health = json.loads(raw)
    except ValueError:
        health = {"ok": False, "error": raw[:500]}
    from controller import storage_index as storage
    signal = storage.signal()
    report = {"ok": bool(health.get("ok")), "version": version(), "controller": health, "storage": signal}
    fixes = []
    if not (health.get("ssh") or {}).get("unlocked", True):
        fixes.append("Unlock the SSH key: run scripts/hpc-ssh-auth-setup.")
    fixes += [f"Open the login to {cluster['name']}: run ssh {cluster['name']} in a terminal."
              for cluster in health.get("clusters", []) if cluster["login"] == "closed"]
    if signal.get("warning"):
        fixes.append(signal["warning"] + " Call unity_storage with action status.")
    if fixes:
        report["fix"] = " ".join(fixes)
    return status, json.dumps(report, indent=2)


def call(name: str, args: dict) -> tuple[int, str]:
    """Run one tool. Returns the controller's HTTP status and JSON text."""
    if name == "unity_campaign_plan":
        return _campaign_file(args.get("specification_path"), "/api/v1/campaigns/plan", {"summary": "true"})
    if name == "unity_campaign_submit":
        return _campaign_file(args.get("specification_path"), "/api/v1/campaigns")
    if name == "unity_campaign_status":
        identity = args.get("campaign_id")
        if identity:
            return _route("GET", "/api/v1/campaigns/" + quote(str(identity), safe=""))
        return _route("GET", "/api/v1/campaigns", {key: args[key] for key in ("limit", "after", "state", "task_state") if key in args})
    if name == "unity_campaign_results":
        after, limit = int(args.get("after", 0)), int(args.get("limit", 100))
        if after < 0 or not 1 <= limit <= 1000:
            return 400, json.dumps({"ok": False, "error": "after must be nonnegative; limit must be 1 to 1000", "status": 400})
        return _route("GET", f"/api/v1/campaigns/{quote(str(args['campaign_id']), safe='')}/results", {"after": after, "limit": limit})
    if name == "unity_project_results":
        return _route("GET", "/api/v1/results", {k: args[k] for k in ("project_id", "after", "limit") if k in args})
    if name == "unity_campaign_cancel":
        return _route("POST", f"/api/v1/campaigns/{quote(str(args['campaign_id']), safe='')}/cancel", payload={})
    if name == "unity_backend":
        action = args.get("action", "status")
        query = {"summary": "true", **({"cluster": args["cluster"]} if args.get("cluster") else {})}
        if action == "probe":
            return _route("POST", "/api/v1/backend/probe", query, payload={})
        if action == "status":
            return _route("GET", "/api/v1/backend", query)
        return 400, json.dumps({"ok": False, "error": "action must be status or probe", "status": 400})
    if name == "hpc_allocations":
        return _route("GET", "/api/v1/allocations", {key: "true" for key in ("refresh", "all") if args.get(key)})
    if name == "unity_accounting":
        keys = ("user", "account", "partition", "gpu_type", "since", "until", "limit", "offset")
        return _route("GET", "/api/v1/telemetry/accounting", {k: args[k] for k in keys if args.get(k) not in (None, "")})
    if name == "unity_project_usage":
        keys = ("project_path", "days", "limit", "offset")
        return _route("GET", "/api/v1/usage/projects", {k: args[k] for k in keys if k in args})
    if name == "unity_gpu_usage_report":
        return _route("GET", "/api/v1/usage/unity-report")
    if name == "unity_storage":
        action = args.get("action", "status")
        if action == "status":
            return _route("GET", "/api/v1/storage", {k: args[k] for k in ("path", "pool") if k in args})
        if action == "scan":
            return _route("POST", "/api/v1/storage/scan", payload={})
        if action == "reclaim":
            payload = {k: args[k] for k in ("pool", "apply") if k in args}
            return _route("POST", "/api/v1/storage/reclaim", {"summary": "true"}, payload=payload)
        return 400, json.dumps({"ok": False, "error": "action must be status, scan, or reclaim", "status": 400})
    if name == "unity_doctor":
        return _doctor()
    raise KeyError(name)


def _error(ident, code: int, message: str) -> dict:
    return {"jsonrpc": "2.0", "id": ident, "error": {"code": code, "message": message}}


def _negotiate(requested: Any) -> str:
    if isinstance(requested, str) and re.fullmatch(r"\d{4}-\d{2}-\d{2}", requested) and requested >= _FIRST_HTTP_PROTOCOL:
        return requested
    return LATEST_PROTOCOL


def _one(message: Any) -> dict | None:
    if not isinstance(message, dict) or message.get("jsonrpc") != "2.0":
        return _error(None, -32600, "invalid JSON-RPC 2.0 message")
    if "method" not in message:
        return None
    method, ident, params = message["method"], message.get("id"), message.get("params") or {}
    notification = "id" not in message
    try:
        if method == "initialize":
            result = {"protocolVersion": _negotiate(params.get("protocolVersion")),
                      "capabilities": {"tools": {"listChanged": False}},
                      "serverInfo": {"name": SERVER_NAME, "version": version() or "unknown"},
                      "instructions": ("Unity HPC campaign controller. Plan before submit. For storage or quota questions call "
                                       "unity_storage; never run du or find over the cluster allocation.")}
        elif method == "ping":
            result = {}
        elif method == "tools/list":
            result = {"tools": TOOLS}
        elif method == "tools/call":
            name, args = params.get("name"), params.get("arguments") or {}
            if not isinstance(args, dict):
                return None if notification else _error(ident, -32602, "arguments must be an object")
            try:
                status, text = call(str(name), args)
            except KeyError:
                return None if notification else _error(ident, -32602, f"unknown tool: {name}")
            except (TypeError, ValueError) as exc:
                status, text = 400, json.dumps({"ok": False, "error": str(exc), "status": 400})
            result = {"content": [{"type": "text", "text": text}], "isError": status >= 400}
        elif notification:
            return None
        else:
            return _error(ident, -32601, f"method not found: {method}")
    except Exception as exc:
        return None if notification else _error(ident, -32603, f"controller error: {exc}")
    return None if notification else {"jsonrpc": "2.0", "id": ident, "result": result}


def _local(req) -> bool:
    headers = req.headers or {}
    if any(name in headers for name in _PROXY_HEADERS):
        return False
    origin = headers.get("origin")
    if origin and urlsplit(origin).hostname not in _LOOPBACK:
        return False
    client = req.client
    return client is None or client in _LOOPBACK or client.startswith("127.") or client == "::ffff:127.0.0.1"


def handle(req):
    """Answer one HTTP request to /mcp."""
    from controller.http import Response
    if not _local(req):
        return Response(403, json.dumps(_error(None, -32600, "the MCP endpoint accepts loopback clients only")).encode())
    if req.method != "POST":
        return Response(405, b"", headers={"Allow": "POST"})
    try:
        message = json.loads(req.body.decode())
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        return Response(400, json.dumps(_error(None, -32700, f"parse error: {exc}")).encode())
    batch = isinstance(message, list)
    if batch and not message:
        return Response(400, json.dumps(_error(None, -32600, "empty batch")).encode())
    replies = [reply for reply in (_one(item) for item in (message if batch else [message])) if reply is not None]
    if not replies:
        return Response(202, b"")
    return Response(200, json.dumps(replies if batch else replies[0], default=str).encode())
