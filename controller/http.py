"""HTTP seam for the controller. Tests call handle(); serve.py wraps sockets."""

from __future__ import annotations

import json
import subprocess
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, BinaryIO
from urllib.parse import parse_qs

from controller import allocation, events, telemetry, campaigns, campaign_lifecycle, campaign_store, catalog, cluster_access, clusters, mcp_tools, staging, storage_index, unity_usage_email, usage
from controller.campaign_contract import CampaignError, safe_id

DEFAULT_HOST = "127.0.0.1"
DEFAULT_PORT = 8300


@dataclass
class Request:
    method: str
    path: str
    query: dict[str, list[str]] = field(default_factory=dict)
    body: bytes = b""
    headers: dict[str, str] = field(default_factory=dict)
    client: str | None = None


@dataclass
class Response:
    status: int
    body: bytes
    content_type: str = "application/json"
    headers: dict[str, str] = field(default_factory=dict)
    file_path: Path | None = None
    file_stream: BinaryIO | None = None


def _json(status: int, payload: Any) -> Response:
    return Response(status, json.dumps(payload, default=str).encode())


def _error(status: int, message: str) -> Response:
    return _json(status, {"ok": False, "error": message, "status": status})


def _read_json(req: Request) -> dict:
    if not req.body:
        return {}
    try:
        data = json.loads(req.body.decode())
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ValueError(f"invalid JSON: {exc}") from exc
    if not isinstance(data, dict):
        raise ValueError("JSON body must be an object")
    return data


def _q(req: Request, key: str, default: str | None = None) -> str | None:
    vals = req.query.get(key) or []
    return vals[0] if vals else default


def _catalog_reply(req, observed):
    if _q(req, "summary") != "true" or not observed:
        return observed
    return {"observed_at": observed.get("observed_at"),
            "node_count": len(observed.get("nodes", [])),
            "partition_count": len(observed.get("partitions", {}))}


def _page_limit(req):
    limit = int(_q(req, "limit", "50"))
    if not 1 <= limit <= 100:
        raise ValueError("limit must be between 1 and 100")
    return limit


def handle(req: Request) -> Response:
    """Route one request. Never talks to a socket."""
    method = req.method.upper()
    path = req.path.rstrip("/") or "/"
    try:
        return _route(method, path, req)
    except CampaignError as exc:
        return _error(exc.status, str(exc))
    except ValueError as exc:
        return _json(400, {"ok": False, "error": str(exc), "errors": getattr(exc, "errors", []), "status": 400})
    except FileNotFoundError as exc:
        return _error(404, str(exc))
    except Exception as exc:
        return _error(500, f"controller error: {exc}")


_RETIRED_PREFIXES = ("/api/v1/projects", "/api/v1/jobs/delete")


def _campaign_reply(campaign, req):
    if _q(req, "include_files") != "true":
        for archive in campaign.get("result_archives", []):
            manifest = archive.pop("manifest")
            archive["file_count"] = len(manifest)
            archive["routes"] = sorted({item["route"] for item in manifest if item.get("route")})
            archive["direct_errors"] = sorted({item["direct_error"] for item in manifest if item.get("direct_error")})
    from controller import managed_assets
    campaign["assets"] = managed_assets.public(campaign.get("spec", {}).get("backend", {}).get("assets", []))
    campaign["stage_backoff"] = _stage_backoff(campaign)
    host = campaign.get("spec", {}).get("backend", {}).get("ssh_host")
    if host and campaign["state"] not in campaign_lifecycle.CAMPAIGN_TERMINAL:
        # What the lane found last, not stored: the note goes away when the login opens, and no attempt is used.
        campaign["login"] = cluster_access.closed_message(host) if cluster_access.known_closed(host) else None
        if clusters.laneless(campaign["spec"]["backend"]):
            campaign["login"] = f"The cluster {host} is not configured, so the campaign waits until it is configured again."
    return {"campaign": campaign}


def _stage_backoff(campaign):
    """The wait after a failed upload, or None when the campaign does not wait."""
    if campaign.get("stage_retry_at", 0) <= time.time() or campaign["state"] in campaign_lifecycle.CAMPAIGN_TERMINAL:
        return None
    return {"failures": campaign["stage_failures"], "reason": staging.reason(campaign["error"]),
            "next_try_at": datetime.fromtimestamp(campaign["stage_retry_at"], timezone.utc).isoformat()}


def _logins():
    """Each configured cluster, and whether the controller can use it now."""
    found = []
    for name in clusters.names():
        with clusters.lane(clusters.find(name)):
            manual = campaigns.settings()["manual_login"]
            found.append({"name": name, "login": "automatic" if not manual else "closed" if cluster_access.login_closed() else "open"})
    return found


def _allocations(refresh, everything):
    """The limits of every cluster. A cluster without a limit is in the answer only on request."""
    rows = []
    for name in clusters.names():
        with clusters.lane(clusters.find(name)):
            found = allocation.report(catalog.load(), campaigns.settings())
            if refresh and (everything or found[0]["remaining_hours"] != allocation.NO_LIMIT):
                try:
                    found = allocation.report(campaigns.probe(), campaigns.settings())
                except (OSError, RuntimeError, ValueError, subprocess.SubprocessError) as error:
                    found = [{**row, "note": f"not refreshed: {str(error)[-300:]}"} for row in found]
            rows += found
    return [row for row in rows if everything or row["remaining_hours"] != allocation.NO_LIMIT]


def _backend_route(method: str, path: str, req: Request) -> Response:
    """The settings and the catalog of the cluster in the `cluster` query, or of the default cluster."""
    from controller import scratch_lease
    cluster = _q(req, "cluster")
    if path == "/api/v1/backend" and method == "PATCH":
        return _json(200, {"settings": campaigns.configure(_read_json(req), cluster)})
    with clusters.lane(clusters.find(cluster) if cluster else None):
        if path == "/api/v1/backend" and method == "GET":
            reply = {"settings": campaigns.settings(), "clusters": clusters.names(), "catalog": _catalog_reply(req, catalog.load())}
            if reply["settings"]["automatic_scratch"]:
                reply["scratch_lease"] = scratch_lease.status()
            return _json(200, reply)
        if path == "/api/v1/backend/probe" and method == "POST":
            return _json(200, {"catalog": _catalog_reply(req, campaigns.probe())})
    return _error(404, f"no route {method} {path}")


def _route(method: str, path: str, req: Request) -> Response:
    if path == "/mcp":
        return mcp_tools.handle(req)
    if path in ("/api/v1/backend", "/api/v1/backend/probe"):
        return _backend_route(method, path, req)
    if _q(req, "cluster") is not None:
        raise CampaignError("only the backend routes accept cluster; a campaign names its cluster in the declaration")
    if path == "/api/v1/allocations" and method == "GET":
        return _json(200, {"allocations": _allocations(_q(req, "refresh") == "true", _q(req, "all") == "true")})
    if path == "/api/v1/storage/policy" and method == "GET":
        from controller import storage_policy
        return _json(200, storage_policy.read(campaigns.settings()))
    if path == "/api/v1/storage/policy" and method == "PATCH":
        return _json(200, campaigns.update_storage_policy(_read_json(req)))
    if path == "/api/v1/storage" and method == "GET":
        return _json(200, storage_index.status(_q(req, "path"), pool=_q(req, "pool")))
    if path == "/api/v1/storage/scan" and method == "POST":
        return _json(202, storage_index.start_scan("request"))
    if path == "/api/v1/storage/reclaim" and method == "POST":
        body = _read_json(req)
        if not isinstance(body.get("apply", False), bool):
            raise ValueError("apply must be boolean")
        if "pool" in body and (not isinstance(body["pool"], str) or not body["pool"]):
            raise ValueError("pool must be a nonempty name")
        plan = storage_index.reclaim(apply=body.get("apply", False), pool=body.get("pool"))
        if _q(req, "summary") == "true":
            plan["kept_for_unfinished_campaigns_count"] = len(plan.pop("kept_for_unfinished_campaigns"))
        return _json(202 if body.get("apply") else 200, plan)
    if path == "/api/v1/campaigns/plan" and method == "POST":
        plan = campaigns.plan(_read_json(req))
        if _q(req, "include_files") != "true":
            plan["bundle"].pop("files")
        if _q(req, "summary") == "true":
            for task in plan["tasks"]:
                for partition in task["placement"]["partitions"]:
                    partition["matching_node_count"] = len(partition.pop("matching_nodes"))
        return _json(200, plan)
    if path == "/api/v1/results" and method == "GET":
        from controller import project_results
        return _json(200, project_results.listing(_q(req, "project_id"), int(_q(req, "after", "0")), _page_limit(req)))
    if path == "/api/v1/campaigns" and method == "GET":
        limit = _page_limit(req)
        after, state, task_state = (_q(req, name) for name in ("after", "state", "task_state"))
        if state is not None and state not in campaign_lifecycle.CAMPAIGN_STATES:
            raise ValueError("unknown campaign state; use task_state to filter tasks")
        if task_state is not None and task_state not in campaign_lifecycle.TASK_STATES:
            raise ValueError("unknown task state")
        rows = campaign_store.listing(limit=limit + 1, after=after, state=state, task_state=task_state)
        return _json(200, {"campaigns": rows[:limit], "next_cursor": rows[limit - 1]["id"] if len(rows) > limit else None})
    if path == "/api/v1/campaigns" and method == "POST":
        value = campaigns.create(_read_json(req))
        return _json(200 if value["idempotent"] else 202, _campaign_reply(value, req))
    if path.startswith("/api/v1/campaigns/"):
        identity, _, rest = path.removeprefix("/api/v1/campaigns/").partition("/")
        if not rest and method == "GET":
            campaign = campaign_store.read(identity, include_files=_q(req, "include_files") == "true")
            return _json(200, _campaign_reply(campaign, req))
        if rest == "state" and method == "GET":
            return _json(200, {"campaign": campaign_store.campaign_state(identity)})
        if rest == "queue" and method == "GET":
            return _json(200, campaign_store.queue(identity))
        if rest == "results" and method == "GET":
            return _json(200, campaign_store.results(identity, int(_q(req, "after", "0")), int(_q(req, "limit", "100"))))
        if rest == "artifacts" and method == "GET":
            attempt = _q(req, "attempt")
            file = campaigns.artifact(identity, _q(req, "task_id"), _q(req, "path"), _q(req, "project_id"),
                                      int(attempt) if attempt is not None else None, True)
            if isinstance(file, Path):
                return Response(200, b"", "application/octet-stream", file_path=file)
            return Response(200, b"", "application/octet-stream", file_stream=file)
        if rest == "cancel" and method == "POST":
            return _json(202, _campaign_reply(campaigns.cancel(identity), req))
        if rest == "close-uncertain" and method == "POST":
            body = _read_json(req)
            campaign = campaigns.close_uncertain(identity, body.get("task_id"), body.get("attempt"),
                                                body.get("operator"), body.get("reason"))
            return _json(200, _campaign_reply(campaign, req))
        return _error(404, "unknown campaign route")
    if path == "/api/v1/usage/projects" and method == "GET":
        return _json(200, usage.report(_q(req, "project_path"), int(_q(req, "days", "14")),
                                       int(_q(req, "limit", "50")), int(_q(req, "offset", "0"))))
    if path == "/api/v1/usage/unity-report" and method == "GET":
        return _json(200, unity_usage_email.latest())
    if path == "/api/v1/telemetry/accounting" and method == "GET":
        from lib.telemetry_archive import historical_accounting
        rows = historical_accounting(user=_q(req, "user"), account=_q(req, "account"), partition=_q(req, "partition"), gpu_type=_q(req, "gpu_type"),
                                     since=_q(req, "since"), until=_q(req, "until"), limit=int(_q(req, "limit", "100")), offset=int(_q(req, "offset", "0")))
        return _json(200, {"accounting": rows})
    if path.startswith(_RETIRED_PREFIXES):
        return _error(410, "Project registration is retired. Submit a portable campaign to /api/v1/campaigns.")
    if path == "/api/v1/health" and method == "GET":
        ssh = telemetry.ssh_status()
        return _json(200, {
            "ok": True,
            "service": "unity-hpc-controller",
            "mode": "backend",
            "version": mcp_tools.version(),
            "mcp": "/mcp",
            "campaign_schema_version": 1,
            "capabilities": ["gpu_request_by_constraint", "gpu_options", "work_pool", "squashfs_assets", "cluster", "min_gpu_memory_mb"],
            "clusters": _logins(),
            "ssh": {
                "needs_passphrase": ssh.get("needs_passphrase"),
                "key_path": ssh.get("key_path") or "",
                "command": ssh.get("command") or "",
                "unlocked": ssh.get("unlocked"),
            },
        })

    if path == "/api/v1/cluster" or path.startswith("/api/v1/cluster/"):
        return _error(410, "The cluster dashboard routes are retired. Use /api/v1/campaigns/plan and /api/v1/telemetry.")

    if path == "/api/v1/telemetry" and method == "GET":
        try:
            limit = int(_q(req, "limit", "10") or "10")
        except ValueError:
            limit = 10
        return _json(200, {"telemetry": telemetry.status(limit)})

    if path == "/api/v1/telemetry/script" and method == "POST":
        body = _read_json(req)
        result = telemetry.start_script(
            mode=body.get("mode"),
            reason=body.get("reason") or "manual",
        )
        return _json(202 if result.get("started") else 200, result)

    if path == "/api/v1/telemetry/session" and method == "POST":
        body = _read_json(req)
        if body.get("action") != "close":
            raise ValueError("action must be close")
        return _json(200, telemetry.close_session())

    if path == "/api/v1/telemetry/sync" and method == "POST":
        body = _read_json(req)
        result = telemetry.start_sync(reason=body.get("reason") or "manual")
        return _json(202 if result.get("started") else 200, result)

    if path == "/api/v1/telemetry/settings" and method == "PATCH":
        body = _read_json(req)
        keys = ("source", "schedule_enabled", "interval_minutes", "script_mode",
                "ssh_host", "ssh_identity", "session_name")
        saved = telemetry.save_settings(**{k: body[k] for k in keys if k in body})
        events.record("configure", "updated telemetry retrieval settings")
        return _json(200, {"ok": True, "settings": saved,
                           "telemetry": telemetry.status()})

    if path == "/api/v1/telemetry/ssh-test" and method == "POST":
        return _json(200, telemetry.probe_ssh())

    if path == "/api/v1/telemetry/ssh-unlock" and method == "POST":
        body = _read_json(req)
        return _json(200, telemetry.unlock_ssh(body.get("passphrase") or ""))

    if path == "/api/v1/jobs" and method == "GET":
        limit = _page_limit(req)
        after = _q(req, "after")
        if after is not None:
            campaign_id, _, task_id = after.partition("/")
            after = (safe_id(campaign_id, "campaign_id"), safe_id(task_id, "task_id"))
        rows = campaign_store.jobs(limit=limit + 1, after=after)
        page = rows[:limit]
        cursor = "/".join((page[-1]["campaign_id"], page[-1]["task_id"])) if len(rows) > limit else None
        return _json(200, {"jobs": page, "next_cursor": cursor})

    if path == "/api/v1/events" and method == "GET":
        try:
            limit = int(_q(req, "limit", "50") or "50")
        except ValueError:
            limit = 50
        return _json(200, {"events": events.recent(limit)})

    if path.startswith("/api/"):
        return _error(404, f"no route {method} {path}")

    if method == "GET" and path == "/":
        return _json(200, {"service": "unity-hpc-controller", "mode": "backend",
                           "campaigns": "/api/v1/campaigns", "settings": "/api/v1/backend",
                           "telemetry": "/api/v1/telemetry", "health": "/api/v1/health"})

    return _error(404, f"no route {method} {path}")


def parse_raw(method: str, url: str, body: bytes = b"", headers: dict[str, str] | None = None,
              client: str | None = None) -> Request:
    path, _, query = url.partition("?")
    return Request(method, path, parse_qs(query), body, headers or {}, client)
