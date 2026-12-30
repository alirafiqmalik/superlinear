# Serve the MCP tools from the controller at one address

Accepted on 2026-12-19.

Every agent session started its own MCP server: `uv run python <path>/mcp/hpc_server.py`, a stdio process that forwarded each tool call to the controller over HTTP. The path named a copy of the code. Each client kept its own copy, so the copies drifted apart.

## What went wrong

On one machine on 2026-12-19:

- Claude Code loaded plugin version 0.19.14 from its cache. Codex loaded 0.19.9 from its own cache. The working tree had two tools that neither cache had.
- A session opened in this repository loaded two servers: the user-scope plugin and the root `.mcp.json`. Every tool appeared twice.
- One project's settings put `~/.claude/plugins/cache/.../unity-hpc/0.11.1/bin` on `PATH`. That folder no longer existed.
- The root `.mcp.json` started with `${CLAUDE_PLUGIN_ROOT}`, which only the plugin loader sets. For four months, every session opened in the repository failed to start the server.
- The controller listened on a port that was not the default, so each client also needed `UNITY_CONTROLLER` in its environment.

Each fault had one root cause. The server's identity was a file path in a versioned copy. A path changes with each release, each client, and each checkout, and nothing keeps the copies equal. The controller is already the one always-on process that owns every operation the tools call.

## Decision

The controller serves the MCP tools itself, at `http://127.0.0.1:8300/mcp`.

- **Transport.** Stateless MCP Streamable HTTP. A POST carries a JSON-RPC message or a batch, and the reply is one JSON body. Notifications get `202`. There is no SSE stream, so `GET` returns `405`. Methods: `initialize`, `ping`, `tools/list`, `tools/call`. The server answers with the protocol revision that the client asks for, from `2025-03-26` on, because the tools surface is the same in every Streamable HTTP revision. When a client asks for an unknown or pre-HTTP revision, the server names `2025-11-25`.
- **One code path.** `controller/mcp_tools.py` holds the tool schemas. A tool call is a request to the controller's own routes through `http.handle`, so the HTTP contract stays the only interface. The module uses only the standard library, so the controller still needs no third-party package.
- **Security.** Tools read local files (`specification_path`). The endpoint accepts only loopback peers and refuses a request with a foreign `Origin` or a proxy header (`X-Forwarded-For`, `Forwarded`, `Tailscale-User-Login`). A `tailscale serve` proxy cannot expose it.
- **Clients.** The Claude Code plugin declares `{"type": "http", "url": "http://127.0.0.1:8300/mcp"}`. The Codex plugin declares `{"type": "streamable-http", "url": ...}`. Any other client adds the same URL. The repository has no root `.mcp.json`, so a session opened here loads the plugin's definition only. A test fails if either manifest names another address, or if a second definition returns.
- **Host registries.** A host such as T3 Code adds its registry servers to a Claude session while the session runs. Claude Code does not merge such a server with a plugin server, so each tool shows two times. Claude Code skips a plugin server when a user-scope server has the same URL, and it keeps one server per name. So a host with its own registry entry `unity-hpc` also adds `unity-hpc` to Claude's user config (`claude mcp add --scope user`). Codex merges servers by name and needs no extra step. Checked on 2026-12-19 in Claude, Codex, Cursor, Gemini, and opencode sessions: each showed each tool one time.
- **Version.** `initialize`, `unity_doctor`, and `/api/v1/health` report the running controller's version. A client cannot run old tool code, because no client holds tool code.

## Consequences

- One deployment updates the tools for every agent. A plugin update changes skills and the URL only.
- When the controller is down, the `unity-hpc` server does not connect. The `doctor` skill says how to start the controller. Before, a session could start the stdio server and learn from `unity_doctor` that the controller was down. The service is a user unit with `Restart=on-failure`, so that state is rare.
- The `mcp>=1,<2` pin, `uv`, and the per-session Python process are gone. So is the "server code changed after this process started" check in `unity_doctor`, which only a per-session process needed.
- Agents on another machine reach the controller through its HTTP API (`UNITY_CONTROLLER`), not through MCP.
- This supersedes the stdio server of [ADR 0009](0009-headless-campaign-controller.md) and the MCP row of [ADR 0011](0011-controller-module-ownership.md).
